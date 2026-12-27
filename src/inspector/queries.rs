//! Inspector query, summary statistics, and clear operations.

use std::collections::BTreeMap;

use super::{
    ExchangeBucket, ExchangeStats, HttpBucket, HttpStats, InspectRecentResponse, InspectSource,
    Inspector, InspectorStats, ObservationBucket, ObservationInspectSlice, ObservationStats,
    RuntimeEventsBucket, RuntimeEventsStats, SideStreamStats,
};

impl Inspector {
    pub fn inspect_recent(
        &self,
        source: InspectSource,
        limit: usize,
        model_filter: Option<&str>,
    ) -> InspectRecentResponse {
        let Ok(guard) = self.inner.lock() else {
            return InspectRecentResponse {
                source,
                capacity: 0,
                in_flight: 0,
                http: None,
                observation: None,
                exchange: None,
                events: None,
            };
        };
        let limit = limit.clamp(1, guard.capacity);

        let http = matches!(source, InspectSource::All | InspectSource::Http).then(|| {
            guard
                .http
                .recent
                .iter()
                .rev()
                .filter(|r| model_filter.is_none_or(|m| r.model == m))
                .take(limit)
                .cloned()
                .collect()
        });

        let observation =
            matches!(source, InspectSource::All | InspectSource::Observation).then(|| {
                ObservationInspectSlice {
                    status: guard.observation.status.clone(),
                    detail: guard.observation.detail.clone(),
                    active: guard
                        .observation
                        .active
                        .values()
                        .filter(|r| model_filter.is_none_or(|m| r.model == m))
                        .cloned()
                        .collect(),
                    recent_finished: guard
                        .observation
                        .finished
                        .iter()
                        .rev()
                        .filter(|r| model_filter.is_none_or(|m| r.model == m))
                        .take(limit)
                        .cloned()
                        .collect(),
                    recent_model_events: guard
                        .observation
                        .model_events
                        .iter()
                        .rev()
                        .filter(|e| model_filter.is_none_or(|m| e.model == m))
                        .take(limit)
                        .cloned()
                        .collect(),
                }
            });

        let exchange = matches!(source, InspectSource::All | InspectSource::Exchange).then(|| {
            guard
                .exchange
                .recent
                .iter()
                .rev()
                .filter(|r| model_filter.is_none_or(|m| r.model.as_deref() == Some(m)))
                .take(limit)
                .cloned()
                .collect()
        });

        let events = matches!(source, InspectSource::All | InspectSource::Events).then(|| {
            guard
                .events
                .recent
                .iter()
                .rev()
                .take(limit)
                .cloned()
                .collect()
        });

        InspectRecentResponse {
            source,
            capacity: guard.capacity,
            in_flight: guard.http.in_flight,
            http,
            observation,
            exchange,
            events,
        }
    }

    pub fn stats(&self) -> InspectorStats {
        let Ok(guard) = self.inner.lock() else {
            return InspectorStats {
                capacity: 0,
                http: HttpStats {
                    total_requests: 0,
                    in_flight: 0,
                    completed: 0,
                    client_disconnected: 0,
                    cancelled_count: 0,
                    injected_errors: 0,
                    mid_stream_drops: 0,
                    malformed_sse: 0,
                    backpressure_503: 0,
                    buffered_records: 0,
                    per_model: BTreeMap::new(),
                    avg_ttft_ms: None,
                    avg_duration_ms: None,
                },
                observation: ObservationStats {
                    status: "error".into(),
                    detail: Some("lock poisoned".into()),
                    host_generation: 0,
                    active_executions: 0,
                    finished_executions: 0,
                    ready_models: Vec::new(),
                    events_received: 0,
                    lost_events: 0,
                    feed_overflows: 0,
                    watermark_unix_ns: 0,
                    buffered_records: 0,
                },
                exchange: ExchangeStats {
                    total_events: 0,
                    distinct_exchanges: 0,
                    buffered_records: 0,
                    denied_count: 0,
                    side_streams_verified: 0,
                    outcomes: BTreeMap::new(),
                },
                events: RuntimeEventsStats {
                    total_events: 0,
                    buffered_records: 0,
                    by_category: BTreeMap::new(),
                },
                side_streams: SideStreamStats::default(),
            };
        };
        let h = &guard.http;
        let o = &guard.observation;
        let e = &guard.exchange;
        let ev = &guard.events;

        InspectorStats {
            capacity: guard.capacity,
            http: HttpStats {
                total_requests: h.total_requests,
                in_flight: h.in_flight,
                completed: h.completed,
                client_disconnected: h.client_disconnected,
                cancelled_count: h.client_disconnected,
                injected_errors: h.injected_errors,
                mid_stream_drops: h.mid_stream_drops,
                malformed_sse: h.malformed_sse,
                backpressure_503: h.backpressure_503,
                buffered_records: h.recent.len(),
                per_model: h.per_model.clone(),
                avg_ttft_ms: (h.ttft_count > 0)
                    .then_some(h.ttft_sum_ms as f64 / h.ttft_count as f64),
                avg_duration_ms: (h.total_requests > 0)
                    .then_some(h.duration_sum_ms as f64 / h.total_requests as f64),
            },
            observation: ObservationStats {
                status: o.status.clone(),
                detail: o.detail.clone(),
                host_generation: o.host_generation,
                active_executions: o.active.len(),
                finished_executions: o.finished_total,
                ready_models: o.ready_models.clone(),
                events_received: o.events_received,
                lost_events: o.lost_events,
                feed_overflows: o.feed_overflows,
                watermark_unix_ns: o.watermark_unix_ns,
                buffered_records: o.finished.len(),
            },
            exchange: ExchangeStats {
                total_events: e.total_events,
                distinct_exchanges: e.distinct_exchanges,
                buffered_records: e.recent.len(),
                denied_count: e.denied_count,
                side_streams_verified: e.side_streams_verified,
                outcomes: e.outcomes.clone(),
            },
            events: RuntimeEventsStats {
                total_events: ev.total_events,
                buffered_records: ev.recent.len(),
                by_category: ev.by_category.clone(),
            },
            side_streams: guard.side_streams.clone(),
        }
    }

    pub fn clear(&self, source: InspectSource) {
        let Ok(mut guard) = self.inner.lock() else {
            return;
        };
        if matches!(source, InspectSource::All | InspectSource::Http) {
            let in_flight = guard.http.in_flight;
            let next_seq = guard.http.next_seq;
            guard.http = HttpBucket {
                in_flight,
                next_seq,
                ..Default::default()
            };
        }
        if matches!(source, InspectSource::All | InspectSource::Observation) {
            let status = guard.observation.status.clone();
            let detail = guard.observation.detail.clone();
            let host_generation = guard.observation.host_generation;
            let ready_models = guard.observation.ready_models.clone();
            let active = guard.observation.active.clone();
            guard.observation = ObservationBucket {
                status,
                detail,
                host_generation,
                ready_models,
                active,
                ..Default::default()
            };
        }
        if matches!(source, InspectSource::All | InspectSource::Exchange) {
            guard.exchange = ExchangeBucket::default();
        }
        if matches!(source, InspectSource::All | InspectSource::Events) {
            guard.events = RuntimeEventsBucket::default();
        }
    }
}
