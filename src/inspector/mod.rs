//! Bounded ring-buffer inspector covering three observation layers:
//! 1. Local HTTP requests handled by `mesh-dev`'s OpenAI-compatible server.
//! 2. Host local inference observation feed (`allow_inference_observation = true`).
//! 3. Host OpenAI exchange lifecycle hook (`openai_exchange_grant`).

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

mod types;
pub use types::*;

mod observation;
mod queries;

struct HttpBucket {
    next_seq: u64,
    in_flight: u64,
    total_requests: u64,
    completed: u64,
    client_disconnected: u64,
    injected_errors: u64,
    mid_stream_drops: u64,
    malformed_sse: u64,
    backpressure_503: u64,
    ttft_sum_ms: u64,
    ttft_count: u64,
    duration_sum_ms: u64,
    per_model: BTreeMap<String, u64>,
    recent: VecDeque<HttpRequestRecord>,
}

impl Default for HttpBucket {
    fn default() -> Self {
        Self {
            next_seq: 1,
            in_flight: 0,
            total_requests: 0,
            completed: 0,
            client_disconnected: 0,
            injected_errors: 0,
            mid_stream_drops: 0,
            malformed_sse: 0,
            backpressure_503: 0,
            ttft_sum_ms: 0,
            ttft_count: 0,
            duration_sum_ms: 0,
            per_model: BTreeMap::new(),
            recent: VecDeque::new(),
        }
    }
}

struct ObservationBucket {
    status: String,
    detail: Option<String>,
    host_generation: u64,
    ready_models: Vec<String>,
    active: BTreeMap<u64, ObservationExecutionRecord>,
    finished: VecDeque<ObservationExecutionRecord>,
    model_events: VecDeque<ModelLifecycleEvent>,
    finished_total: u64,
    events_received: u64,
    lost_events: u64,
    feed_overflows: u64,
    watermark_unix_ns: u64,
}

impl Default for ObservationBucket {
    fn default() -> Self {
        Self {
            status: "uninitialized".to_string(),
            detail: None,
            host_generation: 0,
            ready_models: Vec::new(),
            active: BTreeMap::new(),
            finished: VecDeque::new(),
            model_events: VecDeque::new(),
            finished_total: 0,
            events_received: 0,
            lost_events: 0,
            feed_overflows: 0,
            watermark_unix_ns: 0,
        }
    }
}

#[derive(Default)]
struct ExchangeBucket {
    total_events: u64,
    distinct_exchanges: u64,
    denied_count: u64,
    side_streams_verified: u64,
    outcomes: BTreeMap<String, u64>,
    seen_ids: VecDeque<String>,
    recent: VecDeque<ExchangeRecord>,
}

#[derive(Default)]
struct RuntimeEventsBucket {
    total_events: u64,
    by_category: BTreeMap<String, u64>,
    recent: VecDeque<RuntimeEventRecord>,
}

struct InspectorInner {
    capacity: usize,
    http: HttpBucket,
    observation: ObservationBucket,
    exchange: ExchangeBucket,
    events: RuntimeEventsBucket,
    side_streams: SideStreamStats,
}

#[derive(Clone)]
pub struct Inspector {
    inner: Arc<Mutex<InspectorInner>>,
}

impl Default for Inspector {
    fn default() -> Self {
        Self::new(256)
    }
}

impl Inspector {
    pub fn new(capacity: usize) -> Self {
        Self {
            inner: Arc::new(Mutex::new(InspectorInner {
                capacity: capacity.max(1),
                http: HttpBucket::default(),
                observation: ObservationBucket::default(),
                exchange: ExchangeBucket::default(),
                events: RuntimeEventsBucket::default(),
                side_streams: SideStreamStats::default(),
            })),
        }
    }

    pub fn record_runtime_event(
        &self,
        category: impl Into<String>,
        name: impl Into<String>,
        detail: serde_json::Value,
    ) {
        let Ok(mut guard) = self.inner.lock() else {
            return;
        };
        let cap = guard.capacity;
        let category = category.into();
        let ev = &mut guard.events;
        ev.total_events += 1;
        *ev.by_category.entry(category.clone()).or_insert(0) += 1;
        push_bounded(
            &mut ev.recent,
            RuntimeEventRecord {
                timestamp_unix_ms: unix_now_ms(),
                category,
                name: name.into(),
                detail,
            },
            cap,
        );
    }

    pub fn record_side_stream_bound(&self, endpoint: &str) {
        let Ok(mut guard) = self.inner.lock() else {
            return;
        };
        let absolute =
            std::path::Path::new(endpoint).is_absolute() || endpoint.starts_with(r"\\.\pipe\");
        let side = &mut guard.side_streams;
        side.bound += 1;
        side.last_endpoint = Some(endpoint.to_string());
        side.last_endpoint_absolute = Some(absolute);
    }

    pub fn record_side_stream_receipt(
        &self,
        exchange_id: &str,
        kind: String,
        sha256: String,
        byte_count: u64,
    ) {
        let Ok(mut guard) = self.inner.lock() else {
            return;
        };
        let ex = &mut guard.exchange;
        ex.side_streams_verified += 1;
        let receipt = SideStreamReceipt {
            kind,
            sha256,
            byte_count,
        };
        if let Some(existing) = ex
            .recent
            .iter_mut()
            .rev()
            .find(|r| r.exchange_id == exchange_id)
        {
            const MAX_SIDE_STREAMS_PER_EXCHANGE: usize = 16;
            if existing.side_streams.len() >= MAX_SIDE_STREAMS_PER_EXCHANGE {
                existing.side_streams.remove(0);
            }
            existing.side_streams.push(receipt);
        }
    }

    pub fn begin_http_request(&self) -> u64 {
        let Ok(mut guard) = self.inner.lock() else {
            return 0;
        };
        let seq = guard.http.next_seq;
        guard.http.next_seq += 1;
        guard.http.in_flight += 1;
        seq
    }

    pub fn finish_http_request(&self, record: HttpRequestRecord) {
        let Ok(mut guard) = self.inner.lock() else {
            return;
        };
        let cap = guard.capacity;
        let h = &mut guard.http;
        h.in_flight = h.in_flight.saturating_sub(1);
        h.total_requests += 1;
        h.duration_sum_ms += record.duration_ms;
        if let Some(ttft) = record.ttft_ms {
            h.ttft_sum_ms += ttft;
            h.ttft_count += 1;
        }
        const MAX_TRACKED_MODELS: usize = 256;
        if h.per_model.contains_key(&record.model) || h.per_model.len() < MAX_TRACKED_MODELS {
            *h.per_model.entry(record.model.clone()).or_insert(0) += 1;
        } else {
            *h.per_model.entry("<other>".to_string()).or_insert(0) += 1;
        }
        match record.outcome {
            HttpOutcome::Completed => h.completed += 1,
            HttpOutcome::ClientDisconnected => h.client_disconnected += 1,
            HttpOutcome::InjectedError => h.injected_errors += 1,
            HttpOutcome::MidStreamDrop => h.mid_stream_drops += 1,
            HttpOutcome::MalformedSse => h.malformed_sse += 1,
            HttpOutcome::Backpressure503 => h.backpressure_503 += 1,
        }
        push_bounded(&mut h.recent, record, cap);
    }
}

fn push_bounded<T>(buf: &mut VecDeque<T>, item: T, capacity: usize) {
    if buf.len() >= capacity {
        buf.pop_front();
    }
    buf.push_back(item);
}

pub fn unix_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use mesh_llm_plugin::openai_exchange::OpenAiExchangeEvent;
    use mesh_llm_plugin::proto;
    use serde_json::json;

    #[test]
    fn http_ring_buffer_evicts_oldest_and_tracks_stats() {
        let insp = Inspector::new(2);
        for i in 1..=3 {
            let seq = insp.begin_http_request();
            insp.finish_http_request(HttpRequestRecord {
                seq,
                timestamp_unix_ms: 1000 + i,
                endpoint: "/v1/chat/completions".into(),
                model: "dev/echo".into(),
                stream: false,
                headers: BTreeMap::new(),
                http_status: 200,
                ttft_ms: Some(10),
                duration_ms: 20,
                tokens_emitted: 5,
                outcome: HttpOutcome::Completed,
                prompt_preview: Some(format!("req {i}")),
                override_applied: None,
            });
        }
        let recent = insp.inspect_recent(InspectSource::Http, 10, None);
        let records = recent.http.expect("http slice");
        assert_eq!(records.len(), 2);
        assert_eq!(records[0].seq, 3);
        assert_eq!(records[1].seq, 2);

        let stats = insp.stats();
        assert_eq!(stats.http.total_requests, 3);
        assert_eq!(stats.http.completed, 3);
        assert_eq!(stats.http.in_flight, 0);
        assert_eq!(stats.http.per_model.get("dev/echo"), Some(&3));
    }

    #[test]
    fn correlates_observation_events_and_exchange_phases() {
        let insp = Inspector::new(16);
        insp.apply_observation_snapshot(&proto::InferenceObservationSnapshot {
            host_generation: 7,
            next_sequence: 1,
            taken_at_unix_ns: 1_000_000,
            ready_models: vec!["dev/echo".into()],
            active: Vec::new(),
        });
        insp.apply_observation_batch(proto::InferenceObservationBatch {
            host_generation: 7,
            watermark_unix_ns: 25_000_000,
            events: vec![
                proto::InferenceObservationEvent {
                    sequence: 1,
                    at_unix_ns: 10_000_000,
                    execution_id: 42,
                    kind: Some(proto::inference_observation_event::Kind::Started(
                        proto::InferenceExecutionStarted {
                            model: "dev/echo".into(),
                            operation: proto::InferenceOperation::ChatCompletion as i32,
                            streaming: true,
                        },
                    )),
                },
                proto::InferenceObservationEvent {
                    sequence: 2,
                    at_unix_ns: 15_000_000,
                    execution_id: 42,
                    kind: Some(proto::inference_observation_event::Kind::FirstOutput(
                        proto::Empty {},
                    )),
                },
                proto::InferenceObservationEvent {
                    sequence: 3,
                    at_unix_ns: 22_000_000,
                    execution_id: 42,
                    kind: Some(proto::inference_observation_event::Kind::Usage(
                        proto::InferenceOutputUsage {
                            prompt_tokens: 12,
                            cached_prompt_tokens: Some(4),
                            completion_tokens: 9,
                        },
                    )),
                },
                proto::InferenceObservationEvent {
                    sequence: 4,
                    at_unix_ns: 25_000_000,
                    execution_id: 42,
                    kind: Some(proto::inference_observation_event::Kind::Ended(
                        proto::InferenceExecutionEnded {
                            outcome: proto::InferenceExecutionOutcome::Completed as i32,
                        },
                    )),
                },
            ],
            loss: None,
            resync: None,
        });

        let ev1 = OpenAiExchangeEvent::parse(&json!({
            "exchange_id": "ex-1",
            "request_id": "req-1",
            "phase": "request_received",
            "endpoint": "chat_completions",
            "observation_point": "gateway_ingress",
            "method": "POST",
            "path": "/v1/chat/completions",
            "model": "dev/echo",
            "headers": {"x-mesh-target": "peer-a"}
        }))
        .unwrap();
        let ev2 = OpenAiExchangeEvent::parse(&json!({
            "exchange_id": "ex-1",
            "request_id": "req-1",
            "served_exchange_id": "ex-1-repick",
            "served_attempt": 2,
            "served_target_peer_id": "peer-b",
            "phase": "exchange_finished",
            "endpoint": "chat_completions",
            "observation_point": "gateway_ingress",
            "method": "POST",
            "path": "/v1/chat/completions",
            "model": "dev/echo",
            "headers": {},
            "execution_outcome": "completed",
            "evidence_complete": true
        }))
        .unwrap();
        insp.record_exchange_event(&ev1);
        insp.record_exchange_event(&ev2);

        let all = insp.inspect_recent(InspectSource::All, 10, Some("dev/echo"));
        let obs = all.observation.expect("obs slice");
        assert_eq!(obs.recent_finished.len(), 1);
        assert_eq!(obs.recent_finished[0].ttft_ms, Some(5));
        assert_eq!(obs.recent_finished[0].duration_ms, Some(15));
        assert_eq!(obs.recent_finished[0].completion_tokens, Some(9));
        assert_eq!(obs.recent_finished[0].outcome.as_deref(), Some("completed"));

        let ex = all.exchange.expect("exchange slice");
        assert_eq!(ex.len(), 1);
        assert_eq!(ex[0].request_id.as_deref(), Some("req-1"));
        assert_eq!(ex[0].served_exchange_id.as_deref(), Some("ex-1-repick"));
        assert_eq!(ex[0].served_attempt, Some(2));
        assert_eq!(ex[0].served_target_peer_id.as_deref(), Some("peer-b"));
        assert_eq!(
            ex[0].phases_seen,
            vec!["request_received", "exchange_finished"]
        );
        assert_eq!(
            ex[0].headers.get("x-mesh-target").map(String::as_str),
            Some("peer-a")
        );
        assert_eq!(ex[0].execution_outcome.as_deref(), Some("completed"));

        insp.clear(InspectSource::Exchange);
        assert_eq!(insp.stats().exchange.distinct_exchanges, 0);
        assert_eq!(insp.stats().observation.finished_executions, 1);
    }
}
