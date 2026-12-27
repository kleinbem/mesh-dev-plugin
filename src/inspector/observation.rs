//! Inference observation feed and OpenAI exchange lifecycle recording.

use std::time::Instant;

use mesh_llm_plugin::openai_exchange::OpenAiExchangeEvent;
use mesh_llm_plugin::proto;

use super::{
    ExchangeRecord, Inspector, ModelLifecycleEvent, ObservationExecutionRecord, push_bounded,
    unix_now_ms,
};

impl Inspector {
    pub fn set_observation_status(&self, status: impl Into<String>, detail: Option<String>) {
        if let Ok(mut guard) = self.inner.lock() {
            guard.observation.status = status.into();
            guard.observation.detail = detail;
        }
    }

    pub fn apply_observation_snapshot(&self, snapshot: &proto::InferenceObservationSnapshot) {
        let Ok(mut guard) = self.inner.lock() else {
            return;
        };
        let obs = &mut guard.observation;
        obs.status = "subscribed".to_string();
        obs.detail = None;
        obs.host_generation = snapshot.host_generation;
        obs.ready_models = snapshot.ready_models.clone();
        obs.watermark_unix_ns = obs.watermark_unix_ns.max(snapshot.taken_at_unix_ns);
        obs.active = snapshot
            .active
            .iter()
            .map(|a| {
                (
                    a.execution_id,
                    ObservationExecutionRecord {
                        execution_id: a.execution_id,
                        host_generation: snapshot.host_generation,
                        model: a.model.clone(),
                        operation: inference_op_name(a.operation).to_string(),
                        streaming: a.streaming,
                        started_at_unix_ns: a.started_at_unix_ns,
                        first_output_at_unix_ns: None,
                        compute_finished_at_unix_ns: None,
                        ended_at_unix_ns: None,
                        ttft_ms: None,
                        duration_ms: None,
                        prompt_tokens: None,
                        cached_prompt_tokens: None,
                        completion_tokens: None,
                        outcome: None,
                    },
                )
            })
            .collect();
    }

    pub fn record_observation_overflow(&self) {
        if let Ok(mut guard) = self.inner.lock() {
            guard.observation.feed_overflows += 1;
        }
    }

    pub fn apply_observation_batch(&self, batch: proto::InferenceObservationBatch) {
        let Ok(mut guard) = self.inner.lock() else {
            return;
        };
        let cap = guard.capacity;
        let obs = &mut guard.observation;
        if let Some(loss) = &batch.loss {
            obs.lost_events += loss.lost_events;
        }
        if let Some(resync) = &batch.resync {
            obs.host_generation = resync.host_generation;
            obs.ready_models = resync.ready_models.clone();
            obs.active = resync
                .active
                .iter()
                .map(|a| {
                    (
                        a.execution_id,
                        ObservationExecutionRecord {
                            execution_id: a.execution_id,
                            host_generation: resync.host_generation,
                            model: a.model.clone(),
                            operation: inference_op_name(a.operation).to_string(),
                            streaming: a.streaming,
                            started_at_unix_ns: a.started_at_unix_ns,
                            first_output_at_unix_ns: None,
                            compute_finished_at_unix_ns: a
                                .compute_finished
                                .then_some(resync.taken_at_unix_ns),
                            ended_at_unix_ns: None,
                            ttft_ms: None,
                            duration_ms: None,
                            prompt_tokens: None,
                            cached_prompt_tokens: None,
                            completion_tokens: None,
                            outcome: None,
                        },
                    )
                })
                .collect();
            obs.watermark_unix_ns = obs.watermark_unix_ns.max(resync.taken_at_unix_ns);
        }

        let host_gen = batch.host_generation;
        for event in batch.events {
            obs.events_received += 1;
            use proto::inference_observation_event::Kind;
            match event.kind {
                Some(Kind::Started(started)) => {
                    obs.active.insert(
                        event.execution_id,
                        ObservationExecutionRecord {
                            execution_id: event.execution_id,
                            host_generation: host_gen,
                            model: started.model,
                            operation: inference_op_name(started.operation).to_string(),
                            streaming: started.streaming,
                            started_at_unix_ns: event.at_unix_ns,
                            first_output_at_unix_ns: None,
                            compute_finished_at_unix_ns: None,
                            ended_at_unix_ns: None,
                            ttft_ms: None,
                            duration_ms: None,
                            prompt_tokens: None,
                            cached_prompt_tokens: None,
                            completion_tokens: None,
                            outcome: None,
                        },
                    );
                }
                Some(Kind::FirstOutput(_)) => {
                    if let Some(rec) = obs.active.get_mut(&event.execution_id) {
                        rec.first_output_at_unix_ns = Some(event.at_unix_ns);
                        rec.ttft_ms = Some(
                            event.at_unix_ns.saturating_sub(rec.started_at_unix_ns) / 1_000_000,
                        );
                    }
                }
                Some(Kind::ComputeFinished(_)) => {
                    if let Some(rec) = obs.active.get_mut(&event.execution_id) {
                        rec.compute_finished_at_unix_ns = Some(event.at_unix_ns);
                    }
                }
                Some(Kind::Usage(usage)) => {
                    if let Some(rec) = obs.active.get_mut(&event.execution_id) {
                        rec.prompt_tokens = Some(usage.prompt_tokens);
                        rec.cached_prompt_tokens = usage.cached_prompt_tokens;
                        rec.completion_tokens = Some(usage.completion_tokens);
                    }
                }
                Some(Kind::Ended(ended)) => {
                    let known_start = obs.active.remove(&event.execution_id);
                    let mut rec = match known_start {
                        Some(mut rec) => {
                            rec.duration_ms = Some(
                                event.at_unix_ns.saturating_sub(rec.started_at_unix_ns) / 1_000_000,
                            );
                            rec
                        }
                        None => ObservationExecutionRecord {
                            execution_id: event.execution_id,
                            host_generation: host_gen,
                            model: "unknown".to_string(),
                            operation: "unspecified".to_string(),
                            streaming: false,
                            started_at_unix_ns: event.at_unix_ns,
                            first_output_at_unix_ns: None,
                            compute_finished_at_unix_ns: None,
                            ended_at_unix_ns: None,
                            ttft_ms: None,
                            duration_ms: None,
                            prompt_tokens: None,
                            cached_prompt_tokens: None,
                            completion_tokens: None,
                            outcome: None,
                        },
                    };
                    rec.ended_at_unix_ns = Some(event.at_unix_ns);
                    rec.outcome = Some(inference_outcome_name(ended.outcome).to_string());
                    obs.finished_total += 1;
                    push_bounded(&mut obs.finished, rec, cap);
                }
                Some(Kind::ModelReady(model)) => {
                    if !obs.ready_models.contains(&model) {
                        obs.ready_models.push(model.clone());
                    }
                    push_bounded(
                        &mut obs.model_events,
                        ModelLifecycleEvent {
                            sequence: event.sequence,
                            at_unix_ns: event.at_unix_ns,
                            event: "model_ready".to_string(),
                            model,
                        },
                        cap,
                    );
                }
                Some(Kind::ModelUnloaded(model)) => {
                    obs.ready_models.retain(|m| m != &model);
                    push_bounded(
                        &mut obs.model_events,
                        ModelLifecycleEvent {
                            sequence: event.sequence,
                            at_unix_ns: event.at_unix_ns,
                            event: "model_unloaded".to_string(),
                            model,
                        },
                        cap,
                    );
                }
                None => {}
            }
        }
        obs.watermark_unix_ns = obs.watermark_unix_ns.max(batch.watermark_unix_ns);
    }

    pub fn record_exchange_event(&self, event: &OpenAiExchangeEvent) {
        let Ok(mut guard) = self.inner.lock() else {
            return;
        };
        let cap = guard.capacity;
        let now_ms = unix_now_ms();
        let ex = &mut guard.exchange;
        ex.total_events += 1;
        if event.admission_denied == Some(true) {
            ex.denied_count += 1;
        }
        if let Some(outcome) = &event.execution_outcome {
            *ex.outcomes.entry(outcome.clone()).or_insert(0) += 1;
        }

        if let Some(existing) = ex
            .recent
            .iter_mut()
            .rev()
            .find(|r| r.exchange_id == event.exchange_id)
        {
            if !existing.phases_seen.contains(&event.phase) {
                existing.phases_seen.push(event.phase.clone());
            }
            existing.last_seen_unix_ms = now_ms;
            existing.latency_ms = existing.first_seen_instant.map_or_else(
                || now_ms.saturating_sub(existing.first_seen_unix_ms),
                |t| t.elapsed().as_millis() as u64,
            );
            if event.request_id.is_some() {
                existing.request_id = event.request_id.clone();
            }
            if event.served_exchange_id.is_some() {
                existing.served_exchange_id = event.served_exchange_id.clone();
            }
            if event.served_attempt.is_some() {
                existing.served_attempt = event.served_attempt;
            }
            if event.served_target_peer_id.is_some() {
                existing.served_target_peer_id = event.served_target_peer_id.clone();
            }
            if event.observation_id.is_some() {
                existing.observation_id = event.observation_id.clone();
            }
            if event.model.is_some() {
                existing.model = event.model.clone();
            }
            for (k, v) in &event.headers {
                existing.headers.insert(k.clone(), v.clone());
            }
            if event.execution_outcome.is_some() {
                existing.execution_outcome = event.execution_outcome.clone();
            }
            if event.admission_denied.is_some() {
                existing.admission_denied = event.admission_denied;
            }
            if event.evidence_complete.is_some() {
                existing.evidence_complete = event.evidence_complete;
            }
            if event.observer_evidence_complete.is_some() {
                existing.observer_evidence_complete = event.observer_evidence_complete;
            }
            if event.request_wire_digest.is_some() {
                existing.request_wire_digest = event.request_wire_digest.clone();
            }
            if event.effective_request_wire_digest.is_some() {
                existing.effective_request_wire_digest =
                    event.effective_request_wire_digest.clone();
            }
            if event.response_wire_commitment.is_some() {
                existing.response_wire_commitment = event.response_wire_commitment.clone();
            }
            return;
        }

        if !ex.seen_ids.contains(&event.exchange_id) {
            ex.distinct_exchanges += 1;
            let seen_cap = cap.saturating_mul(4).max(256);
            push_bounded(&mut ex.seen_ids, event.exchange_id.clone(), seen_cap);
        }
        let record = ExchangeRecord {
            exchange_id: event.exchange_id.clone(),
            request_id: event.request_id.clone(),
            served_exchange_id: event.served_exchange_id.clone(),
            served_attempt: event.served_attempt,
            served_target_peer_id: event.served_target_peer_id.clone(),
            observation_id: event.observation_id.clone(),
            endpoint: event.endpoint.clone(),
            observation_point: event.observation_point.clone(),
            method: event.method.clone(),
            path: event.path.clone(),
            model: event.model.clone(),
            headers: event.headers.clone(),
            phases_seen: vec![event.phase.clone()],
            first_seen_unix_ms: now_ms,
            last_seen_unix_ms: now_ms,
            first_seen_instant: Some(Instant::now()),
            latency_ms: 0,
            execution_outcome: event.execution_outcome.clone(),
            admission_denied: event.admission_denied,
            evidence_complete: event.evidence_complete,
            observer_evidence_complete: event.observer_evidence_complete,
            request_wire_digest: event.request_wire_digest.clone(),
            effective_request_wire_digest: event.effective_request_wire_digest.clone(),
            response_wire_commitment: event.response_wire_commitment.clone(),
            side_streams: Vec::new(),
        };
        push_bounded(&mut ex.recent, record, cap);
    }
}

fn inference_op_name(raw: i32) -> &'static str {
    match proto::InferenceOperation::try_from(raw).ok() {
        Some(proto::InferenceOperation::ChatCompletion) => "chat_completion",
        Some(proto::InferenceOperation::Completion) => "completion",
        Some(proto::InferenceOperation::Responses) => "responses",
        Some(proto::InferenceOperation::Messages) => "messages",
        Some(proto::InferenceOperation::Embeddings) => "embeddings",
        Some(proto::InferenceOperation::Rerank) => "rerank",
        Some(proto::InferenceOperation::AudioSpeech) => "audio_speech",
        Some(proto::InferenceOperation::AudioTranscription) => "audio_transcription",
        Some(proto::InferenceOperation::AudioTranslation) => "audio_translation",
        Some(proto::InferenceOperation::SystemOne) => "system_one",
        _ => "unspecified",
    }
}

fn inference_outcome_name(raw: i32) -> &'static str {
    match proto::InferenceExecutionOutcome::try_from(raw).ok() {
        Some(proto::InferenceExecutionOutcome::Completed) => "completed",
        Some(proto::InferenceExecutionOutcome::Failed) => "failed",
        Some(proto::InferenceExecutionOutcome::Cancelled) => "cancelled",
        Some(proto::InferenceExecutionOutcome::Dropped) => "dropped",
        _ => "unspecified",
    }
}
