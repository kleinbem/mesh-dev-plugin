//! Local inference observation background subscriber task.

use mesh_llm_plugin::PluginContext;
use mesh_llm_plugin::inference_observation::InferenceObservationItem;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use crate::server::AppState;

pub(super) fn spawn_observation_task(
    context: PluginContext<'static>,
    state: AppState,
) -> JoinHandle<()> {
    spawn_observation_task_with_ack(context, state, None)
}

pub(super) fn spawn_observation_task_with_ack(
    mut context: PluginContext<'static>,
    state: AppState,
    ack: Option<oneshot::Sender<Result<(), String>>>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut feed = match context.subscribe_inference_observation().await {
            Ok(feed) => {
                state.inspector.apply_observation_snapshot(feed.snapshot());
                if let Some(tx) = ack {
                    let _ = tx.send(Ok(()));
                }
                feed
            }
            Err(err) => {
                let msg = err.to_string();
                tracing::info!("local inference observation not active: {msg}");
                state
                    .inspector
                    .set_observation_status("not_granted", Some(msg.clone()));
                if let Some(tx) = ack {
                    let _ = tx.send(Err(msg));
                }
                return;
            }
        };

        loop {
            tokio::select! {
                biased;
                _ = state.shutdown_notified() => {
                    state.inspector.set_observation_status("closed", Some("shutdown".into()));
                    return;
                }
                item = feed.next() => match item {
                    Some(InferenceObservationItem::Batch(batch)) => {
                        state.inspector.apply_observation_batch(batch);
                    }
                    Some(InferenceObservationItem::Overflowed) => {
                        state.inspector.record_observation_overflow();
                        match context.subscribe_inference_observation().await {
                            Ok(next) => {
                                state.inspector.apply_observation_snapshot(next.snapshot());
                                feed = next;
                            }
                            Err(err) => {
                                state.inspector.set_observation_status("closed", Some(err.to_string()));
                                return;
                            }
                        }
                    }
                    None => {
                        state.inspector.set_observation_status("closed", Some("feed closed".into()));
                        return;
                    }
                }
            }
        }
    })
}
