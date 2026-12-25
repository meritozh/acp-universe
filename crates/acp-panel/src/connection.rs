use crate::{AgentSpec, CANCEL_TIMEOUT, PanelHost, Shared, Status};
use acp_core::acp::{
    self,
    schema::ProtocolVersion,
    v2::{ConnectionTo, InitializeOutcome, Responder, schema::*},
};
use std::{pin::Pin, sync::Arc};
use tokio::{
    sync::{mpsc, oneshot},
    time::timeout,
};

type Client = ConnectionTo<acp::Agent>;

pub(crate) enum Turn {
    Finished,
    Notice(String),
    Busy(String),
}

pub(crate) struct Connection<H: PanelHost> {
    // Dropping the driver ends the SDK connection and starts CLI process-group cleanup.
    pub driver: Pin<Box<dyn Future<Output = String>>>,
    cx: Client,
    id: SessionId,
    session: H::Session,
}

// The quit grace timer may drop the prompt future before the drain completes.
struct ActiveTurn<'a, H: PanelHost>(&'a H, &'a H::Session);

impl<H: PanelHost> Drop for ActiveTurn<'_, H> {
    fn drop(&mut self) {
        self.0.end_turn(self.1);
    }
}

fn rpc(e: acp::Error) -> String {
    let mut message = format!("ACP {}: {}", e.code.value(), e.message);
    if let Some(detail) = e
        .data
        .as_ref()
        .and_then(|data| data.as_str().or_else(|| data["message"].as_str()))
        && !detail.is_empty()
        && detail != e.message
    {
        message.push('\n');
        message.extend(detail.chars().take(300));
    }
    message
}

impl<H: PanelHost> Connection<H> {
    pub async fn open(shared: &Arc<Shared<H>>, spec: &AgentSpec) -> Result<Self, String> {
        let cwd = shared.host.cwd(&spec.info)?;
        let info = spec.info.clone();
        let agent = spec.launch(cwd.clone()).await?;
        // ACP logs notification errors. Explicitly end the driver, even between turns.
        let (fatal, mut failures) = mpsc::channel(1);
        let updates = shared.clone();
        let permissions = shared.clone();
        let (tx, rx) = oneshot::channel();
        let transport = acp::Client
            .v2()
            .on_receive_notification(
                async move |n: UpdateSessionNotification, _cx| {
                    updates.edit(|m| m.update(n, &fatal));
                    Ok(())
                },
                acp::on_receive_notification!(),
            )
            .on_receive_request(
                async move |r: RequestPermissionRequest,
                            responder: Responder<RequestPermissionResponse>,
                            cx: Client| {
                    let answer = permissions.edit(|m| {
                        let trusted = permissions.host.auto_allow(&info, &r);
                        m.permission(r, trusted)
                    });
                    cx.spawn(async move {
                        let outcome = answer.await.unwrap_or_else(|_| {
                            RequestPermissionOutcome::Cancelled(CancelledPermissionOutcome::new())
                        });
                        responder.respond(RequestPermissionResponse::new(outcome))
                    })
                },
                acp::on_receive_request!(),
            )
            .connect_with(agent, move |cx: Client| async move {
                let _ = tx.send(cx.clone());
                cx.incoming_closed().await;
                Ok(())
            });
        let mut driver = Box::pin(async move {
            tokio::select! {
                Some(reason) = failures.recv() => reason,
                result = transport => match result {
                    Ok(()) => "Agent disconnected".into(),
                    Err(e) => rpc(e),
                },
            }
        });
        let setup = async {
            let cx = rx.await.map_err(|_| "Agent failed to start")?;
            let init = cx
                .send_initialize(InitializeRequest::new(
                    ProtocolVersion::V2,
                    shared.host.client_info(),
                ))
                .block_task()
                .await
                .map_err(rpc)?;
            if !matches!(init, InitializeOutcome::Initialized(_)) {
                return Err("Expected ACP v2".to_owned());
            }
            let (session, mcps) = shared.host.open_session(&spec.info, &cwd)?;
            let req = NewSessionRequest::new(cwd).mcp_servers(mcps);
            let response = cx.send_request(req).block_task().await.map_err(rpc)?;
            let id = response.session_id;
            shared.edit(|m| m.session = Some(id.clone()));
            Ok((cx, id, session))
        };
        let (cx, id, session) = tokio::select! {
            error = &mut driver => return Err(error),
            ready = setup => ready?,
        };
        Ok(Self {
            driver,
            cx,
            id,
            session,
        })
    }

    pub async fn prompt(
        &mut self,
        shared: &Shared<H>,
        text: String,
        stop: oneshot::Receiver<()>,
    ) -> Result<Turn, String> {
        let request = PromptRequest::new(
            self.id.clone(),
            vec![ContentBlock::Text(TextContent::new(text))],
        );
        let (prompt, completion) = {
            let mut m = shared.model.lock().unwrap();
            if m.stop.is_none() {
                return Ok(Turn::Finished);
            }
            if let Err(error) = shared.host.begin_turn(&self.session) {
                return Ok(Turn::Busy(error));
            }
            m.panel.status = Status::Running;
            shared.dirty.notify_one();
            let completion = m.begin_turn();
            (self.cx.send_request(request).block_task(), completion)
        };
        let _turn = ActiveTurn(&shared.host, &self.session);
        let drain = async {
            // Notifications can race the RPC reply. Require both acceptance and completion.
            let turn = async {
                prompt.await.map_err(rpc)?;
                let reason = completion
                    .await
                    .map_err(|_| "Agent disconnected")?
                    .ok_or("Missing ACP stop reason")?;
                match reason {
                    StopReason::EndTurn => Ok(Turn::Finished),
                    StopReason::Error(err) => Err(err
                        .error
                        .map(|e| rpc((*e).into()))
                        .unwrap_or_else(|| "Agent turn failed".into())),
                    StopReason::Other(_) => Err("Invalid ACP stop reason".into()),
                    reason => Ok(Turn::Notice(format!("Agent stopped: {reason:?}"))),
                }
            };
            tokio::pin!(turn);
            tokio::select! {
                biased;
                _ = stop => {
                    self.cx.send_notification(CancelSessionNotification::new(self.id.clone())).map_err(rpc)?;
                    timeout(CANCEL_TIMEOUT, turn).await
                        .map_err(|_| "Agent cancellation timed out")?
                }
                result = &mut turn => result,
            }
        };
        tokio::select! {
            error = &mut self.driver => Err(error),
            result = drain => result,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rpc_preserves_provider_message_without_dumping_other_data() {
        let detail = r#"{"status":400,"error":{"code":"model_not_found"}}"#;
        let error = acp::Error::new(-32603, "Internal error").data(serde_json::json!({
            "message": detail,
            "codex_error_info": "other"
        }));
        assert_eq!(rpc(error), format!("ACP -32603: Internal error\n{detail}"));
        let error =
            acp::Error::new(-32603, "Internal error").data(serde_json::json!("界".repeat(301)));
        assert_eq!(
            rpc(error),
            format!("ACP -32603: Internal error\n{}", "界".repeat(300))
        );
    }
}
