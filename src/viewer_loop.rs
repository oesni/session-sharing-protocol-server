use axum::extract::ws::{Message, WebSocket};
use futures_util::{SinkExt, StreamExt, stream::SplitStream};
use session_sharing_protocol::{
    common::{ParticipantId, SessionId},
    viewer::{self, UpstreamMessage},
};
use tokio::sync::mpsc;

use crate::{Registry, error::join_error, registry::lock_session};

pub async fn handle_join(socket: WebSocket, registry: Registry, session_id: SessionId) {
    let (sink, mut stream) = socket.split();
    let (tx, rx) = mpsc::channel(registry.config().outbound_queue_size);
    let writer = tokio::spawn(write_messages(sink, rx));

    let Some(text) = next_text(&mut stream).await else {
        drop(tx);
        let _ = writer.await;
        return;
    };

    let init = match UpstreamMessage::from_json(&text) {
        Ok(UpstreamMessage::Initialize(init)) => init,
        Ok(_) => {
            drop(tx);
            let _ = writer.await;
            return;
        }
        Err(err) => {
            tracing::warn!("failed to deserialize viewer initialize message: {err}");
            let _ = tx
                .send(join_error(viewer::FailedToJoinReason::Invalid))
                .await;
            drop(tx);
            let _ = writer.await;
            return;
        }
    };

    let Some(handle) = registry.get(&session_id) else {
        let _ = tx
            .send(join_error(viewer::FailedToJoinReason::SessionNotFound))
            .await;
        drop(tx);
        let _ = writer.await;
        return;
    };

    let join_result = {
        let mut session = lock_session(&handle);
        session.join_viewer(init, tx.clone(), registry.config())
    };

    let (participant_id, close_after_handshake) = match join_result {
        Ok(result) => result,
        Err(reason) => {
            let _ = tx.try_send(join_error(reason));
            drop(tx);
            let _ = writer.await;
            return;
        }
    };

    if close_after_handshake {
        drop(tx);
        let _ = writer.await;
        return;
    }

    read_viewer_messages(session_id, participant_id, handle, &registry, &mut stream).await;

    drop(tx);
    let _ = writer.await;
}

async fn read_viewer_messages(
    session_id: SessionId,
    participant_id: ParticipantId,
    handle: crate::registry::SessionHandle,
    registry: &Registry,
    stream: &mut SplitStream<WebSocket>,
) {
    let mut removed = false;
    while let Some(text) = next_text(stream).await {
        let message = match UpstreamMessage::from_json(&text) {
            Ok(message) => message,
            Err(err) => {
                tracing::warn!("failed to deserialize viewer message: {err}");
                break;
            }
        };

        let action = {
            let mut session = lock_session(&handle);
            session.handle_viewer_message(&participant_id, message, registry.config())
        };

        if action.remove_session {
            registry.remove(&session_id);
            removed = true;
        }
        if action.close_connection {
            break;
        }
    }

    if !removed {
        let mut session = lock_session(&handle);
        session.mark_viewer_disconnected(&participant_id);
    }
}

async fn write_messages(
    mut sink: futures_util::stream::SplitSink<WebSocket, Message>,
    mut rx: mpsc::Receiver<viewer::DownstreamMessage>,
) {
    while let Some(message) = rx.recv().await {
        let Ok(text) = message.to_json() else {
            tracing::warn!("failed to serialize viewer downstream message");
            continue;
        };
        if sink.send(Message::Text(text.into())).await.is_err() {
            break;
        }
    }
    let _ = sink.send(Message::Close(None)).await;
}

async fn next_text(stream: &mut SplitStream<WebSocket>) -> Option<String> {
    while let Some(message) = stream.next().await {
        match message {
            Ok(Message::Text(text)) => return Some(text.to_string()),
            Ok(Message::Binary(bytes)) => {
                if let Ok(text) = String::from_utf8(bytes.to_vec()) {
                    return Some(text);
                }
            }
            Ok(Message::Close(_)) => return None,
            Ok(Message::Ping(_)) | Ok(Message::Pong(_)) => {}
            Err(err) => {
                tracing::warn!("viewer websocket error: {err}");
                return None;
            }
        }
    }
    None
}
