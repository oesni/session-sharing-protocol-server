use axum::extract::ws::{Message, WebSocket};
use futures_util::{SinkExt, StreamExt, stream::SplitStream};
use session_sharing_protocol::{
    common::SessionId,
    sharer::{self, UpstreamMessage},
};
use tokio::sync::mpsc;

use crate::{
    Registry,
    error::{init_error, reconnect_error},
    registry::lock_session,
    session::{Session, SharerTx},
};

pub async fn handle_create(socket: WebSocket, registry: Registry) {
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
            tracing::warn!("failed to deserialize sharer initialize message: {err}");
            let _ = tx.send(init_error()).await;
            drop(tx);
            let _ = writer.await;
            return;
        }
    };

    let session = match Session::new(init, tx.clone(), registry.config()) {
        Ok(session) => session,
        Err(reason) => {
            let _ = tx
                .send(sharer::DownstreamMessage::FailedToInitializeSession { reason })
                .await;
            drop(tx);
            let _ = writer.await;
            return;
        }
    };

    let session_id = session.id;
    let initialized = session.initialized_message();
    let handle = registry.insert(session);
    let _ = tx.send(initialized).await;

    read_sharer_messages(session_id, handle, &registry, &mut stream).await;

    drop(tx);
    let _ = writer.await;
}

pub async fn handle_resume(socket: WebSocket, registry: Registry, session_id: SessionId) {
    let (sink, mut stream) = socket.split();
    let (tx, rx) = mpsc::channel(registry.config().outbound_queue_size);
    let writer = tokio::spawn(write_messages(sink, rx));

    let Some(text) = next_text(&mut stream).await else {
        drop(tx);
        let _ = writer.await;
        return;
    };

    let payload = match UpstreamMessage::from_json(&text) {
        Ok(UpstreamMessage::Reconnect(payload)) => payload,
        Ok(_) => {
            drop(tx);
            let _ = writer.await;
            return;
        }
        Err(err) => {
            tracing::warn!("failed to deserialize sharer reconnect message: {err}");
            let _ = tx
                .send(reconnect_error(sharer::ReconnectionFailedReason::Invalid))
                .await;
            drop(tx);
            let _ = writer.await;
            return;
        }
    };

    let Some(handle) = registry.get(&session_id) else {
        let _ = tx
            .send(reconnect_error(
                sharer::ReconnectionFailedReason::SessionNotFound,
            ))
            .await;
        drop(tx);
        let _ = writer.await;
        return;
    };

    let reconnect_result = {
        let mut session = lock_session(&handle);
        session.reconnect_sharer(payload, tx.clone())
    };

    if let Err(reason) = reconnect_result {
        let _ = tx.try_send(reconnect_error(reason));
        drop(tx);
        let _ = writer.await;
        return;
    }

    read_sharer_messages(session_id, handle, &registry, &mut stream).await;

    drop(tx);
    let _ = writer.await;
}

async fn read_sharer_messages(
    session_id: SessionId,
    handle: crate::registry::SessionHandle,
    registry: &Registry,
    stream: &mut SplitStream<WebSocket>,
) {
    let mut removed = false;
    while let Some(text) = next_text(stream).await {
        let message = match UpstreamMessage::from_json(&text) {
            Ok(message) => message,
            Err(err) => {
                tracing::warn!("failed to deserialize sharer message: {err}");
                break;
            }
        };

        let action = {
            let mut session = lock_session(&handle);
            session.handle_sharer_message(message, registry.config())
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
        session.mark_sharer_disconnected();
    }
}

async fn write_messages(
    mut sink: futures_util::stream::SplitSink<WebSocket, Message>,
    mut rx: mpsc::Receiver<sharer::DownstreamMessage>,
) {
    while let Some(message) = rx.recv().await {
        let Ok(text) = message.to_json() else {
            tracing::warn!("failed to serialize sharer downstream message");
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
                tracing::warn!("sharer websocket error: {err}");
                return None;
            }
        }
    }
    None
}

#[allow(dead_code)]
fn _assert_sender_type(_: SharerTx) {}
