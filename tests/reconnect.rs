mod common;

use std::time::Duration;

use session_sharing_protocol::{
    common::{OrderedTerminalEvent, OrderedTerminalEventType},
    sharer, viewer,
};

use common::*;

#[tokio::test]
async fn sharer_can_resume_with_reconnect_token_and_default_secret() {
    let (addr, _registry, server) = spawn_server().await;
    let (mut sharer_ws, session_id, token) = create_session(addr).await;

    send_sharer(
        &mut sharer_ws,
        sharer::UpstreamMessage::OrderedTerminalEvent(OrderedTerminalEvent {
            event_no: 0,
            event_type: OrderedTerminalEventType::PtyBytesRead {
                bytes: b"before-disconnect".to_vec(),
            },
        }),
    )
    .await;
    let _ = read_until_sharer(&mut sharer_ws, |message| {
        matches!(
            message,
            sharer::DownstreamMessage::EventsProcessedAck { .. }
        )
    })
    .await;

    drop(sharer_ws);
    tokio::time::sleep(Duration::from_millis(50)).await;

    let mut resumed = connect(addr, &format!("/sessions/{session_id}/resume")).await;
    send_sharer(&mut resumed, reconnect_message(token)).await;

    let reconnected = read_sharer(&mut resumed).await;
    match reconnected {
        sharer::DownstreamMessage::SessionReconnected {
            last_received_event_no,
            ..
        } => assert_eq!(last_received_event_no, Some(0)),
        _ => panic!("expected SessionReconnected"),
    }

    server.abort();
}

#[tokio::test]
async fn sharer_resume_rejects_wrong_reconnect_token() {
    let (addr, _registry, server) = spawn_server().await;
    let (_sharer_ws, session_id, _token) = create_session(addr).await;

    let mut resumed = connect(addr, &format!("/sessions/{session_id}/resume")).await;
    send_sharer(
        &mut resumed,
        reconnect_message(sharer::ReconnectToken::new()),
    )
    .await;

    let rejected = read_sharer(&mut resumed).await;
    match rejected {
        sharer::DownstreamMessage::FailedToReconnect { reason } => {
            assert!(matches!(
                reason,
                sharer::ReconnectionFailedReason::WrongReconnectionToken
            ));
        }
        _ => panic!("expected FailedToReconnect"),
    }

    server.abort();
}

#[tokio::test]
async fn viewer_rejoin_receives_only_events_after_last_received() {
    let (addr, _registry, server) = spawn_server().await;
    let (mut sharer_ws, session_id, _token) = create_session(addr).await;
    let (mut viewer_ws, viewer_id) = join_viewer(addr, session_id, "viewer-a").await;

    send_sharer(
        &mut sharer_ws,
        sharer::UpstreamMessage::OrderedTerminalEvent(OrderedTerminalEvent {
            event_no: 0,
            event_type: OrderedTerminalEventType::PtyBytesRead {
                bytes: b"event-0".to_vec(),
            },
        }),
    )
    .await;
    let first_event = read_until_viewer(&mut viewer_ws, |message| {
        matches!(message, viewer::DownstreamMessage::OrderedTerminalEvent(_))
    })
    .await;
    match first_event {
        viewer::DownstreamMessage::OrderedTerminalEvent(event) => assert_eq!(event.event_no, 0),
        _ => unreachable!(),
    }

    drop(viewer_ws);
    tokio::time::sleep(Duration::from_millis(50)).await;

    send_sharer(
        &mut sharer_ws,
        sharer::UpstreamMessage::OrderedTerminalEvent(OrderedTerminalEvent {
            event_no: 1,
            event_type: OrderedTerminalEventType::PtyBytesRead {
                bytes: b"event-1".to_vec(),
            },
        }),
    )
    .await;

    let mut rejoined = connect(addr, &format!("/sessions/join/{session_id}")).await;
    send_viewer(
        &mut rejoined,
        viewer_init("viewer-a", Some(viewer_id), Some(0)),
    )
    .await;

    assert!(matches!(
        read_viewer(&mut rejoined).await,
        viewer::DownstreamMessage::RejoinedSuccessfully { .. }
    ));
    let catchup = read_viewer(&mut rejoined).await;
    match catchup {
        viewer::DownstreamMessage::OrderedTerminalEvent(event) => assert_eq!(event.event_no, 1),
        _ => panic!("expected catch-up OrderedTerminalEvent"),
    }

    server.abort();
}
