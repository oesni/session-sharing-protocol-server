mod common;

use std::time::Duration;

use session_sharing_protocol::{
    common::{OrderedTerminalEvent, OrderedTerminalEventType},
    sharer, viewer,
};
use session_sharing_protocol_server::Config;

use common::*;

#[tokio::test]
async fn oversized_scrollback_fails_initialization() {
    let config = Config::default().with_max_session_bytes(4);
    let (addr, registry, server) = spawn_server_with_config(config).await;
    let mut sharer_ws = connect(addr, "/sessions/create").await;

    send_sharer(&mut sharer_ws, sharer_init("sharer-anon")).await;

    let failed = read_sharer(&mut sharer_ws).await;
    assert!(matches!(
        failed,
        sharer::DownstreamMessage::FailedToInitializeSession {
            reason: sharer::FailedToInitializeSessionReason::ScrollbackTooLarge {}
        }
    ));
    assert!(registry.is_empty());

    server.abort();
}

#[tokio::test]
async fn event_log_byte_cap_trims_oldest_events() {
    let config = Config::default()
        .with_event_log_capacity(64)
        .with_event_log_max_bytes(64);
    let (addr, _registry, server) = spawn_server_with_config(config).await;
    let (mut sharer_ws, session_id, _token) = create_session(addr).await;

    let event_count = 8usize;
    let chunk = vec![b'x'; 16];
    for event_no in 0..event_count {
        send_sharer(
            &mut sharer_ws,
            sharer::UpstreamMessage::OrderedTerminalEvent(OrderedTerminalEvent {
                event_no,
                event_type: OrderedTerminalEventType::PtyBytesRead {
                    bytes: chunk.clone(),
                },
            }),
        )
        .await;
        let _ack = read_until_sharer(&mut sharer_ws, |message| {
            matches!(
                message,
                sharer::DownstreamMessage::EventsProcessedAck { .. }
            )
        })
        .await;
    }

    // A late viewer rejoining with last_received_event_no=None can only
    // catch up on whatever's still in the event log. With 8 events of 16
    // bytes each (128 bytes total) and a 64 byte cap, the oldest events
    // must have been evicted.
    let mut viewer_ws = connect(addr, &format!("/sessions/join/{session_id}")).await;
    send_viewer(&mut viewer_ws, viewer_init("late", None, None)).await;
    let _joined = read_until_viewer(&mut viewer_ws, |message| {
        matches!(message, viewer::DownstreamMessage::JoinedSuccessfully { .. })
    })
    .await;

    let mut received = Vec::new();
    let _ = tokio::time::timeout(Duration::from_millis(200), async {
        loop {
            let msg = read_viewer(&mut viewer_ws).await;
            if let viewer::DownstreamMessage::OrderedTerminalEvent(event) = msg {
                received.push(event.event_no);
            }
        }
    })
    .await;

    assert!(
        received.len() < event_count,
        "byte cap should drop oldest events; got {received:?}"
    );
    let smallest = *received.iter().min().expect("at least one event delivered");
    assert!(
        smallest > 0,
        "earliest catch-up event_no should be > 0 after trimming, got {smallest}"
    );

    server.abort();
}

#[tokio::test]
async fn max_viewer_limit_rejects_extra_joiners() {
    let config = Config::default().with_max_viewers_per_session(1);
    let (addr, _registry, server) = spawn_server_with_config(config).await;
    let (_sharer_ws, session_id, _token) = create_session(addr).await;

    let (_first_viewer, _first_id) = join_viewer(addr, session_id, "viewer-a").await;
    let mut second_viewer = connect(addr, &format!("/sessions/join/{session_id}")).await;
    send_viewer(&mut second_viewer, viewer_init("viewer-b", None, None)).await;

    let failed = read_viewer(&mut second_viewer).await;
    assert!(matches!(
        failed,
        viewer::DownstreamMessage::FailedToJoin {
            reason: viewer::FailedToJoinReason::MaxNumberOfParticipantsReached
        }
    ));

    server.abort();
}
