mod common;

use std::time::Duration;

use session_sharing_protocol::{sharer, viewer};
use session_sharing_protocol_server::Config;

use common::*;

#[tokio::test]
async fn inactivity_timeout_terminates_session() {
    let config = Config::default().with_inactivity_secs(1);
    let (addr, registry, server) = spawn_server_with_config(config).await;
    let (mut sharer_ws, _session_id, _token) = create_session(addr).await;

    tokio::time::sleep(Duration::from_millis(1100)).await;
    registry.maintenance_tick();

    let terminated = read_until_sharer(&mut sharer_ws, |message| {
        matches!(message, sharer::DownstreamMessage::SessionTerminated { .. })
    })
    .await;
    assert!(matches!(
        terminated,
        sharer::DownstreamMessage::SessionTerminated { .. }
    ));

    server.abort();
}

#[tokio::test]
async fn resume_grace_expiry_ends_viewers() {
    let config = Config::default().with_reconnect_grace_secs(1);
    let (addr, registry, server) = spawn_server_with_config(config).await;
    let (sharer_ws, session_id, _token) = create_session(addr).await;
    let (mut viewer_ws, _viewer_id) = join_viewer(addr, session_id, "viewer-a").await;

    drop(sharer_ws);
    tokio::time::sleep(Duration::from_millis(1200)).await;
    registry.maintenance_tick();

    let ended = read_until_viewer(&mut viewer_ws, |message| {
        matches!(message, viewer::DownstreamMessage::SessionEnded { .. })
    })
    .await;
    assert!(matches!(
        ended,
        viewer::DownstreamMessage::SessionEnded { .. }
    ));

    server.abort();
}

#[tokio::test]
async fn ephemeral_session_drops_from_registry_after_end() {
    let (addr, registry, server) = spawn_server().await;
    let (mut sharer_ws, session_id, _token) = create_session(addr).await;
    let (mut viewer_ws, _viewer_id) = join_viewer(addr, session_id, "viewer-a").await;

    send_sharer(
        &mut sharer_ws,
        sharer::UpstreamMessage::EndSession {
            reason: sharer::SessionEndedReason::EndedBySharer,
        },
    )
    .await;
    let _ = read_until_viewer(&mut viewer_ws, |message| {
        matches!(message, viewer::DownstreamMessage::SessionEnded { .. })
    })
    .await;

    // For Ephemeral, the EndSession handler removes the session before the
    // maintenance task ever sees it. A subsequent join attempt should fail
    // with SessionNotFound.
    let mut new_viewer = connect(addr, &format!("/sessions/join/{session_id}")).await;
    send_viewer(&mut new_viewer, viewer_init("late", None, None)).await;
    let denied = read_viewer(&mut new_viewer).await;
    assert!(matches!(
        denied,
        viewer::DownstreamMessage::FailedToJoin {
            reason: viewer::FailedToJoinReason::SessionNotFound
        }
    ));
    assert!(registry.is_empty());

    server.abort();
}

#[tokio::test]
async fn lingering_session_remains_joinable_until_ttl_expires() {
    let config = Config::default().with_lingering_ttl_secs(1);
    let (addr, registry, server) = spawn_server_with_config(config).await;
    let mut sharer_ws = connect(addr, "/sessions/create").await;
    send_sharer(
        &mut sharer_ws,
        sharer_init_with_lifetime("sharer-anon", session_sharing_protocol::sharer::Lifetime::Lingering),
    )
    .await;
    let initialized = read_sharer(&mut sharer_ws).await;
    let session_id = match initialized {
        sharer::DownstreamMessage::SessionInitialized { session_id, .. } => session_id,
        _ => panic!("expected SessionInitialized"),
    };

    send_sharer(
        &mut sharer_ws,
        sharer::UpstreamMessage::EndSession {
            reason: sharer::SessionEndedReason::EndedBySharer,
        },
    )
    .await;
    drop(sharer_ws);

    // Lingering: a late joiner during the TTL window gets a snapshot plus
    // SessionEnded.
    let mut late = connect(addr, &format!("/sessions/join/{session_id}")).await;
    send_viewer(&mut late, viewer_init("late", None, None)).await;
    let joined = read_viewer(&mut late).await;
    assert!(matches!(
        joined,
        viewer::DownstreamMessage::JoinedSuccessfully { .. }
    ));
    let ended = read_until_viewer(&mut late, |message| {
        matches!(message, viewer::DownstreamMessage::SessionEnded { .. })
    })
    .await;
    assert!(matches!(
        ended,
        viewer::DownstreamMessage::SessionEnded { .. }
    ));

    // After the TTL, maintenance drops the session.
    tokio::time::sleep(Duration::from_millis(1100)).await;
    registry.maintenance_tick();
    assert!(registry.is_empty());

    let mut too_late = connect(addr, &format!("/sessions/join/{session_id}")).await;
    send_viewer(&mut too_late, viewer_init("after-ttl", None, None)).await;
    let denied = read_viewer(&mut too_late).await;
    assert!(matches!(
        denied,
        viewer::DownstreamMessage::FailedToJoin {
            reason: viewer::FailedToJoinReason::SessionNotFound
        }
    ));

    server.abort();
}
