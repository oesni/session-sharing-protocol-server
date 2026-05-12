mod common;

use std::time::Duration;

use session_sharing_protocol::{sharer, viewer};

use common::*;

#[tokio::test]
async fn sharer_create_and_viewer_join_exchange_snapshots() {
    let (addr, _registry, server) = spawn_server().await;

    let (mut sharer_ws, session_id, _token) = create_session(addr).await;
    let mut viewer_ws = connect(addr, &format!("/sessions/join/{session_id}")).await;
    send_viewer(&mut viewer_ws, viewer_init("viewer-anon", None, None)).await;

    let joined = read_viewer(&mut viewer_ws).await;
    match joined {
        viewer::DownstreamMessage::JoinedSuccessfully {
            scrollback,
            active_prompt,
            latest_event_no,
            participant_list,
            viewer_id,
            viewer_firebase_uid,
            input_replica_id,
            ..
        } => {
            assert_eq!(scrollback.blocks[0].raw, b"initial scrollback");
            assert!(matches!(
                active_prompt,
                session_sharing_protocol::common::ActivePrompt::PS1
            ));
            assert_eq!(latest_event_no, None);
            assert_eq!(
                participant_list.sharer.info.profile_data.firebase_uid,
                "sharer-anon"
            );
            assert_eq!(participant_list.present_viewers.len(), 1);
            assert_eq!(viewer_firebase_uid, "viewer-anon");
            assert_eq!(input_replica_id.to_string(), format!("viewer-{viewer_id}"));
            assert_ne!(input_replica_id.to_string(), "sharer-replica");
        }
        _ => panic!("expected JoinedSuccessfully"),
    }

    let participant_update = read_until_sharer(&mut sharer_ws, |message| {
        matches!(
            message,
            sharer::DownstreamMessage::ParticipantListUpdated(_)
        )
    })
    .await;
    match participant_update {
        sharer::DownstreamMessage::ParticipantListUpdated(list) => {
            assert_eq!(list.present_viewers.len(), 1);
        }
        _ => unreachable!(),
    }

    server.abort();
}

#[tokio::test]
async fn unexpected_first_create_message_closes_without_initializing() {
    let (addr, registry, server) = spawn_server().await;
    let mut sharer_ws = connect(addr, "/sessions/create").await;

    send_sharer(
        &mut sharer_ws,
        sharer::UpstreamMessage::Ping {
            data: b"not-init".to_vec(),
        },
    )
    .await;

    let closed = tokio::time::timeout(Duration::from_secs(2), read_text(&mut sharer_ws))
        .await
        .unwrap();
    assert!(closed.is_none());
    assert!(registry.is_empty());

    server.abort();
}
