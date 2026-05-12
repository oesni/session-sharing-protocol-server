mod common;

use session_sharing_protocol::{
    common::{
        ActivePrompt, ActivePromptUpdate, AddGuestsResponse, AgentPromptFailureReason,
        AgentPromptRequest, BufferId, CommandExecutionFailureReason, ControlAction,
        ControlActionFailureReason, CrdtOperation, InputOperationId, InputUpdate,
        LinkAccessLevelUpdateResponse, OrderedTerminalEvent, OrderedTerminalEventType, Role,
        ServerConversationToken, WindowSize, WriteToPtyFailureReason, WriteToPtyRequestId,
    },
    sharer, viewer,
};

use common::*;

#[tokio::test]
async fn ordered_terminal_events_fan_out_and_ack() {
    let (addr, _registry, server) = spawn_server().await;
    let (mut sharer_ws, session_id, _token) = create_session(addr).await;
    let (mut viewer_a, _viewer_a_id) = join_viewer(addr, session_id, "viewer-a").await;
    let (mut viewer_b, _viewer_b_id) = join_viewer(addr, session_id, "viewer-b").await;

    let event = OrderedTerminalEvent {
        event_no: 0,
        event_type: OrderedTerminalEventType::PtyBytesRead {
            bytes: b"hello".to_vec(),
        },
    };
    send_sharer(
        &mut sharer_ws,
        sharer::UpstreamMessage::OrderedTerminalEvent(event.clone()),
    )
    .await;

    for viewer_ws in [&mut viewer_a, &mut viewer_b] {
        let received = read_until_viewer(viewer_ws, |message| {
            matches!(message, viewer::DownstreamMessage::OrderedTerminalEvent(_))
        })
        .await;
        match received {
            viewer::DownstreamMessage::OrderedTerminalEvent(received) => {
                assert_eq!(received.event_no, 0);
            }
            _ => unreachable!(),
        }
    }

    let ack = read_until_sharer(&mut sharer_ws, |message| {
        matches!(
            message,
            sharer::DownstreamMessage::EventsProcessedAck { .. }
        )
    })
    .await;
    match ack {
        sharer::DownstreamMessage::EventsProcessedAck {
            latest_processed_event_no,
        } => assert_eq!(latest_processed_event_no, 0),
        _ => unreachable!(),
    }

    server.abort();
}

#[tokio::test]
async fn active_prompt_update_anchored_to_unseen_event_is_dropped() {
    let (addr, _registry, server) = spawn_server().await;
    let (mut sharer_ws, session_id, _token) = create_session(addr).await;
    let (mut viewer_ws, _viewer_id) = join_viewer(addr, session_id, "viewer-a").await;

    send_sharer(
        &mut sharer_ws,
        sharer::UpstreamMessage::UpdateActivePrompt(ActivePromptUpdate {
            active_prompt: ActivePrompt::WarpPrompt("\"from-the-future\"".to_string()),
            last_event_no: 42,
        }),
    )
    .await;

    let saw_update = tokio::time::timeout(std::time::Duration::from_millis(200), async {
        loop {
            let msg = read_viewer(&mut viewer_ws).await;
            if matches!(msg, viewer::DownstreamMessage::ActivePromptUpdated(_)) {
                return true;
            }
        }
    })
    .await;
    assert!(
        saw_update.is_err(),
        "ActivePrompt update referencing an unseen event_no must be dropped"
    );

    send_sharer(
        &mut sharer_ws,
        sharer::UpstreamMessage::OrderedTerminalEvent(OrderedTerminalEvent {
            event_no: 0,
            event_type: OrderedTerminalEventType::PtyBytesRead {
                bytes: b"first".to_vec(),
            },
        }),
    )
    .await;
    let _event = read_until_viewer(&mut viewer_ws, |message| {
        matches!(message, viewer::DownstreamMessage::OrderedTerminalEvent(_))
    })
    .await;

    send_sharer(
        &mut sharer_ws,
        sharer::UpstreamMessage::UpdateActivePrompt(ActivePromptUpdate {
            active_prompt: ActivePrompt::PS1,
            last_event_no: 0,
        }),
    )
    .await;
    let prompt_now = read_until_viewer(&mut viewer_ws, |message| {
        matches!(message, viewer::DownstreamMessage::ActivePromptUpdated(_))
    })
    .await;
    assert!(matches!(
        prompt_now,
        viewer::DownstreamMessage::ActivePromptUpdated(_)
    ));

    server.abort();
}

#[tokio::test]
async fn non_monotonic_ordered_event_is_dropped_and_acked_with_latest() {
    let (addr, _registry, server) = spawn_server().await;
    let (mut sharer_ws, session_id, _token) = create_session(addr).await;
    let (mut viewer_ws, _viewer_id) = join_viewer(addr, session_id, "viewer-a").await;

    send_sharer(
        &mut sharer_ws,
        sharer::UpstreamMessage::OrderedTerminalEvent(OrderedTerminalEvent {
            event_no: 5,
            event_type: OrderedTerminalEventType::PtyBytesRead {
                bytes: b"hello".to_vec(),
            },
        }),
    )
    .await;

    let ack = read_until_sharer(&mut sharer_ws, |message| {
        matches!(
            message,
            sharer::DownstreamMessage::EventsProcessedAck { .. }
        )
    })
    .await;
    match ack {
        sharer::DownstreamMessage::EventsProcessedAck {
            latest_processed_event_no,
        } => assert_eq!(latest_processed_event_no, 5),
        _ => unreachable!(),
    }
    let _first_fanout = read_until_viewer(&mut viewer_ws, |message| {
        matches!(message, viewer::DownstreamMessage::OrderedTerminalEvent(_))
    })
    .await;

    send_sharer(
        &mut sharer_ws,
        sharer::UpstreamMessage::OrderedTerminalEvent(OrderedTerminalEvent {
            event_no: 3,
            event_type: OrderedTerminalEventType::PtyBytesRead {
                bytes: b"backwards".to_vec(),
            },
        }),
    )
    .await;

    let second_ack = read_until_sharer(&mut sharer_ws, |message| {
        matches!(
            message,
            sharer::DownstreamMessage::EventsProcessedAck { .. }
        )
    })
    .await;
    match second_ack {
        sharer::DownstreamMessage::EventsProcessedAck {
            latest_processed_event_no,
        } => assert_eq!(latest_processed_event_no, 5),
        _ => unreachable!(),
    }

    send_sharer(
        &mut sharer_ws,
        sharer::UpstreamMessage::OrderedTerminalEvent(OrderedTerminalEvent {
            event_no: 6,
            event_type: OrderedTerminalEventType::PtyBytesRead {
                bytes: b"forward".to_vec(),
            },
        }),
    )
    .await;

    let resumed = read_until_viewer(&mut viewer_ws, |message| {
        matches!(message, viewer::DownstreamMessage::OrderedTerminalEvent(_))
    })
    .await;
    match resumed {
        viewer::DownstreamMessage::OrderedTerminalEvent(received) => {
            assert_eq!(received.event_no, 6);
            assert!(matches!(
                received.event_type,
                OrderedTerminalEventType::PtyBytesRead { .. }
            ));
        }
        _ => unreachable!(),
    }

    server.abort();
}

#[tokio::test]
async fn viewer_command_requests_route_to_sharer_and_ack_viewer() {
    let (addr, _registry, server) = spawn_server().await;
    let (mut sharer_ws, session_id, _token) = create_session(addr).await;
    let (mut viewer_ws, viewer_id) = join_viewer(addr, session_id, "viewer-a").await;

    send_viewer(
        &mut viewer_ws,
        viewer::UpstreamMessage::ExecuteCommand {
            buffer_id: BufferId::from("buffer-1".to_string()),
            command: "echo hello".to_string(),
        },
    )
    .await;

    let routed = read_until_sharer(&mut sharer_ws, |message| {
        matches!(
            message,
            sharer::DownstreamMessage::CommandExecutionRequested { .. }
        )
    })
    .await;
    match routed {
        sharer::DownstreamMessage::CommandExecutionRequested {
            participant_id,
            command,
            ..
        } => {
            assert_eq!(participant_id, viewer_id);
            assert_eq!(command, "echo hello");
        }
        _ => unreachable!(),
    }

    let ack = read_until_viewer(&mut viewer_ws, |message| {
        matches!(
            message,
            viewer::DownstreamMessage::CommandExecutionRequestInFlight(_)
        )
    })
    .await;
    assert!(matches!(
        ack,
        viewer::DownstreamMessage::CommandExecutionRequestInFlight(_)
    ));

    server.abort();
}

#[tokio::test]
async fn viewer_input_updates_route_to_sharer_and_echo_viewers() {
    let (addr, _registry, server) = spawn_server().await;
    let (mut sharer_ws, session_id, _token) = create_session(addr).await;
    let (mut viewer_a, viewer_a_id) = join_viewer(addr, session_id.clone(), "viewer-a").await;
    let (mut viewer_b, _viewer_b_id) = join_viewer(addr, session_id, "viewer-b").await;

    let update = InputUpdate {
        id: InputOperationId {
            participant_id: viewer_a_id.clone(),
            buffer_id: BufferId::from("init-block".to_string()),
            op_no: 3.into(),
        },
        ops: vec![CrdtOperation(
            br#"{"Edit":{"new_text":"echo hello"}}"#.to_vec(),
        )],
    };
    send_viewer(
        &mut viewer_a,
        viewer::UpstreamMessage::UpdateInput(update.clone()),
    )
    .await;

    let routed = read_until_sharer(&mut sharer_ws, |message| {
        matches!(message, sharer::DownstreamMessage::InputUpdated(_))
    })
    .await;
    match routed {
        sharer::DownstreamMessage::InputUpdated(received) => {
            assert_eq!(received.id.participant_id, viewer_a_id);
            assert_eq!(received.id.buffer_id.to_string(), "init-block");
            assert_eq!(received.id.op_no.as_usize(), 3);
            assert_eq!(received.ops[0].0, br#"{"Edit":{"new_text":"echo hello"}}"#);
        }
        _ => unreachable!(),
    }

    for viewer_ws in [&mut viewer_a, &mut viewer_b] {
        let echoed = read_until_viewer(viewer_ws, |message| {
            matches!(message, viewer::DownstreamMessage::InputUpdated(_))
        })
        .await;
        match echoed {
            viewer::DownstreamMessage::InputUpdated(received) => {
                assert_eq!(received.id.buffer_id.to_string(), "init-block");
                assert_eq!(received.ops[0].0, br#"{"Edit":{"new_text":"echo hello"}}"#);
            }
            _ => unreachable!(),
        }
    }

    server.abort();
}

#[tokio::test]
async fn viewer_write_to_pty_requests_route_to_sharer_and_failures_route_to_viewer() {
    let (addr, _registry, server) = spawn_server().await;
    let (mut sharer_ws, session_id, _token) = create_session(addr).await;
    let (mut viewer_ws, viewer_id) = join_viewer(addr, session_id, "viewer-a").await;

    let request_id = WriteToPtyRequestId {
        participant_id: viewer_id.clone(),
        op_no: 7.into(),
    };
    send_viewer(
        &mut viewer_ws,
        viewer::UpstreamMessage::WriteToPty {
            request_id: request_id.clone(),
            bytes: b"hello\r".to_vec(),
        },
    )
    .await;

    let routed = read_until_sharer(&mut sharer_ws, |message| {
        matches!(
            message,
            sharer::DownstreamMessage::WriteToPtyRequested { .. }
        )
    })
    .await;
    match routed {
        sharer::DownstreamMessage::WriteToPtyRequested { id, bytes } => {
            assert_eq!(id.participant_id, viewer_id);
            assert_eq!(id.op_no.as_usize(), 7);
            assert_eq!(bytes, b"hello\r");
        }
        _ => unreachable!(),
    }

    send_sharer(
        &mut sharer_ws,
        sharer::UpstreamMessage::RejectWriteToPtyRequest {
            id: request_id,
            reason: WriteToPtyFailureReason::InsufficientPermissions,
        },
    )
    .await;

    let failed = read_until_viewer(&mut viewer_ws, |message| {
        matches!(
            message,
            viewer::DownstreamMessage::WriteToPtyRequestFailed { .. }
        )
    })
    .await;
    assert!(matches!(
        failed,
        viewer::DownstreamMessage::WriteToPtyRequestFailed {
            reason: WriteToPtyFailureReason::InsufficientPermissions
        }
    ));

    server.abort();
}

#[tokio::test]
async fn browser_viewer_role_self_grant_reaches_sharer_before_role_request() {
    let (addr, _registry, server) = spawn_server().await;
    let (mut sharer_ws, session_id, _token) = create_session(addr).await;
    let mut viewer_ws = connect(addr, &format!("/sessions/join/{session_id}")).await;
    let mut init = viewer_init("viewer-a", None, None);
    if let viewer::UpstreamMessage::Initialize(payload) = &mut init {
        payload.feature_support.supports_agent_view = true;
        payload.feature_support.supports_full_role = true;
        payload.feature_support.supports_full_role_for_real = true;
    }
    send_viewer(&mut viewer_ws, init).await;
    let joined = read_viewer(&mut viewer_ws).await;
    let viewer_id = match joined {
        viewer::DownstreamMessage::JoinedSuccessfully {
            viewer_id,
            viewer_firebase_uid,
            ..
        } => {
            assert_eq!(viewer_firebase_uid, "viewer-a");
            viewer_id
        }
        _ => panic!("expected JoinedSuccessfully"),
    };

    send_viewer(
        &mut viewer_ws,
        viewer::UpstreamMessage::UpdateUserRole {
            user_uid: "viewer-a".to_string(),
            role: Role::Full,
        },
    )
    .await;
    send_viewer(
        &mut viewer_ws,
        viewer::UpstreamMessage::RequestRole(Role::Full),
    )
    .await;

    let role_changed = read_until_sharer(&mut sharer_ws, |message| {
        matches!(
            message,
            sharer::DownstreamMessage::ParticipantRoleChanged { .. }
        )
    })
    .await;
    match role_changed {
        sharer::DownstreamMessage::ParticipantRoleChanged {
            participant_id,
            role,
        } => {
            assert_eq!(participant_id, viewer_id);
            assert_eq!(role, Role::Full);
        }
        _ => unreachable!(),
    }

    let viewer_role_changed = read_until_viewer(&mut viewer_ws, |message| {
        matches!(
            message,
            viewer::DownstreamMessage::ParticipantRoleChanged { .. }
        )
    })
    .await;
    match viewer_role_changed {
        viewer::DownstreamMessage::ParticipantRoleChanged {
            participant_id,
            role,
            ..
        } => {
            assert_eq!(participant_id, viewer_id);
            assert_eq!(role, Role::Full);
            assert!(role.can_execute());
        }
        _ => unreachable!(),
    }

    let request = read_until_sharer(&mut sharer_ws, |message| {
        matches!(message, sharer::DownstreamMessage::RoleRequested { .. })
    })
    .await;
    match request {
        sharer::DownstreamMessage::RoleRequested {
            participant_id,
            role,
            ..
        } => {
            assert_eq!(participant_id, viewer_id);
            assert_eq!(role, Role::Full);
        }
        _ => unreachable!(),
    }

    server.abort();
}

#[tokio::test]
async fn viewer_agent_prompt_requests_route_to_sharer_and_ack_viewer() {
    let (addr, _registry, server) = spawn_server().await;
    let (mut sharer_ws, session_id, _token) = create_session(addr).await;
    let (mut viewer_ws, viewer_id) = join_viewer(addr, session_id, "viewer-a").await;

    let request = AgentPromptRequest {
        id: Default::default(),
        server_conversation_token: None,
        prompt: "continue the current task".to_string(),
        attachments: Vec::new(),
    };
    send_viewer(
        &mut viewer_ws,
        viewer::UpstreamMessage::SendAgentPrompt(request.clone()),
    )
    .await;

    let routed = read_until_sharer(&mut sharer_ws, |message| {
        matches!(
            message,
            sharer::DownstreamMessage::AgentPromptRequested { .. }
        )
    })
    .await;
    match routed {
        sharer::DownstreamMessage::AgentPromptRequested {
            id,
            participant_id,
            request: routed_request,
        } => {
            assert_eq!(id, request.id);
            assert_eq!(participant_id, viewer_id);
            assert_eq!(routed_request.prompt, "continue the current task");
        }
        _ => unreachable!(),
    }

    let ack = read_until_viewer(&mut viewer_ws, |message| {
        matches!(
            message,
            viewer::DownstreamMessage::AgentPromptRequestInFlight(_)
        )
    })
    .await;
    match ack {
        viewer::DownstreamMessage::AgentPromptRequestInFlight(id) => assert_eq!(id, request.id),
        _ => unreachable!(),
    }

    server.abort();
}

#[tokio::test]
async fn viewer_control_actions_route_to_sharer_and_failures_route_to_viewer() {
    let (addr, _registry, server) = spawn_server().await;
    let (mut sharer_ws, session_id, _token) = create_session(addr).await;
    let (mut viewer_ws, viewer_id) = join_viewer(addr, session_id, "viewer-a").await;
    let server_conversation_token = ServerConversationToken::new();

    send_viewer(
        &mut viewer_ws,
        viewer::UpstreamMessage::SendControlAction(ControlAction::CancelConversation {
            server_conversation_token,
        }),
    )
    .await;

    let routed = read_until_sharer(&mut sharer_ws, |message| {
        matches!(
            message,
            sharer::DownstreamMessage::ControlActionRequested { .. }
        )
    })
    .await;
    let request_id = match routed {
        sharer::DownstreamMessage::ControlActionRequested {
            participant_id,
            request_id,
            action:
                ControlAction::CancelConversation {
                    server_conversation_token: routed_token,
                },
        } => {
            assert_eq!(participant_id, viewer_id);
            assert_eq!(routed_token, server_conversation_token);
            request_id
        }
        _ => unreachable!(),
    };

    send_sharer(
        &mut sharer_ws,
        sharer::UpstreamMessage::RejectControlActionRequest {
            participant_id: viewer_id,
            request_id,
            reason: ControlActionFailureReason::InsufficientPermissions,
        },
    )
    .await;

    let failed = read_until_viewer(&mut viewer_ws, |message| {
        matches!(
            message,
            viewer::DownstreamMessage::ControlActionRequestFailed { .. }
        )
    })
    .await;
    assert!(matches!(
        failed,
        viewer::DownstreamMessage::ControlActionRequestFailed {
            reason: ControlActionFailureReason::InsufficientPermissions
        }
    ));

    server.abort();
}

#[tokio::test]
async fn viewer_terminal_size_reports_route_to_sharer() {
    let (addr, _registry, server) = spawn_server().await;
    let (mut sharer_ws, session_id, _token) = create_session(addr).await;
    let (mut viewer_ws, viewer_id) = join_viewer(addr, session_id, "viewer-a").await;

    send_viewer(
        &mut viewer_ws,
        viewer::UpstreamMessage::ReportTerminalSize {
            window_size: WindowSize {
                num_rows: 42,
                num_cols: 132,
            },
        },
    )
    .await;

    let routed = read_until_sharer(&mut sharer_ws, |message| {
        matches!(
            message,
            sharer::DownstreamMessage::ViewerTerminalSizeReported { .. }
        )
    })
    .await;
    match routed {
        sharer::DownstreamMessage::ViewerTerminalSizeReported {
            participant_id,
            window_size,
        } => {
            assert_eq!(participant_id, viewer_id);
            assert_eq!(window_size.num_rows, 42);
            assert_eq!(window_size.num_cols, 132);
        }
        _ => unreachable!(),
    }

    server.abort();
}

#[tokio::test]
async fn sharer_end_session_notifies_viewers() {
    let (addr, _registry, server) = spawn_server().await;
    let (mut sharer_ws, session_id, _token) = create_session(addr).await;
    let (mut viewer_ws, _viewer_id) = join_viewer(addr, session_id, "viewer-a").await;

    send_sharer(
        &mut sharer_ws,
        sharer::UpstreamMessage::EndSession {
            reason: sharer::SessionEndedReason::EndedBySharer,
        },
    )
    .await;

    let ended = read_until_viewer(&mut viewer_ws, |message| {
        matches!(message, viewer::DownstreamMessage::SessionEnded { .. })
    })
    .await;
    match ended {
        viewer::DownstreamMessage::SessionEnded { reason } => {
            assert!(matches!(reason, viewer::SessionEndedReason::EndedBySharer));
        }
        _ => unreachable!(),
    }

    server.abort();
}

#[tokio::test]
async fn permission_updates_are_responded_to_and_fanned_out() {
    let (addr, _registry, server) = spawn_server().await;
    let (mut sharer_ws, session_id, _token) = create_session(addr).await;
    let (mut viewer_ws, _viewer_id) = join_viewer(addr, session_id, "viewer-a").await;

    send_sharer(
        &mut sharer_ws,
        sharer::UpstreamMessage::UpdateLinkAccessLevel {
            role: Some(Role::Full),
        },
    )
    .await;

    let sharer_response = read_until_sharer(&mut sharer_ws, |message| {
        matches!(
            message,
            sharer::DownstreamMessage::LinkAccessLevelUpdateResponse(_)
        )
    })
    .await;
    match sharer_response {
        sharer::DownstreamMessage::LinkAccessLevelUpdateResponse(
            LinkAccessLevelUpdateResponse::Ok { role },
        ) => assert_eq!(role, Some(Role::Full)),
        _ => panic!("expected link access response"),
    }

    let viewer_update = read_until_viewer(&mut viewer_ws, |message| {
        matches!(
            message,
            viewer::DownstreamMessage::LinkAccessLevelUpdated { .. }
        )
    })
    .await;
    match viewer_update {
        viewer::DownstreamMessage::LinkAccessLevelUpdated { role } => {
            assert_eq!(role, Some(Role::Executor));
        }
        _ => panic!("expected downgraded viewer link update"),
    }

    send_viewer(
        &mut viewer_ws,
        viewer::UpstreamMessage::AddGuests {
            emails: vec!["guest@example.com".to_string()],
            role: Role::Reader,
        },
    )
    .await;

    let sharer_guest_response = read_until_sharer(&mut sharer_ws, |message| {
        matches!(message, sharer::DownstreamMessage::AddGuestsResponse(_))
    })
    .await;
    assert!(matches!(
        sharer_guest_response,
        sharer::DownstreamMessage::AddGuestsResponse(AddGuestsResponse::Success)
    ));

    server.abort();
}

#[tokio::test]
async fn viewer_permission_responses_go_only_to_requester_and_sharer() {
    let (addr, _registry, server) = spawn_server().await;
    let (mut sharer_ws, session_id, _token) = create_session(addr).await;
    let (mut viewer_a, _viewer_a_id) = join_viewer(addr, session_id.clone(), "viewer-a").await;
    let (mut viewer_b, _viewer_b_id) = join_viewer(addr, session_id, "viewer-b").await;

    send_viewer(
        &mut viewer_a,
        viewer::UpstreamMessage::AddGuests {
            emails: vec!["guest@example.com".to_string()],
            role: Role::Reader,
        },
    )
    .await;

    let viewer_a_response = read_until_viewer(&mut viewer_a, |message| {
        matches!(message, viewer::DownstreamMessage::AddGuestsResponse(_))
    })
    .await;
    assert!(matches!(
        viewer_a_response,
        viewer::DownstreamMessage::AddGuestsResponse(AddGuestsResponse::Success)
    ));

    let sharer_response = read_until_sharer(&mut sharer_ws, |message| {
        matches!(message, sharer::DownstreamMessage::AddGuestsResponse(_))
    })
    .await;
    assert!(matches!(
        sharer_response,
        sharer::DownstreamMessage::AddGuestsResponse(AddGuestsResponse::Success)
    ));

    let viewer_b_seen_response = tokio::time::timeout(std::time::Duration::from_millis(200), async {
        loop {
            let msg = read_viewer(&mut viewer_b).await;
            if matches!(msg, viewer::DownstreamMessage::AddGuestsResponse(_)) {
                return true;
            }
        }
    })
    .await;
    assert!(
        viewer_b_seen_response.is_err(),
        "viewer-b must not receive AddGuestsResponse it did not request"
    );

    server.abort();
}

#[tokio::test]
async fn remove_guest_notifies_and_disconnects_matching_viewers() {
    use session_sharing_protocol::viewer::ViewerRemovedReason;
    let (addr, _registry, server) = spawn_server().await;
    let (mut sharer_ws, session_id, _token) = create_session(addr).await;
    let (mut victim_ws, _victim_id) = join_viewer(addr, session_id.clone(), "victim-uid").await;
    let (mut bystander_ws, _bystander_id) = join_viewer(addr, session_id, "bystander-uid").await;

    send_sharer(
        &mut sharer_ws,
        sharer::UpstreamMessage::RemoveGuest {
            user_uid: "victim-uid".to_string(),
        },
    )
    .await;

    let removed = read_until_viewer(&mut victim_ws, |message| {
        matches!(message, viewer::DownstreamMessage::ViewerRemoved { .. })
    })
    .await;
    assert!(matches!(
        removed,
        viewer::DownstreamMessage::ViewerRemoved {
            reason: ViewerRemovedReason::LostAccess
        }
    ));

    let bystander_saw_removed = tokio::time::timeout(std::time::Duration::from_millis(200), async {
        loop {
            let msg = read_viewer(&mut bystander_ws).await;
            if matches!(msg, viewer::DownstreamMessage::ViewerRemoved { .. }) {
                return true;
            }
        }
    })
    .await;
    assert!(
        bystander_saw_removed.is_err(),
        "bystander viewer must not receive ViewerRemoved"
    );

    server.abort();
}

#[tokio::test]
async fn viewer_requests_after_session_end_get_explicit_failures() {
    let (addr, _registry, server) = spawn_server().await;
    let (mut sharer_ws, session_id, _token) = create_session(addr).await;
    let (mut viewer_ws, _viewer_id) = join_viewer(addr, session_id, "viewer-a").await;

    send_sharer(
        &mut sharer_ws,
        sharer::UpstreamMessage::EndSession {
            reason: sharer::SessionEndedReason::EndedBySharer,
        },
    )
    .await;
    let _ended = read_until_viewer(&mut viewer_ws, |message| {
        matches!(message, viewer::DownstreamMessage::SessionEnded { .. })
    })
    .await;

    send_viewer(
        &mut viewer_ws,
        viewer::UpstreamMessage::ExecuteCommand {
            buffer_id: BufferId::from("init-block".to_string()),
            command: "after-end".to_string(),
        },
    )
    .await;
    let in_flight = read_viewer(&mut viewer_ws).await;
    assert!(matches!(
        in_flight,
        viewer::DownstreamMessage::CommandExecutionRequestInFlight(_)
    ));
    let failed = read_viewer(&mut viewer_ws).await;
    assert!(matches!(
        failed,
        viewer::DownstreamMessage::CommandExecutionRequestFailed {
            reason: CommandExecutionFailureReason::StaleBuffer,
            ..
        }
    ));

    send_viewer(
        &mut viewer_ws,
        viewer::UpstreamMessage::SendAgentPrompt(AgentPromptRequest {
            id: Default::default(),
            server_conversation_token: None,
            prompt: "still alive?".to_string(),
            attachments: Vec::new(),
        }),
    )
    .await;
    let agent_in_flight = read_viewer(&mut viewer_ws).await;
    assert!(matches!(
        agent_in_flight,
        viewer::DownstreamMessage::AgentPromptRequestInFlight(_)
    ));
    let agent_failed = read_viewer(&mut viewer_ws).await;
    assert!(matches!(
        agent_failed,
        viewer::DownstreamMessage::AgentPromptRequestFailed {
            reason: AgentPromptFailureReason::InvalidConversation
        }
    ));

    server.abort();
}

#[tokio::test]
async fn legacy_viewers_see_full_roles_downgraded_to_executor() {
    let (addr, _registry, server) = spawn_server().await;
    let (mut sharer_ws, session_id, _token) = create_session(addr).await;
    // Default FeatureSupport leaves supports_full_role_for_real = false.
    let (mut viewer_ws, viewer_id) = join_viewer(addr, session_id, "legacy-viewer").await;

    send_sharer(
        &mut sharer_ws,
        sharer::UpstreamMessage::UpdateRole {
            participant_id: viewer_id.clone(),
            role: Role::Full,
        },
    )
    .await;

    let role_changed = read_until_viewer(&mut viewer_ws, |message| {
        matches!(
            message,
            viewer::DownstreamMessage::ParticipantRoleChanged { .. }
        )
    })
    .await;
    match role_changed {
        viewer::DownstreamMessage::ParticipantRoleChanged {
            participant_id,
            role,
            ..
        } => {
            assert_eq!(participant_id, viewer_id);
            assert_eq!(role, Role::Executor, "Full must downgrade for legacy viewers");
        }
        _ => unreachable!(),
    }

    let participant_list = read_until_viewer(&mut viewer_ws, |message| {
        matches!(message, viewer::DownstreamMessage::ParticipantListUpdated(_))
    })
    .await;
    match participant_list {
        viewer::DownstreamMessage::ParticipantListUpdated(list) => {
            assert!(
                list.viewers.iter().all(|v| v.role != Role::Full),
                "legacy participant_list must not contain Full"
            );
            assert!(
                list.present_viewers.iter().all(|v| v.max_acl != Role::Full),
                "legacy present_viewers must not contain Full"
            );
        }
        _ => unreachable!(),
    }

    server.abort();
}

#[tokio::test]
async fn legacy_viewer_role_request_response_downgrades_full_role() {
    let (addr, _registry, server) = spawn_server().await;
    let (mut sharer_ws, session_id, _token) = create_session(addr).await;
    let (mut viewer_ws, viewer_id) = join_viewer(addr, session_id, "legacy-viewer").await;

    send_viewer(
        &mut viewer_ws,
        viewer::UpstreamMessage::RequestRole(Role::Full),
    )
    .await;
    let _in_flight = read_until_viewer(&mut viewer_ws, |message| {
        matches!(message, viewer::DownstreamMessage::RoleRequestInFlight(_))
    })
    .await;
    let request = read_until_sharer(&mut sharer_ws, |message| {
        matches!(message, sharer::DownstreamMessage::RoleRequested { .. })
    })
    .await;
    let (request_id, role) = match request {
        sharer::DownstreamMessage::RoleRequested {
            request_id, role, ..
        } => (request_id, role),
        _ => unreachable!(),
    };
    assert_eq!(role, Role::Full);

    send_sharer(
        &mut sharer_ws,
        sharer::UpstreamMessage::RespondToRoleRequest {
            participant_id: viewer_id,
            request_id,
            response:
                session_sharing_protocol::common::RoleRequestResponse::Approved {
                    new_role: Role::Full,
                },
        },
    )
    .await;

    let response = read_until_viewer(&mut viewer_ws, |message| {
        matches!(message, viewer::DownstreamMessage::RoleRequestResponse(_))
    })
    .await;
    match response {
        viewer::DownstreamMessage::RoleRequestResponse(
            session_sharing_protocol::common::RoleRequestResponse::Approved { new_role },
        ) => assert_eq!(new_role, Role::Executor),
        _ => panic!("expected downgraded approved response"),
    }

    server.abort();
}

#[tokio::test]
async fn modern_viewers_skip_deprecated_link_access_level_updated() {
    let (addr, _registry, server) = spawn_server().await;
    let (mut sharer_ws, session_id, _token) = create_session(addr).await;

    let mut viewer_ws = connect(addr, &format!("/sessions/join/{session_id}")).await;
    let mut init = viewer_init("modern-viewer", None, None);
    if let viewer::UpstreamMessage::Initialize(payload) = &mut init {
        payload.feature_support.supports_full_role_for_real = true;
    }
    send_viewer(&mut viewer_ws, init).await;
    let _joined = read_until_viewer(&mut viewer_ws, |message| {
        matches!(message, viewer::DownstreamMessage::JoinedSuccessfully { .. })
    })
    .await;

    send_sharer(
        &mut sharer_ws,
        sharer::UpstreamMessage::UpdateLinkAccessLevel {
            role: Some(Role::Reader),
        },
    )
    .await;

    let saw_deprecated = tokio::time::timeout(std::time::Duration::from_millis(200), async {
        loop {
            let msg = read_viewer(&mut viewer_ws).await;
            if matches!(msg, viewer::DownstreamMessage::LinkAccessLevelUpdated { .. }) {
                return true;
            }
        }
    })
    .await;
    assert!(
        saw_deprecated.is_err(),
        "modern viewer must not receive deprecated LinkAccessLevelUpdated"
    );

    server.abort();
}

#[tokio::test]
async fn viewer_link_access_level_update_responds_to_requester() {
    let (addr, _registry, server) = spawn_server().await;
    let (mut sharer_ws, session_id, _token) = create_session(addr).await;
    let (mut viewer_ws, _viewer_id) = join_viewer(addr, session_id, "viewer-a").await;

    send_viewer(
        &mut viewer_ws,
        viewer::UpstreamMessage::UpdateLinkAccessLevel {
            role: Some(Role::Reader),
        },
    )
    .await;

    let viewer_response = read_until_viewer(&mut viewer_ws, |message| {
        matches!(
            message,
            viewer::DownstreamMessage::LinkAccessLevelUpdateResponse(_)
        )
    })
    .await;
    match viewer_response {
        viewer::DownstreamMessage::LinkAccessLevelUpdateResponse(
            LinkAccessLevelUpdateResponse::Ok { role },
        ) => assert_eq!(role, Some(Role::Reader)),
        _ => panic!("expected viewer LinkAccessLevelUpdateResponse"),
    }

    let sharer_response = read_until_sharer(&mut sharer_ws, |message| {
        matches!(
            message,
            sharer::DownstreamMessage::LinkAccessLevelUpdateResponse(_)
        )
    })
    .await;
    match sharer_response {
        sharer::DownstreamMessage::LinkAccessLevelUpdateResponse(
            LinkAccessLevelUpdateResponse::Ok { role },
        ) => assert_eq!(role, Some(Role::Reader)),
        _ => panic!("expected sharer LinkAccessLevelUpdateResponse"),
    }

    server.abort();
}
