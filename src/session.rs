use std::{
    collections::{HashMap, VecDeque},
    time::Instant,
};

use session_sharing_protocol::{
    common::{AbsentViewer, PresentViewer, Sharer},
    common::{
        AddGuestsResponse, AgentPromptFailureReason, CommandExecutionFailureReason,
        CommandExecutionRequestId, ControlActionFailureReason, ControlActionRequestId,
        FeatureSupport, InputReplicaId, LinkAccessLevelUpdateResponse, OrderedTerminalEvent,
        OrderedTerminalEventType, ParticipantId, ParticipantInfo, ParticipantList,
        ParticipantPresenceUpdate, PendingGuest, ProfileData, RemoveGuestResponse, Role,
        RoleRequestId, RoleRequestResponse, Scrollback, Selection, SessionId, SessionSecret,
        TeamAccessLevelUpdateResponse, TeamAclData, UniversalDeveloperInputContext,
        UniversalDeveloperInputContextUpdate, UserID, Viewer, WindowSize,
        WriteToPtyFailureReason,
    },
    viewer::ViewerRemovedReason,
    sharer::{self, LegacySessionSourceType, Lifetime, ReconnectToken, SessionSourceType},
    viewer,
};
use tokio::sync::mpsc;

use crate::{Config, broadcast, ids};

pub type SharerTx = mpsc::Sender<sharer::DownstreamMessage>;
pub type ViewerTx = mpsc::Sender<viewer::DownstreamMessage>;

#[derive(Clone)]
pub struct ViewerConnection {
    pub tx: Option<ViewerTx>,
    pub firebase_uid: String,
    pub feature_support: FeatureSupport,
    pub role: Role,
    pub selection: Selection,
    pub input_replica_id: InputReplicaId,
}

pub struct Session {
    pub id: SessionId,
    pub secret: SessionSecret,
    pub reconnect_token: ReconnectToken,
    pub sharer_id: ParticipantId,
    pub sharer_firebase_uid: String,
    pub sharer_tx: Option<SharerTx>,
    pub sharer_feature_support: FeatureSupport,
    pub viewers: HashMap<ParticipantId, ViewerConnection>,
    pub participant_list: ParticipantList,
    pub scrollback: Scrollback,
    pub active_prompt: session_sharing_protocol::common::ActivePrompt,
    pub window_size: WindowSize,
    pub universal_developer_input_context: Option<UniversalDeveloperInputContext>,
    pub event_log: VecDeque<OrderedTerminalEvent>,
    pub event_log_bytes: u64,
    pub latest_event_no: Option<usize>,
    pub total_counted_bytes: u64,
    pub init_block_id: session_sharing_protocol::common::BlockId,
    pub input_replica_id: InputReplicaId,
    pub source_type: SessionSourceType,
    pub lifetime: Lifetime,
    pub link_role: Option<Role>,
    pub team_roles: HashMap<String, Role>,
    pub last_sharer_seen: Instant,
    pub sharer_disconnected_since: Option<Instant>,
    pub ended_reason: Option<viewer::SessionEndedReason>,
    pub ended_at: Option<Instant>,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct SessionAction {
    pub remove_session: bool,
    pub close_connection: bool,
}

impl SessionAction {
    pub fn keep_open() -> Self {
        Self::default()
    }

    pub fn close(remove_session: bool) -> Self {
        Self {
            remove_session,
            close_connection: true,
        }
    }
}

impl Session {
    pub fn new(
        init: sharer::InitPayload,
        sharer_tx: SharerTx,
        config: &Config,
    ) -> Result<Self, sharer::FailedToInitializeSessionReason> {
        let initial_bytes = init.scrollback.num_bytes().as_u64();
        if initial_bytes > config.max_session_bytes {
            return Err(sharer::FailedToInitializeSessionReason::ScrollbackTooLarge {});
        }

        let id = ids::session_id();
        let secret = ids::session_secret();
        let reconnect_token = ids::reconnect_token();
        let sharer_id = ids::participant_id();
        let sharer_firebase_uid = uid_from_user_id(&init.user_id);
        let sharer_profile = profile_data(&sharer_firebase_uid, init.input_replica_id.clone());
        let sharer_info = ParticipantInfo {
            id: sharer_id.clone(),
            profile_data: sharer_profile,
            selection: init.selection,
        };
        let participant_list = ParticipantList {
            sharer: Sharer { info: sharer_info },
            ..Default::default()
        };

        Ok(Self {
            id,
            secret,
            reconnect_token,
            sharer_id,
            sharer_firebase_uid,
            sharer_tx: Some(sharer_tx),
            sharer_feature_support: init.feature_support,
            viewers: HashMap::new(),
            participant_list,
            scrollback: init.scrollback,
            active_prompt: init.active_prompt,
            window_size: init.window_size,
            universal_developer_input_context: init.universal_developer_input_context,
            event_log: VecDeque::new(),
            event_log_bytes: 0,
            latest_event_no: None,
            total_counted_bytes: initial_bytes,
            init_block_id: init.init_block_id,
            input_replica_id: init.input_replica_id,
            source_type: init.source_type,
            lifetime: init.lifetime,
            link_role: None,
            team_roles: HashMap::new(),
            last_sharer_seen: Instant::now(),
            sharer_disconnected_since: None,
            ended_reason: None,
            ended_at: None,
        })
    }

    pub fn initialized_message(&self) -> sharer::DownstreamMessage {
        sharer::DownstreamMessage::SessionInitialized {
            session_id: self.id,
            session_secret: self.secret.clone(),
            reconnect_token: self.reconnect_token.clone(),
            sharer_id: self.sharer_id.clone(),
            sharer_firebase_uid: self.sharer_firebase_uid.clone(),
        }
    }

    pub fn reconnect_sharer(
        &mut self,
        payload: sharer::ReconnectPayload,
        tx: SharerTx,
    ) -> Result<(), sharer::ReconnectionFailedReason> {
        if self.ended_reason.is_some() {
            return Err(sharer::ReconnectionFailedReason::SessionNotFound);
        }
        if payload.reconnect_token != self.reconnect_token {
            return Err(sharer::ReconnectionFailedReason::WrongReconnectionToken);
        }

        self.sharer_feature_support = payload.feature_support;
        self.participant_list.sharer.info.selection = payload.selection;
        self.sharer_tx = Some(tx);
        self.sharer_disconnected_since = None;
        self.last_sharer_seen = Instant::now();

        self.send_to_sharer(sharer::DownstreamMessage::SessionReconnected {
            last_received_event_no: self.latest_event_no,
            participant_list: self.participant_list.clone(),
        });
        self.broadcast_participant_list();
        Ok(())
    }

    pub fn join_viewer(
        &mut self,
        init: viewer::InitPayload,
        tx: ViewerTx,
        config: &Config,
    ) -> Result<(ParticipantId, bool), viewer::FailedToJoinReason> {
        let is_rejoin = init.viewer_id.is_some();
        let viewer_id = init.viewer_id.unwrap_or_else(ids::participant_id);
        let present_count = self
            .viewers
            .values()
            .filter(|viewer| viewer.tx.is_some())
            .count();
        let is_already_known = self.viewers.contains_key(&viewer_id);
        if !is_already_known && present_count >= config.max_viewers_per_session {
            return Err(viewer::FailedToJoinReason::MaxNumberOfParticipantsReached);
        }

        let uid = uid_from_user_id(&init.user_id);
        let role = self
            .viewers
            .get(&viewer_id)
            .map(|viewer| viewer.role)
            .or(self.link_role)
            .unwrap_or_default();
        let input_replica_id = self
            .viewers
            .get(&viewer_id)
            .map(|viewer| viewer.input_replica_id.clone())
            .unwrap_or_else(|| InputReplicaId::from(format!("viewer-{viewer_id}")));

        let connection = ViewerConnection {
            tx: Some(tx),
            firebase_uid: uid.clone(),
            feature_support: init.feature_support,
            role,
            selection: self
                .viewers
                .get(&viewer_id)
                .map(|viewer| viewer.selection.clone())
                .unwrap_or_default(),
            input_replica_id: input_replica_id.clone(),
        };
        self.viewers.insert(viewer_id.clone(), connection);
        self.mark_viewer_present(&viewer_id, &uid, role, input_replica_id.clone());

        if is_rejoin {
            self.send_to_viewer(
                &viewer_id,
                viewer::DownstreamMessage::RejoinedSuccessfully {
                    participant_list: Box::new(self.participant_list.clone()),
                },
            );
        } else {
            #[allow(deprecated)]
            self.send_to_viewer(
                &viewer_id,
                viewer::DownstreamMessage::JoinedSuccessfully {
                    scrollback: Box::new(self.scrollback.clone()),
                    active_prompt: self.active_prompt.clone(),
                    latest_event_no: self.latest_event_no,
                    window_size: self.window_size,
                    participant_list: Box::new(self.participant_list.clone()),
                    viewer_id: viewer_id.clone(),
                    viewer_firebase_uid: uid,
                    init_block_id: self.init_block_id.clone(),
                    input_replica_id: input_replica_id.clone(),
                    universal_developer_input_context: self
                        .universal_developer_input_context
                        .clone(),
                    source_type: LegacySessionSourceType::from(&self.source_type),
                    detailed_source_type: self.source_type.clone(),
                },
            );
        }

        let catch_up_after = init.last_received_event_no;
        for event in self.events_after(catch_up_after) {
            self.send_to_viewer(
                &viewer_id,
                viewer::DownstreamMessage::OrderedTerminalEvent(event),
            );
        }

        if let Some(reason) = self.ended_reason {
            self.send_to_viewer(
                &viewer_id,
                viewer::DownstreamMessage::SessionEnded { reason },
            );
            if let Some(viewer) = self.viewers.get_mut(&viewer_id) {
                viewer.tx = None;
            }
            return Ok((viewer_id, true));
        }

        self.broadcast_participant_list();
        Ok((viewer_id, false))
    }

    pub fn handle_sharer_message(
        &mut self,
        message: sharer::UpstreamMessage,
        config: &Config,
    ) -> SessionAction {
        self.last_sharer_seen = Instant::now();

        if self.add_counted_bytes(message.num_bytes().as_u64(), config) {
            return self.terminate_for_size_limit();
        }

        match message {
            sharer::UpstreamMessage::Initialize(_) | sharer::UpstreamMessage::Reconnect(_) => {
                SessionAction::keep_open()
            }
            sharer::UpstreamMessage::Ping { data } => {
                self.send_to_sharer(sharer::DownstreamMessage::Pong { data });
                SessionAction::keep_open()
            }
            sharer::UpstreamMessage::EndSession { reason } => {
                let viewer_reason = broadcast::viewer_end_reason(reason);
                self.finish_for_viewers(viewer_reason)
            }
            sharer::UpstreamMessage::UpdateActivePrompt(update) => {
                // The protocol carries the event_no of the last OrderedTerminalEvent
                // the sharer has shared. If the update references an event we
                // haven't seen yet, the sharer is out of order; drop the update so
                // late viewers don't apply a prompt anchored to a missing event.
                if update.last_event_no > self.latest_event_no.unwrap_or(0) {
                    tracing::warn!(
                        session_id = %self.id,
                        update_last_event_no = update.last_event_no,
                        latest_event_no = ?self.latest_event_no,
                        "dropping ActivePrompt update anchored to an unseen event_no"
                    );
                    return SessionAction::keep_open();
                }
                self.active_prompt = update.active_prompt.clone();
                self.broadcast_viewers(viewer::DownstreamMessage::ActivePromptUpdated(update));
                SessionAction::keep_open()
            }
            sharer::UpstreamMessage::UpdateUniversalDeveloperInputContext(update) => {
                self.apply_universal_developer_input_context_update(update.clone());
                self.broadcast_viewers(
                    viewer::DownstreamMessage::UniversalDeveloperInputContextUpdated(update),
                );
                SessionAction::keep_open()
            }
            sharer::UpstreamMessage::OrderedTerminalEvent(event) => {
                let accepted = self.record_ordered_event(event.clone(), config);
                if accepted {
                    self.broadcast_viewers(viewer::DownstreamMessage::OrderedTerminalEvent(
                        event.clone(),
                    ));
                }
                if let Some(latest_processed_event_no) = self.latest_event_no {
                    self.send_to_sharer(sharer::DownstreamMessage::EventsProcessedAck {
                        latest_processed_event_no,
                    });
                }
                SessionAction::keep_open()
            }
            sharer::UpstreamMessage::UpdateSelection(update) => {
                self.participant_list.sharer.info.selection = update.selection.clone();
                self.broadcast_presence(self.sharer_id.clone(), update.selection);
                SessionAction::keep_open()
            }
            sharer::UpstreamMessage::UpdateRole {
                participant_id,
                role,
            } => {
                self.update_participant_role(
                    &participant_id,
                    role,
                    sharer::RoleUpdateReason::UpdatedBySharer,
                );
                SessionAction::keep_open()
            }
            sharer::UpstreamMessage::UpdateUserRole { user_uid, role } => {
                self.update_user_role(&user_uid, role);
                SessionAction::keep_open()
            }
            sharer::UpstreamMessage::UpdatePendingUserRole { email, role } => {
                self.update_pending_guest_role(&email, role);
                self.send_to_sharer(sharer::DownstreamMessage::UpdatePendingUserRoleResponse(
                    session_sharing_protocol::common::UpdatePendingUserRoleResponse::Success,
                ));
                self.broadcast_participant_list();
                SessionAction::keep_open()
            }
            sharer::UpstreamMessage::RespondToRoleRequest {
                participant_id,
                request_id: _,
                response,
            } => {
                if let RoleRequestResponse::Approved { new_role } = response {
                    self.update_participant_role(
                        &participant_id,
                        new_role,
                        sharer::RoleUpdateReason::UpdatedBySharer,
                    );
                    self.send_to_viewer(
                        &participant_id,
                        viewer::DownstreamMessage::RoleRequestResponse(
                            RoleRequestResponse::Approved { new_role },
                        ),
                    );
                } else {
                    self.send_to_viewer(
                        &participant_id,
                        viewer::DownstreamMessage::RoleRequestResponse(response),
                    );
                }
                SessionAction::keep_open()
            }
            sharer::UpstreamMessage::UpdateAllRolesToReader { reason } => {
                let ids: Vec<_> = self.viewers.keys().cloned().collect();
                for participant_id in ids {
                    self.update_participant_role(&participant_id, Role::Reader, reason);
                }
                SessionAction::keep_open()
            }
            sharer::UpstreamMessage::UpdateInput(update) => {
                self.broadcast_viewers(viewer::DownstreamMessage::InputUpdated(update));
                SessionAction::keep_open()
            }
            sharer::UpstreamMessage::RejectInputUpdate { id, reason } => {
                self.broadcast_viewers(viewer::DownstreamMessage::InputUpdateRejected {
                    id: id.clone(),
                    reason,
                });
                self.send_to_sharer(sharer::DownstreamMessage::InputUpdateRejectedAck { id });
                SessionAction::keep_open()
            }
            sharer::UpstreamMessage::RejectCommandExecutionRequest {
                id,
                participant_id,
                reason,
            } => {
                self.send_to_viewer(
                    &participant_id,
                    viewer::DownstreamMessage::CommandExecutionRequestFailed { id, reason },
                );
                SessionAction::keep_open()
            }
            sharer::UpstreamMessage::RejectWriteToPtyRequest { id, reason } => {
                self.send_to_viewer(
                    &id.participant_id.clone(),
                    viewer::DownstreamMessage::WriteToPtyRequestFailed { reason },
                );
                SessionAction::keep_open()
            }
            sharer::UpstreamMessage::RejectAgentPromptRequest {
                id: _,
                participant_id,
                reason,
            } => {
                self.send_to_viewer(
                    &participant_id,
                    viewer::DownstreamMessage::AgentPromptRequestFailed { reason },
                );
                SessionAction::keep_open()
            }
            sharer::UpstreamMessage::RejectControlActionRequest {
                participant_id,
                request_id: _,
                reason,
            } => {
                self.send_to_viewer(
                    &participant_id,
                    viewer::DownstreamMessage::ControlActionRequestFailed { reason },
                );
                SessionAction::keep_open()
            }
            sharer::UpstreamMessage::UpdateLinkAccessLevel { role } => {
                self.update_link_access_level(role);
                self.send_to_sharer(sharer::DownstreamMessage::LinkAccessLevelUpdateResponse(
                    LinkAccessLevelUpdateResponse::Ok { role },
                ));
                SessionAction::keep_open()
            }
            sharer::UpstreamMessage::UpdateTeamAccessLevel { team_uid, role } => {
                let response = self.update_team_access_level(team_uid, role);
                self.send_to_sharer(sharer::DownstreamMessage::TeamAccessLevelUpdateResponse(
                    response,
                ));
                SessionAction::keep_open()
            }
            sharer::UpstreamMessage::AddGuests { emails, role } => {
                self.add_guests(emails, role);
                self.send_to_sharer(sharer::DownstreamMessage::AddGuestsResponse(
                    AddGuestsResponse::Success,
                ));
                SessionAction::keep_open()
            }
            sharer::UpstreamMessage::RemoveGuest { user_uid } => {
                self.remove_guest(&user_uid);
                self.send_to_sharer(sharer::DownstreamMessage::RemoveGuestResponse(
                    RemoveGuestResponse::Success,
                ));
                SessionAction::keep_open()
            }
            sharer::UpstreamMessage::RemovePendingGuest { email } => {
                self.remove_pending_guest(&email);
                self.send_to_sharer(sharer::DownstreamMessage::RemoveGuestResponse(
                    RemoveGuestResponse::Success,
                ));
                SessionAction::keep_open()
            }
        }
    }

    pub fn handle_viewer_message(
        &mut self,
        participant_id: &ParticipantId,
        message: viewer::UpstreamMessage,
        config: &Config,
    ) -> SessionAction {
        if self.add_counted_bytes(message.num_bytes().as_u64(), config) {
            return self.terminate_for_size_limit();
        }

        if self.ended_reason.is_some() {
            return self.fail_viewer_message_after_end(participant_id, message);
        }

        match message {
            viewer::UpstreamMessage::Initialize(_) => SessionAction::keep_open(),
            viewer::UpstreamMessage::Ping { data } => {
                self.send_to_viewer(participant_id, viewer::DownstreamMessage::Pong { data });
                SessionAction::keep_open()
            }
            viewer::UpstreamMessage::UpdateSelection(update) => {
                if let Some(viewer) = self.viewers.get_mut(participant_id) {
                    viewer.selection = update.selection.clone();
                }
                self.update_viewer_selection(participant_id, update.selection.clone());
                self.broadcast_presence(participant_id.clone(), update.selection);
                SessionAction::keep_open()
            }
            viewer::UpstreamMessage::RequestRole(role) => {
                let request_id = RoleRequestId::new();
                self.send_to_sharer(sharer::DownstreamMessage::RoleRequested {
                    participant_id: participant_id.clone(),
                    request_id: request_id.clone(),
                    role,
                });
                self.send_to_viewer(
                    participant_id,
                    viewer::DownstreamMessage::RoleRequestInFlight(request_id),
                );
                SessionAction::keep_open()
            }
            viewer::UpstreamMessage::CancelRoleRequest(request_id) => {
                self.send_to_sharer(sharer::DownstreamMessage::RoleRequestCancelled {
                    participant_id: participant_id.clone(),
                    request_id,
                });
                SessionAction::keep_open()
            }
            viewer::UpstreamMessage::UpdateInput(update) => {
                self.send_to_sharer(sharer::DownstreamMessage::InputUpdated(update.clone()));
                self.broadcast_viewers(viewer::DownstreamMessage::InputUpdated(update));
                SessionAction::keep_open()
            }
            viewer::UpstreamMessage::ExecuteCommand { buffer_id, command } => {
                let id = CommandExecutionRequestId::new();
                self.send_to_sharer(sharer::DownstreamMessage::CommandExecutionRequested {
                    id: id.clone(),
                    participant_id: participant_id.clone(),
                    buffer_id,
                    command,
                });
                self.send_to_viewer(
                    participant_id,
                    viewer::DownstreamMessage::CommandExecutionRequestInFlight(id),
                );
                SessionAction::keep_open()
            }
            viewer::UpstreamMessage::WriteToPty { request_id, bytes } => {
                self.send_to_sharer(sharer::DownstreamMessage::WriteToPtyRequested {
                    id: request_id,
                    bytes,
                });
                SessionAction::keep_open()
            }
            viewer::UpstreamMessage::SendAgentPrompt(request) => {
                let id = request.id.clone();
                self.send_to_sharer(sharer::DownstreamMessage::AgentPromptRequested {
                    id: id.clone(),
                    participant_id: participant_id.clone(),
                    request,
                });
                self.send_to_viewer(
                    participant_id,
                    viewer::DownstreamMessage::AgentPromptRequestInFlight(id),
                );
                SessionAction::keep_open()
            }
            viewer::UpstreamMessage::UpdateUniversalDeveloperInputContext(update) => {
                self.apply_universal_developer_input_context_update(update.clone());
                self.send_to_sharer(
                    sharer::DownstreamMessage::UniversalDeveloperInputContextUpdated(
                        update.clone(),
                    ),
                );
                self.broadcast_viewers(
                    viewer::DownstreamMessage::UniversalDeveloperInputContextUpdated(update),
                );
                SessionAction::keep_open()
            }
            viewer::UpstreamMessage::SendControlAction(action) => {
                let request_id = ControlActionRequestId::new();
                self.send_to_sharer(sharer::DownstreamMessage::ControlActionRequested {
                    participant_id: participant_id.clone(),
                    request_id,
                    action,
                });
                SessionAction::keep_open()
            }
            viewer::UpstreamMessage::Reauthenticated { user_id } => {
                self.reauthenticate_viewer(participant_id, user_id);
                SessionAction::keep_open()
            }
            viewer::UpstreamMessage::UpdateLinkAccessLevel { role } => {
                self.update_link_access_level(role);
                self.send_to_viewer(
                    participant_id,
                    viewer::DownstreamMessage::LinkAccessLevelUpdateResponse(
                        LinkAccessLevelUpdateResponse::Ok { role },
                    ),
                );
                self.send_to_sharer(sharer::DownstreamMessage::LinkAccessLevelUpdateResponse(
                    LinkAccessLevelUpdateResponse::Ok { role },
                ));
                SessionAction::keep_open()
            }
            viewer::UpstreamMessage::UpdateTeamAccessLevel { team_uid, role } => {
                let response = self.update_team_access_level(team_uid, role);
                self.send_to_viewer(
                    participant_id,
                    viewer::DownstreamMessage::TeamAccessLevelUpdateResponse(response.clone()),
                );
                self.send_to_sharer(sharer::DownstreamMessage::TeamAccessLevelUpdateResponse(
                    response,
                ));
                SessionAction::keep_open()
            }
            viewer::UpstreamMessage::AddGuests { emails, role } => {
                self.add_guests(emails, role);
                self.send_to_viewer(
                    participant_id,
                    viewer::DownstreamMessage::AddGuestsResponse(AddGuestsResponse::Success),
                );
                self.send_to_sharer(sharer::DownstreamMessage::AddGuestsResponse(
                    AddGuestsResponse::Success,
                ));
                SessionAction::keep_open()
            }
            viewer::UpstreamMessage::RemoveGuest { user_uid } => {
                self.remove_guest(&user_uid);
                self.send_to_viewer(
                    participant_id,
                    viewer::DownstreamMessage::RemoveGuestResponse(RemoveGuestResponse::Success),
                );
                self.send_to_sharer(sharer::DownstreamMessage::RemoveGuestResponse(
                    RemoveGuestResponse::Success,
                ));
                SessionAction::keep_open()
            }
            viewer::UpstreamMessage::RemovePendingGuest { email } => {
                self.remove_pending_guest(&email);
                self.send_to_viewer(
                    participant_id,
                    viewer::DownstreamMessage::RemoveGuestResponse(RemoveGuestResponse::Success),
                );
                self.send_to_sharer(sharer::DownstreamMessage::RemoveGuestResponse(
                    RemoveGuestResponse::Success,
                ));
                SessionAction::keep_open()
            }
            viewer::UpstreamMessage::UpdateUserRole { user_uid, role } => {
                self.update_user_role(&user_uid, role);
                SessionAction::keep_open()
            }
            viewer::UpstreamMessage::UpdatePendingUserRole { email, role } => {
                self.update_pending_guest_role(&email, role);
                let response =
                    session_sharing_protocol::common::UpdatePendingUserRoleResponse::Success;
                self.send_to_viewer(
                    participant_id,
                    viewer::DownstreamMessage::UpdatePendingUserRoleResponse(response),
                );
                self.send_to_sharer(sharer::DownstreamMessage::UpdatePendingUserRoleResponse(
                    response,
                ));
                self.broadcast_participant_list();
                SessionAction::keep_open()
            }
            viewer::UpstreamMessage::ReportTerminalSize { window_size } => {
                self.send_to_sharer(sharer::DownstreamMessage::ViewerTerminalSizeReported {
                    participant_id: participant_id.clone(),
                    window_size,
                });
                SessionAction::keep_open()
            }
        }
    }

    pub fn mark_sharer_disconnected(&mut self) {
        self.sharer_tx = None;
        if self.ended_reason.is_none() {
            self.sharer_disconnected_since = Some(Instant::now());
        }
    }

    pub fn mark_viewer_disconnected(&mut self, participant_id: &ParticipantId) {
        self.mark_viewer_disconnected_silent(participant_id);
        self.broadcast_participant_list();
    }

    fn mark_viewer_disconnected_silent(&mut self, participant_id: &ParticipantId) {
        if let Some(viewer) = self.viewers.get_mut(participant_id) {
            viewer.tx = None;
        }
        self.mark_viewer_absent(participant_id);
    }

    pub fn apply_maintenance(&mut self, now: Instant, config: &Config) -> bool {
        if let Some(ended_at) = self.ended_at {
            return matches!(self.lifetime, Lifetime::Ephemeral)
                || now.duration_since(ended_at) >= config.lingering_ttl();
        }

        if self.sharer_tx.as_ref().is_some_and(|_| {
            now.duration_since(self.last_sharer_seen) >= config.inactivity_timeout()
        }) {
            let remove = self.finish_with_server_termination(
                sharer::SessionTerminatedReason::internal_server_error("inactivity limit reached"),
                viewer::SessionEndedReason::InactivityLimitReached,
            );
            return remove;
        }

        if self
            .sharer_disconnected_since
            .is_some_and(|since| now.duration_since(since) >= config.reconnect_grace())
        {
            let remove =
                self.finish_for_viewers(viewer::SessionEndedReason::InactivityLimitReached);
            return remove.remove_session;
        }

        false
    }

    fn add_counted_bytes(&mut self, bytes: u64, config: &Config) -> bool {
        self.total_counted_bytes = self.total_counted_bytes.saturating_add(bytes);
        self.total_counted_bytes > config.max_session_bytes
    }

    fn terminate_for_size_limit(&mut self) -> SessionAction {
        let remove = self.finish_with_server_termination(
            sharer::SessionTerminatedReason::ExceededSizeLimit,
            viewer::SessionEndedReason::ExceededSizeLimit,
        );
        SessionAction::close(remove)
    }

    fn finish_with_server_termination(
        &mut self,
        sharer_reason: sharer::SessionTerminatedReason,
        viewer_reason: viewer::SessionEndedReason,
    ) -> bool {
        self.send_to_sharer(sharer::DownstreamMessage::SessionTerminated {
            reason: sharer_reason,
        });
        self.end_live_connections(viewer_reason)
    }

    fn finish_for_viewers(&mut self, viewer_reason: viewer::SessionEndedReason) -> SessionAction {
        let remove = self.end_live_connections(viewer_reason);
        SessionAction::close(remove)
    }

    fn end_live_connections(&mut self, viewer_reason: viewer::SessionEndedReason) -> bool {
        if self.ended_reason.is_none() {
            self.ended_reason = Some(viewer_reason);
            self.ended_at = Some(Instant::now());
        }
        self.broadcast_viewers(viewer::DownstreamMessage::SessionEnded {
            reason: viewer_reason,
        });
        self.sharer_tx = None;
        matches!(self.lifetime, Lifetime::Ephemeral)
    }

    fn record_ordered_event(&mut self, event: OrderedTerminalEvent, config: &Config) -> bool {
        if let Some(latest) = self.latest_event_no
            && event.event_no <= latest
        {
            tracing::warn!(
                session_id = %self.id,
                incoming_event_no = event.event_no,
                latest_event_no = latest,
                "dropping non-monotonic ordered terminal event"
            );
            return false;
        }
        self.latest_event_no = Some(event.event_no);
        let stored = if let OrderedTerminalEventType::Resize { window_size } = event.event_type {
            self.window_size = window_size;
            OrderedTerminalEvent {
                event_no: event.event_no,
                event_type: OrderedTerminalEventType::Resize { window_size },
            }
        } else {
            event
        };
        let stored_bytes = stored.num_bytes().as_u64();
        self.event_log.push_back(stored);
        self.event_log_bytes = self.event_log_bytes.saturating_add(stored_bytes);
        while self.event_log.len() > config.event_log_capacity
            || self.event_log_bytes > config.event_log_max_bytes
        {
            let Some(front) = self.event_log.pop_front() else {
                break;
            };
            let front_bytes = front.num_bytes().as_u64();
            self.event_log_bytes = self.event_log_bytes.saturating_sub(front_bytes);
        }
        true
    }

    fn events_after(&self, last_received_event_no: Option<usize>) -> Vec<OrderedTerminalEvent> {
        self.event_log
            .iter()
            .filter(|event| {
                last_received_event_no
                    .map(|last| event.event_no > last)
                    .unwrap_or(true)
            })
            .cloned()
            .collect()
    }

    fn apply_universal_developer_input_context_update(
        &mut self,
        update: UniversalDeveloperInputContextUpdate,
    ) {
        let current = self
            .universal_developer_input_context
            .take()
            .unwrap_or_default();
        self.universal_developer_input_context = Some(update.merge_into(current));
    }

    fn fail_viewer_message_after_end(
        &mut self,
        participant_id: &ParticipantId,
        message: viewer::UpstreamMessage,
    ) -> SessionAction {
        use viewer::DownstreamMessage as D;
        use viewer::UpstreamMessage as U;
        match message {
            U::Ping { data } => {
                self.send_to_viewer(participant_id, D::Pong { data });
            }
            U::ExecuteCommand { .. } => {
                let id = CommandExecutionRequestId::new();
                self.send_to_viewer(participant_id, D::CommandExecutionRequestInFlight(id.clone()));
                self.send_to_viewer(
                    participant_id,
                    D::CommandExecutionRequestFailed {
                        id,
                        reason: CommandExecutionFailureReason::StaleBuffer,
                    },
                );
            }
            U::WriteToPty { .. } => {
                self.send_to_viewer(
                    participant_id,
                    D::WriteToPtyRequestFailed {
                        reason: WriteToPtyFailureReason::StaleBuffer,
                    },
                );
            }
            U::SendAgentPrompt(request) => {
                self.send_to_viewer(participant_id, D::AgentPromptRequestInFlight(request.id));
                self.send_to_viewer(
                    participant_id,
                    D::AgentPromptRequestFailed {
                        reason: AgentPromptFailureReason::InvalidConversation,
                    },
                );
            }
            U::SendControlAction(_) => {
                self.send_to_viewer(
                    participant_id,
                    D::ControlActionRequestFailed {
                        reason: ControlActionFailureReason::SharerUnavailable,
                    },
                );
            }
            _ => {}
        }
        SessionAction::keep_open()
    }

    fn send_to_sharer(&mut self, message: sharer::DownstreamMessage) {
        let failed = self
            .sharer_tx
            .as_ref()
            .is_some_and(|tx| tx.try_send(message).is_err());
        if failed {
            self.sharer_tx = None;
            self.sharer_disconnected_since = Some(Instant::now());
        }
    }

    fn send_to_viewer(
        &mut self,
        participant_id: &ParticipantId,
        message: viewer::DownstreamMessage,
    ) {
        if !self.try_send_to_viewer(participant_id, message) {
            self.mark_viewer_disconnected(participant_id);
        }
    }

    fn try_send_to_viewer(
        &mut self,
        participant_id: &ParticipantId,
        mut message: viewer::DownstreamMessage,
    ) -> bool {
        let Some(viewer) = self.viewers.get(participant_id) else {
            return true;
        };
        if !viewer.feature_support.supports_full_role_for_real {
            message.downgrade_full_roles();
        }
        let failed = viewer
            .tx
            .as_ref()
            .is_some_and(|tx| tx.try_send(message).is_err());
        !failed
    }

    fn broadcast_viewers(&mut self, message: viewer::DownstreamMessage) {
        self.broadcast_viewers_filtered(message, |_| true);
    }

    /// Send `message` to every viewer for which `predicate` returns true.
    /// Used to gate deprecated wire messages to clients that still need them.
    fn broadcast_viewers_filtered(
        &mut self,
        message: viewer::DownstreamMessage,
        predicate: impl Fn(&ViewerConnection) -> bool,
    ) {
        let ids: Vec<_> = self
            .viewers
            .iter()
            .filter_map(|(id, viewer)| predicate(viewer).then(|| id.clone()))
            .collect();
        let mut failed = Vec::new();
        for id in ids {
            if !self.try_send_to_viewer(&id, message.clone()) {
                failed.push(id);
            }
        }
        if !failed.is_empty() {
            for id in &failed {
                self.mark_viewer_disconnected_silent(id);
            }
            self.broadcast_participant_list();
        }
    }

    fn broadcast_participant_list(&mut self) {
        let list = self.participant_list.clone();
        self.send_to_sharer(sharer::DownstreamMessage::ParticipantListUpdated(
            list.clone(),
        ));
        self.broadcast_viewers(viewer::DownstreamMessage::ParticipantListUpdated(list));
    }

    fn broadcast_presence(&mut self, participant_id: ParticipantId, selection: Selection) {
        let update = ParticipantPresenceUpdate {
            participant_id,
            update: session_sharing_protocol::common::PresenceUpdate::Selection(selection),
        };
        self.send_to_sharer(sharer::DownstreamMessage::ParticipantPresenceUpdated(
            update.clone(),
        ));
        self.broadcast_viewers(viewer::DownstreamMessage::ParticipantPresenceUpdated(
            update,
        ));
    }

    fn mark_viewer_present(
        &mut self,
        participant_id: &ParticipantId,
        firebase_uid: &str,
        role: Role,
        input_replica_id: InputReplicaId,
    ) {
        let selection = self
            .viewers
            .get(participant_id)
            .map(|viewer| viewer.selection.clone())
            .unwrap_or_default();
        let info = ParticipantInfo {
            id: participant_id.clone(),
            profile_data: profile_data(firebase_uid, input_replica_id),
            selection,
        };

        if let Some(viewer) = self
            .participant_list
            .viewers
            .iter_mut()
            .find(|viewer| viewer.info.id == *participant_id)
        {
            viewer.info = info.clone();
            viewer.role = role;
            viewer.is_present = true;
        } else {
            self.participant_list.viewers.push(Viewer {
                info: info.clone(),
                role,
                is_present: true,
            });
        }

        self.participant_list
            .absent_viewers
            .retain(|viewer| viewer.info.id != *participant_id);
        if let Some(viewer) = self
            .participant_list
            .present_viewers
            .iter_mut()
            .find(|viewer| viewer.info.id == *participant_id)
        {
            viewer.info = info;
            viewer.max_acl = role;
        } else {
            self.participant_list.present_viewers.push(PresentViewer {
                info,
                max_acl: role,
            });
        }
    }

    fn mark_viewer_absent(&mut self, participant_id: &ParticipantId) {
        for viewer in &mut self.participant_list.viewers {
            if viewer.info.id == *participant_id {
                viewer.is_present = false;
            }
        }
        if let Some(index) = self
            .participant_list
            .present_viewers
            .iter()
            .position(|viewer| viewer.info.id == *participant_id)
        {
            let present = self.participant_list.present_viewers.remove(index);
            if !self
                .participant_list
                .absent_viewers
                .iter()
                .any(|viewer| viewer.info.id == *participant_id)
            {
                self.participant_list
                    .absent_viewers
                    .push(AbsentViewer { info: present.info });
            }
        }
    }

    fn update_viewer_selection(&mut self, participant_id: &ParticipantId, selection: Selection) {
        for viewer in &mut self.participant_list.viewers {
            if viewer.info.id == *participant_id {
                viewer.info.selection = selection.clone();
            }
        }
        for viewer in &mut self.participant_list.present_viewers {
            if viewer.info.id == *participant_id {
                viewer.info.selection = selection.clone();
            }
        }
        for viewer in &mut self.participant_list.absent_viewers {
            if viewer.info.id == *participant_id {
                viewer.info.selection = selection.clone();
            }
        }
    }

    fn update_participant_role(
        &mut self,
        participant_id: &ParticipantId,
        role: Role,
        reason: sharer::RoleUpdateReason,
    ) {
        if let Some(viewer) = self.viewers.get_mut(participant_id) {
            viewer.role = role;
        }
        for viewer in &mut self.participant_list.viewers {
            if viewer.info.id == *participant_id {
                viewer.role = role;
            }
        }
        for viewer in &mut self.participant_list.present_viewers {
            if viewer.info.id == *participant_id {
                viewer.max_acl = role;
            }
        }
        self.send_to_sharer(sharer::DownstreamMessage::ParticipantRoleChanged {
            participant_id: participant_id.clone(),
            role,
        });
        self.broadcast_viewers(viewer::DownstreamMessage::ParticipantRoleChanged {
            participant_id: participant_id.clone(),
            reason: broadcast::viewer_role_reason(reason),
            role,
        });
        self.broadcast_participant_list();
    }

    fn update_user_role(&mut self, user_uid: &str, role: Role) {
        let ids: Vec<_> = self
            .viewers
            .iter()
            .filter_map(|(id, viewer)| (viewer.firebase_uid == user_uid).then_some(id.clone()))
            .collect();
        for id in ids {
            self.update_participant_role(&id, role, sharer::RoleUpdateReason::UpdatedBySharer);
        }
        for guest in &mut self.participant_list.guests {
            if guest.profile_data.firebase_uid == user_uid {
                guest.direct_acl = role;
            }
        }
        self.broadcast_participant_list();
    }

    fn reauthenticate_viewer(&mut self, participant_id: &ParticipantId, user_id: UserID) {
        let uid = uid_from_user_id(&user_id);
        if let Some(viewer) = self.viewers.get_mut(participant_id) {
            viewer.firebase_uid = uid.clone();
        }
        for viewer in &mut self.participant_list.viewers {
            if viewer.info.id == *participant_id {
                viewer.info.profile_data.firebase_uid = uid.clone();
            }
        }
        for viewer in &mut self.participant_list.present_viewers {
            if viewer.info.id == *participant_id {
                viewer.info.profile_data.firebase_uid = uid.clone();
            }
        }
        self.broadcast_participant_list();
    }

    fn update_link_access_level(&mut self, role: Option<Role>) {
        self.link_role = role;
        // LinkAccessLevelUpdated is the deprecated broadcast; clients that
        // declared supports_full_role_for_real handle link policy through the
        // *UpdateResponse path (only the requester) and don't need this echo.
        self.broadcast_viewers_filtered(
            viewer::DownstreamMessage::LinkAccessLevelUpdated { role },
            |viewer| !viewer.feature_support.supports_full_role_for_real,
        );
        self.broadcast_participant_list();
    }

    fn update_team_access_level(
        &mut self,
        team_uid: String,
        role: Option<Role>,
    ) -> TeamAccessLevelUpdateResponse {
        if let Some(role) = role {
            self.team_roles.insert(team_uid.clone(), role);
        } else {
            self.team_roles.remove(&team_uid);
        }
        let team_acl = role.map(|acl| TeamAclData {
            acl,
            uid: team_uid.clone(),
            name: team_uid.clone(),
        });
        // Same backward-compat gating as update_link_access_level.
        self.broadcast_viewers_filtered(
            viewer::DownstreamMessage::TeamAccessLevelUpdated {
                team_uid: team_uid.clone(),
                team_acl: team_acl.clone(),
            },
            |viewer| !viewer.feature_support.supports_full_role_for_real,
        );
        self.broadcast_participant_list();
        TeamAccessLevelUpdateResponse::Success { team_uid, team_acl }
    }

    fn add_guests(&mut self, emails: Vec<String>, role: Role) {
        for email in emails {
            if !self
                .participant_list
                .pending_guests
                .iter()
                .any(|guest| guest.email == email)
            {
                self.participant_list.pending_guests.push(PendingGuest {
                    email,
                    direct_acl: role,
                });
            }
        }
        self.broadcast_participant_list();
    }

    fn remove_guest(&mut self, user_uid: &str) {
        self.participant_list
            .guests
            .retain(|guest| guest.profile_data.firebase_uid != user_uid);

        let affected: Vec<ParticipantId> = self
            .viewers
            .iter()
            .filter(|(_, viewer)| viewer.firebase_uid == user_uid)
            .map(|(id, _)| id.clone())
            .collect();
        for id in &affected {
            let _ = self.try_send_to_viewer(
                id,
                viewer::DownstreamMessage::ViewerRemoved {
                    reason: ViewerRemovedReason::LostAccess,
                },
            );
            self.mark_viewer_disconnected_silent(id);
        }

        self.broadcast_participant_list();
    }

    fn remove_pending_guest(&mut self, email: &str) {
        self.participant_list
            .pending_guests
            .retain(|guest| guest.email != email);
        self.broadcast_participant_list();
    }

    fn update_pending_guest_role(&mut self, email: &str, role: Role) {
        for guest in &mut self.participant_list.pending_guests {
            if guest.email == email {
                guest.direct_acl = role;
            }
        }
    }

}

pub fn uid_from_user_id(user_id: &UserID) -> String {
    if user_id.anonymous_id.is_empty() {
        "anonymous".to_string()
    } else {
        user_id.anonymous_id.clone()
    }
}

fn profile_data(firebase_uid: &str, input_replica_id: InputReplicaId) -> ProfileData {
    let short = firebase_uid.chars().take(8).collect::<String>();
    ProfileData {
        firebase_uid: firebase_uid.to_string(),
        display_name: if short.is_empty() {
            "Anonymous".to_string()
        } else {
            format!("Anonymous {short}")
        },
        photo_url: None,
        email: None,
        input_replica_id,
    }
}
