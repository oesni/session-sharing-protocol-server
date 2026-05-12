use session_sharing_protocol::{
    common::{ParticipantId, SessionId, SessionSecret},
    sharer::ReconnectToken,
};

pub fn session_id() -> SessionId {
    SessionId::new()
}

pub fn session_secret() -> SessionSecret {
    SessionSecret::new()
}

pub fn reconnect_token() -> ReconnectToken {
    ReconnectToken::new()
}

pub fn participant_id() -> ParticipantId {
    ParticipantId::new()
}
