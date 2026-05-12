use session_sharing_protocol::{sharer, viewer};

pub fn init_error() -> sharer::DownstreamMessage {
    sharer::DownstreamMessage::FailedToInitializeSession {
        reason: sharer::FailedToInitializeSessionReason::internal_server_error_without_details(),
    }
}

pub fn join_error(reason: viewer::FailedToJoinReason) -> viewer::DownstreamMessage {
    viewer::DownstreamMessage::FailedToJoin { reason }
}

pub fn reconnect_error(reason: sharer::ReconnectionFailedReason) -> sharer::DownstreamMessage {
    sharer::DownstreamMessage::FailedToReconnect { reason }
}
