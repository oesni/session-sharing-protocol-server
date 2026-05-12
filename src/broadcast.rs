use session_sharing_protocol::{sharer, viewer};

pub fn viewer_end_reason(reason: sharer::SessionEndedReason) -> viewer::SessionEndedReason {
    match reason {
        sharer::SessionEndedReason::EndedBySharer => viewer::SessionEndedReason::EndedBySharer,
        sharer::SessionEndedReason::InactivityLimitReached => {
            viewer::SessionEndedReason::InactivityLimitReached
        }
        sharer::SessionEndedReason::ExceededSizeLimit => {
            viewer::SessionEndedReason::ExceededSizeLimit
        }
    }
}

pub fn viewer_role_reason(reason: sharer::RoleUpdateReason) -> viewer::RoleUpdatedReason {
    reason.into()
}
