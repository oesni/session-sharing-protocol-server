use axum::{
    Router,
    extract::{
        Path, Query, State,
        ws::{WebSocket, WebSocketUpgrade},
    },
    http::StatusCode,
    response::{Html, IntoResponse},
    routing::get,
};
use serde::Deserialize;
use session_sharing_protocol::common::SessionId;

use crate::{Registry, sharer_loop, viewer_loop};

pub fn app(registry: Registry) -> Router {
    Router::new()
        .route("/", get(landing))
        .route("/health", get(health))
        .route("/session/{session_id}", get(session_viewer))
        .route("/sessions/create", get(create_session).post(create_session))
        .route("/sessions/join/{session_id}", get(join_session))
        .route("/sessions/{session_id}/resume", get(resume_session))
        .with_state(registry)
}

async fn health() -> StatusCode {
    StatusCode::NO_CONTENT
}

const LANDING_HTML: &str = include_str!("assets/landing.html");

async fn landing() -> impl IntoResponse {
    Html(LANDING_HTML.replace("__GIT_HASH__", env!("GIT_HASH")))
}

async fn session_viewer(Path(session_id): Path<SessionId>) -> impl IntoResponse {
    Html(viewer_html(&session_id.to_string()))
}

async fn create_session(
    State(registry): State<Registry>,
    ws: WebSocketUpgrade,
) -> impl IntoResponse {
    ws.max_frame_size(registry.config().max_frame_bytes)
        .on_upgrade(move |socket| async move {
            sharer_loop::handle_create(socket, registry).await;
        })
}

const VIEWER_HTML_TEMPLATE: &str = include_str!("assets/viewer.html");

fn viewer_html(session_id: &str) -> String {
    let session_id_json = serde_json::to_string(session_id)
        .expect("serializing a SessionId display string should not fail");
    VIEWER_HTML_TEMPLATE
        .replace("__SESSION_ID_JSON__", &session_id_json)
        .replace("__SESSION_ID__", session_id)
}

#[derive(Debug, Default, Deserialize)]
struct JoinQuery {
    #[allow(dead_code)]
    pwd: Option<String>,
    #[allow(dead_code)]
    version: Option<String>,
}

async fn join_session(
    State(registry): State<Registry>,
    Path(session_id): Path<SessionId>,
    Query(_query): Query<JoinQuery>,
    ws: WebSocketUpgrade,
) -> impl IntoResponse {
    ws.max_frame_size(registry.config().max_frame_bytes)
        .on_upgrade(move |socket: WebSocket| async move {
            viewer_loop::handle_join(socket, registry, session_id).await;
        })
}

async fn resume_session(
    State(registry): State<Registry>,
    Path(session_id): Path<SessionId>,
    ws: WebSocketUpgrade,
) -> impl IntoResponse {
    ws.max_frame_size(registry.config().max_frame_bytes)
        .on_upgrade(move |socket: WebSocket| async move {
            sharer_loop::handle_resume(socket, registry, session_id).await;
        })
}

#[cfg(test)]
mod tests {
    use super::viewer_html;

    #[test]
    fn browser_viewer_html_includes_remote_control_contract() {
        let html = viewer_html("00000000-0000-0000-0000-000000000000");

        for expected in [
            "@xterm/xterm@5.5.0",
            "@xterm/addon-fit@0.10.0",
            r#"name="viewport""#,
            "100dvh",
            "viewport-fit=cover",
            "env(safe-area-inset-bottom)",
            "@media (max-width: 700px)",
            "visualViewport",
            "ReportTerminalSize",
            "supports_full_role_for_real: true",
            "UpdateUserRole",
            "RequestRole: 'Full'",
            "input_replica_id",
            "InputUpdated",
            "InputUpdateRejected",
            "UpdateInput",
            "ExecuteCommand",
            "CommandExecutionRequestFailed",
            "CommandExecutionFinished",
            "WriteToPty",
            "term.onData",
            "inputmode=\"text\"",
            "last_received_event_no: lastEventNo",
            "latest_block_id: currentBufferId",
            "rejoin the session instead of starting from scratch",
            "ViewerRemoved",
            "RoleRequestResponse",
            "AgentPromptRequestFailed",
            "ControlActionRequestFailed",
            "unhandled viewer downstream message",
            "AgentConversationReplayStarted",
            "AgentConversationReplayEnded",
            "AgentResponseEvent",
            "COMMAND_PENDING_TIMEOUT_MS",
            "command request timed out",
            "command-running",
            "serializedBlockIsRunning",
            "activeCommandFromScrollback",
            "completed_ts",
            "LZ4_MAX_OUTPUT_BYTES",
            "NARROW_VIEWPORT_QUERY",
            "integrity=\"sha384-",
        ] {
            assert!(
                html.contains(expected),
                "browser viewer HTML is missing {expected}"
            );
        }
    }
}
