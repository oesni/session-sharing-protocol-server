#![allow(dead_code)]

use std::{net::SocketAddr, time::Duration};

use axum::Router;
use futures_util::{SinkExt, StreamExt};
use session_sharing_protocol::{
    common::{
        ActivePrompt, BlockId, InputReplicaId, Scrollback, ScrollbackBlock, Selection, SessionId,
        UserID, WindowSize,
    },
    sharer::{self, Lifetime, ReconnectToken, SessionSourceType},
    viewer,
};
use tokio::{net::TcpListener, task::JoinHandle};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async, tungstenite::Message};

use session_sharing_protocol_server::{Config, Registry, app};

pub type TestWs = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

pub async fn spawn_server() -> (SocketAddr, Registry, JoinHandle<()>) {
    spawn_server_with_config(Config::default()).await
}

pub async fn spawn_server_with_config(config: Config) -> (SocketAddr, Registry, JoinHandle<()>) {
    let registry = Registry::new(config);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let router: Router = app(registry.clone());
    let handle = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    (addr, registry, handle)
}

pub async fn connect(addr: SocketAddr, path: &str) -> TestWs {
    let (ws, _) = connect_async(format!("ws://{addr}{path}")).await.unwrap();
    ws
}

pub async fn send_sharer(ws: &mut TestWs, message: sharer::UpstreamMessage) {
    ws.send(Message::Text(message.to_json().unwrap().into()))
        .await
        .unwrap();
}

pub async fn send_viewer(ws: &mut TestWs, message: viewer::UpstreamMessage) {
    ws.send(Message::Text(message.to_json().unwrap().into()))
        .await
        .unwrap();
}

pub async fn read_text(ws: &mut TestWs) -> Option<String> {
    while let Some(message) = ws.next().await {
        match message.unwrap() {
            Message::Text(text) => return Some(text.to_string()),
            Message::Binary(bytes) => return Some(String::from_utf8(bytes.to_vec()).unwrap()),
            Message::Close(_) => return None,
            Message::Ping(_) | Message::Pong(_) | Message::Frame(_) => {}
        }
    }
    None
}

pub async fn read_sharer(ws: &mut TestWs) -> sharer::DownstreamMessage {
    let text = tokio::time::timeout(Duration::from_secs(2), read_text(ws))
        .await
        .unwrap()
        .unwrap();
    sharer::DownstreamMessage::from_json(&text).unwrap()
}

pub async fn read_viewer(ws: &mut TestWs) -> viewer::DownstreamMessage {
    let text = tokio::time::timeout(Duration::from_secs(2), read_text(ws))
        .await
        .unwrap()
        .unwrap();
    viewer::DownstreamMessage::from_json(&text).unwrap()
}

pub async fn read_until_sharer(
    ws: &mut TestWs,
    mut predicate: impl FnMut(&sharer::DownstreamMessage) -> bool,
) -> sharer::DownstreamMessage {
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let message = read_sharer(ws).await;
            if predicate(&message) {
                return message;
            }
        }
    })
    .await
    .unwrap()
}

pub async fn read_until_viewer(
    ws: &mut TestWs,
    mut predicate: impl FnMut(&viewer::DownstreamMessage) -> bool,
) -> viewer::DownstreamMessage {
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let message = read_viewer(ws).await;
            if predicate(&message) {
                return message;
            }
        }
    })
    .await
    .unwrap()
}

pub async fn create_session(addr: SocketAddr) -> (TestWs, SessionId, ReconnectToken) {
    let mut sharer_ws = connect(addr, "/sessions/create").await;
    send_sharer(&mut sharer_ws, sharer_init("sharer-anon")).await;
    let initialized = read_sharer(&mut sharer_ws).await;
    match initialized {
        sharer::DownstreamMessage::SessionInitialized {
            session_id,
            reconnect_token,
            sharer_firebase_uid,
            ..
        } => {
            assert_eq!(sharer_firebase_uid, "sharer-anon");
            (sharer_ws, session_id, reconnect_token)
        }
        _ => panic!("expected SessionInitialized"),
    }
}

pub async fn join_viewer(
    addr: SocketAddr,
    session_id: SessionId,
    uid: &str,
) -> (TestWs, session_sharing_protocol::common::ParticipantId) {
    let mut viewer_ws = connect(addr, &format!("/sessions/join/{session_id}")).await;
    send_viewer(&mut viewer_ws, viewer_init(uid, None, None)).await;
    let joined = read_viewer(&mut viewer_ws).await;
    match joined {
        viewer::DownstreamMessage::JoinedSuccessfully {
            viewer_id,
            viewer_firebase_uid,
            ..
        } => {
            assert_eq!(viewer_firebase_uid, uid);
            (viewer_ws, viewer_id)
        }
        _ => panic!("expected JoinedSuccessfully"),
    }
}

pub fn sharer_init(uid: &str) -> sharer::UpstreamMessage {
    sharer_init_with_lifetime(uid, Lifetime::Ephemeral)
}

pub fn sharer_init_with_lifetime(uid: &str, lifetime: Lifetime) -> sharer::UpstreamMessage {
    sharer::UpstreamMessage::Initialize(sharer::InitPayload {
        scrollback: Scrollback {
            blocks: vec![ScrollbackBlock {
                raw: b"initial scrollback".to_vec(),
            }],
            is_alt_screen_active: false,
        },
        active_prompt: ActivePrompt::PS1,
        window_size: WindowSize {
            num_rows: 24,
            num_cols: 80,
        },
        user_id: user_id(uid),
        selection: Selection::None,
        init_block_id: BlockId::from("init-block".to_string()),
        input_replica_id: InputReplicaId::from("sharer-replica".to_string()),
        telemetry_context: None,
        lifetime,
        universal_developer_input_context: None,
        source_type: SessionSourceType::User,
        feature_support: Default::default(),
    })
}

pub fn viewer_init(
    uid: &str,
    viewer_id: Option<session_sharing_protocol::common::ParticipantId>,
    last_received_event_no: Option<usize>,
) -> viewer::UpstreamMessage {
    viewer::UpstreamMessage::Initialize(viewer::InitPayload {
        viewer_id,
        user_id: user_id(uid),
        last_received_event_no,
        latest_block_id: None,
        telemetry_context: None,
        feature_support: Default::default(),
    })
}

pub fn reconnect_message(reconnect_token: ReconnectToken) -> sharer::UpstreamMessage {
    sharer::UpstreamMessage::Reconnect(sharer::ReconnectPayload {
        session_secret: Default::default(),
        reconnect_token,
        user_id: user_id("sharer-anon"),
        latest_block_id: BlockId::from("latest-block".to_string()),
        selection: Selection::None,
        feature_support: Default::default(),
    })
}

pub fn user_id(uid: &str) -> UserID {
    UserID {
        anonymous_id: uid.to_string(),
        access_token: None,
    }
}
