use std::{
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant},
};

use axum::{
    extract::{
        ws::{Message, WebSocket},
        ConnectInfo, Path, Query, State, WebSocketUpgrade,
    },
    http::StatusCode,
    response::Response,
};
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use tokio::sync::{broadcast, oneshot};
use tracing::{debug, warn};
use uuid::Uuid;

use crate::{
    codes::{is_valid_code_format, normalize_code},
    routes::json_error,
    state::{
        now_millis, AppState, ParticipantEntry, ParticipantGuard, ParticipantInfo, Room,
        ServerEvent, MAX_MESSAGE_LEN, MAX_NAME_LEN, MAX_PARTICIPANTS_PER_ROOM, MAX_WS_FRAME_BYTES,
        WS_IDLE_TIMEOUT, WS_MSG_MAX_COUNT, WS_MSG_WINDOW, WS_PING_INTERVAL,
    },
};

#[derive(Deserialize)]
pub struct WsJoinQuery {
    pub name: String,
    pub participant_id: Option<Uuid>,
}

#[derive(Deserialize)]
#[serde(tag = "type")]
enum ClientEvent {
    SendMessage { body: String },
    Leave,
}

struct WsRateLimiter {
    window_start: Instant,
    count: u32,
}

impl WsRateLimiter {
    fn new() -> Self {
        Self {
            window_start: Instant::now(),
            count: 0,
        }
    }

    fn allow(&mut self) -> bool {
        let now = Instant::now();
        if now.duration_since(self.window_start) >= WS_MSG_WINDOW {
            self.window_start = now;
            self.count = 1;
            true
        } else if self.count < WS_MSG_MAX_COUNT {
            self.count += 1;
            true
        } else {
            false
        }
    }
}

fn validate_display_name(raw: &str) -> Result<String, &'static str> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("Display name cannot be empty.");
    }
    if trimmed.chars().count() > MAX_NAME_LEN {
        return Err("Display name is too long.");
    }
    if trimmed.chars().any(|c| c.is_control()) {
        return Err("Display name contains invalid characters.");
    }
    Ok(trimmed.to_string())
}

pub async fn ws_handler(
    ws: WebSocketUpgrade,
    State(state): State<Arc<AppState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    Path(raw_code): Path<String>,
    Query(query): Query<WsJoinQuery>,
) -> Response {
    if !state.check_ip_rate_limit(addr.ip()) {
        return json_error(
            StatusCode::TOO_MANY_REQUESTS,
            "RATE_LIMITED",
            "Too many requests. Please try again shortly.",
        );
    }

    let code = normalize_code(&raw_code);
    if !is_valid_code_format(&code) {
        return json_error(StatusCode::NOT_FOUND, "ROOM_NOT_FOUND", "Room not found.");
    }

    let name = match validate_display_name(&query.name) {
        Ok(n) => n,
        Err(msg) => return json_error(StatusCode::BAD_REQUEST, "INVALID_NAME", msg),
    };

    // Lock-drop pattern: get Arc<Room> and drop DashMap shard lock immediately.
    let Some(room) = state.get_room(&code) else {
        return json_error(StatusCode::NOT_FOUND, "ROOM_NOT_FOUND", "Room not found.");
    };

    // Pre-flight validation inside Room lock before upgrading the HTTP connection.
    {
        let inner = room.inner.lock().expect("room mutex poisoned");
        let requested_pid = query.participant_id;

        let is_reclaiming_existing = requested_pid
            .map(|pid| inner.participants.contains_key(&pid))
            .unwrap_or(false);

        if !is_reclaiming_existing && inner.participants.len() >= MAX_PARTICIPANTS_PER_ROOM {
            return json_error(StatusCode::FORBIDDEN, "ROOM_FULL", "This room is full.");
        }

        let name_taken_by_other = inner.participants.iter().any(|(pid, entry)| {
            Some(*pid) != requested_pid && entry.name.eq_ignore_ascii_case(&name)
        });

        if name_taken_by_other {
            return json_error(
                StatusCode::CONFLICT,
                "NAME_TAKEN",
                "That display name is already taken in this room.",
            );
        }
    }

    let participant_id = query.participant_id.unwrap_or_else(Uuid::new_v4);

    ws.max_message_size(MAX_WS_FRAME_BYTES)
        .on_upgrade(move |socket| handle_socket(socket, state, room, participant_id, name))
}

async fn handle_socket(
    socket: WebSocket,
    state: Arc<AppState>,
    room: Arc<Room>,
    participant_id: Uuid,
    name: String,
) {
    let conn_id = Uuid::new_v4();
    let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();

    enum JoinOutcome {
        Joined {
            rx: broadcast::Receiver<ServerEvent>,
            presence_sync: ServerEvent,
            broadcast_join: bool,
        },
        Rejected(&'static str),
    }

    let outcome = {
        let mut inner = room.inner.lock().expect("room mutex poisoned");

        // Re-check constraints inside upgrade (state could have changed between HTTP check and upgrade).
        let name_taken_by_other = inner
            .participants
            .iter()
            .any(|(pid, p)| *pid != participant_id && p.name.eq_ignore_ascii_case(&name));
        let existing = inner.participants.get_mut(&participant_id);
        if let Some(entry) = existing {
            if name_taken_by_other {
                JoinOutcome::Rejected("That display name is already taken in this room.")
            } else {
                // Reconnect superseding fix:
                // Replace conn_id & shutdown channel, then signal the old socket task to exit.
                // Old ParticipantGuard::drop will see `entry.conn_id != old_conn_id` and no-op.
                let old_name_changed = entry.name != name;
                entry.name = name.clone();
                entry.conn_id = conn_id;
                if let Some(old_tx) = entry.shutdown_tx.replace(shutdown_tx) {
                    let _ = old_tx.send(());
                }

                let rx = room.tx.subscribe();
                let participants = snapshot_participants(&inner.participants);
                let presence_sync = ServerEvent::PresenceSync {
                    self_id: participant_id,
                    room_code: room.code.clone(),
                    participants,
                };

                if old_name_changed {
                    let _ = room.tx.send(ServerEvent::UserLeft {
                        participant_id,
                        reason: "left",
                    });
                }

                JoinOutcome::Joined {
                    rx,
                    presence_sync,
                    broadcast_join: old_name_changed,
                }
            }
        } else {
            if inner.participants.len() >= MAX_PARTICIPANTS_PER_ROOM {
                JoinOutcome::Rejected("This room is full.")
            } else if inner
                .participants
                .values()
                .any(|p| p.name.eq_ignore_ascii_case(&name))
            {
                JoinOutcome::Rejected("That display name is already taken in this room.")
            } else {
                // Cancel initial TTL or empty-room grace timer if one is armed.
                if let Some(handle) = inner.cleanup_task.take() {
                    handle.abort();
                }
                inner.cleanup_token = inner.cleanup_token.wrapping_add(1);

                inner.participants.insert(
                    participant_id,
                    ParticipantEntry {
                        name: name.clone(),
                        conn_id,
                        shutdown_tx: Some(shutdown_tx),
                    },
                );

                // Subscribe before sending UserJoined so no subsequent chat messages are missed.
                let rx = room.tx.subscribe();
                let participants = snapshot_participants(&inner.participants);
                let presence_sync = ServerEvent::PresenceSync {
                    self_id: participant_id,
                    room_code: room.code.clone(),
                    participants,
                };

                JoinOutcome::Joined {
                    rx,
                    presence_sync,
                    broadcast_join: true,
                }
            }
        }
    };

    let (mut ws_tx, mut ws_rx) = socket.split();

    let (mut rx, presence_sync, broadcast_join) = match outcome {
        JoinOutcome::Joined {
            rx,
            presence_sync,
            broadcast_join,
        } => (rx, presence_sync, broadcast_join),
        JoinOutcome::Rejected(msg) => {
            let err = ServerEvent::Error {
                code: "JOIN_REJECTED",
                message: msg.to_string(),
            };
            let _ = send_json(&mut ws_tx, &err).await;
            let _ = ws_tx.close().await;
            return;
        }
    };

    // Guard is armed only after successfully registering the participant.
    let mut guard = ParticipantGuard {
        state: Arc::clone(&state),
        room: Arc::clone(&room),
        participant_id,
        conn_id,
        intentional_leave: false,
    };

    if send_json(&mut ws_tx, &presence_sync).await.is_err() {
        return;
    }

    if broadcast_join {
        let _ = room.tx.send(ServerEvent::UserJoined {
            participant: ParticipantInfo {
                id: participant_id,
                name: name.clone(),
            },
        });
    }

    let mut rate_limiter = WsRateLimiter::new();
    let mut ping_ticker = tokio::time::interval(WS_PING_INTERVAL);
    ping_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // Consume immediate first tick.
    ping_ticker.tick().await;

    let mut last_activity = Instant::now();

    loop {
        tokio::select! {
            // 1. Superseded by a newer connection with the same participant_id.
            _ = &mut shutdown_rx => {
                debug!(room = %room.code, %participant_id, "Closing superseded WebSocket");
                let _ = ws_tx.close().await;
                break;
            }

            // 2. Heartbeat ping & idle timeout check.
            _ = ping_ticker.tick() => {
                if last_activity.elapsed() >= WS_IDLE_TIMEOUT {
                    debug!(room = %room.code, %participant_id, "WebSocket idle timeout");
                    let _ = ws_tx.close().await;
                    break;
                }
                if tokio::time::timeout(Duration::from_secs(5), ws_tx.send(Message::Ping(vec![]))).await.is_err() {
                    break;
                }
            }

            // 3. Outbound broadcast events from the room.
            recv_res = rx.recv() => {
                match recv_res {
                    Ok(event) => {
                        // Do not echo UserJoined/UserLeft for self (client already received PresenceSync,
                        // and a rename/reconnect must not remove the participant from its own list).
                        if matches!(&event, ServerEvent::UserJoined { participant } if participant.id == participant_id)
                            || matches!(&event, ServerEvent::UserLeft { participant_id: pid, .. } if *pid == participant_id)
                        {
                            continue;
                        }
                        if send_json(&mut ws_tx, &event).await.is_err() {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(skipped)) => {
                        warn!(room = %room.code, %participant_id, skipped, "Client lagged behind broadcast");
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }

            // 4. Inbound WebSocket frames from the client.
            frame_opt = ws_rx.next() => {
                match frame_opt {
                    Some(Ok(Message::Text(text))) => {
                        last_activity = Instant::now();
                        match serde_json::from_str::<ClientEvent>(&text) {
                            Ok(ClientEvent::SendMessage { body }) => {
                                if !rate_limiter.allow() {
                                    let _ = send_json(&mut ws_tx, &ServerEvent::Error {
                                        code: "RATE_LIMITED",
                                        message: "You are sending messages too quickly.".to_string(),
                                    }).await;
                                    continue;
                                }

                                let trimmed = body.trim();
                                if trimmed.is_empty() {
                                    continue;
                                }
                                if trimmed.chars().count() > MAX_MESSAGE_LEN {
                                    let _ = send_json(&mut ws_tx, &ServerEvent::Error {
                                        code: "MESSAGE_TOO_LONG",
                                        message: format!("Message exceeds {MAX_MESSAGE_LEN} characters."),
                                    }).await;
                                    continue;
                                }
                                if trimmed.chars().any(|c| c.is_control() && c != '\n' && c != '\t') {
                                    let _ = send_json(&mut ws_tx, &ServerEvent::Error {
                                        code: "INVALID_PAYLOAD",
                                        message: "Message contains unsupported control characters.".to_string(),
                                    }).await;
                                    continue;
                                }

                                let _ = room.tx.send(ServerEvent::ChatMessage {
                                    id: Uuid::new_v4(),
                                    sender_id: participant_id,
                                    sender_name: name.clone(),
                                    body: trimmed.to_string(),
                                    timestamp_ms: now_millis(),
                                });
                            }
                            Ok(ClientEvent::Leave) => {
                                guard.intentional_leave = true;
                                let _ = ws_tx.close().await;
                                break;
                            }
                            Err(_) => {
                                let _ = send_json(&mut ws_tx, &ServerEvent::Error {
                                    code: "INVALID_PAYLOAD",
                                    message: "Malformed client event.".to_string(),
                                }).await;
                            }
                        }
                    }
                    Some(Ok(Message::Pong(_))) => {
                        last_activity = Instant::now();
                    }
                    Some(Ok(Message::Ping(payload))) => {
                        last_activity = Instant::now();
                        if tokio::time::timeout(Duration::from_secs(5), ws_tx.send(Message::Pong(payload))).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(Message::Close(_))) | None | Some(Err(_)) => {
                        break;
                    }
                    Some(Ok(Message::Binary(_))) => {
                        let _ = send_json(&mut ws_tx, &ServerEvent::Error {
                            code: "INVALID_PAYLOAD",
                            message: "Binary frames are not supported.".to_string(),
                        }).await;
                    }
                }
            }
        }
    }
}

fn snapshot_participants(
    participants: &std::collections::HashMap<Uuid, ParticipantEntry>,
) -> Vec<ParticipantInfo> {
    let mut list: Vec<ParticipantInfo> = participants
        .iter()
        .map(|(id, entry)| ParticipantInfo {
            id: *id,
            name: entry.name.clone(),
        })
        .collect();
    list.sort_by_key(|a| a.name.to_lowercase());
    list
}

async fn send_json(
    ws_tx: &mut futures_util::stream::SplitSink<WebSocket, Message>,
    event: &ServerEvent,
) -> Result<(), ()> {
    let json = serde_json::to_string(event).map_err(|_| ())?;
    tokio::time::timeout(Duration::from_secs(5), ws_tx.send(Message::Text(json)))
        .await
        .map_err(|_| ())?
        .map_err(|_| ())
}