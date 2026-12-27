use std::{
    collections::HashMap,
    net::IpAddr,
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use dashmap::DashMap;
use serde::Serialize;
use tokio::{
    sync::{broadcast, oneshot},
    task::JoinHandle,
};
use tracing::{debug, info};
use uuid::Uuid;

// Policy & resource limits
pub const INITIAL_ROOM_TTL: Duration = Duration::from_secs(300); // 5 minutes
pub const EMPTY_ROOM_GRACE: Duration = Duration::from_secs(30); // 30 seconds
pub const MAX_ROOMS_GLOBAL: usize = 10_000;
pub const MAX_PARTICIPANTS_PER_ROOM: usize = 50;
pub const MAX_NAME_LEN: usize = 32;
pub const MAX_MESSAGE_LEN: usize = 2_000;
pub const MAX_WS_FRAME_BYTES: usize = 8 * 1024;
pub const BROADCAST_CAPACITY: usize = 256;

// Rate limits
pub const IP_REST_WINDOW: Duration = Duration::from_secs(60);
pub const IP_REST_MAX_REQUESTS: u32 = 30;
pub const WS_MSG_WINDOW: Duration = Duration::from_secs(5);
pub const WS_MSG_MAX_COUNT: u32 = 10;

// WebSocket heartbeat
pub const WS_PING_INTERVAL: Duration = Duration::from_secs(20);
pub const WS_IDLE_TIMEOUT: Duration = Duration::from_secs(45);

#[derive(Debug, Clone, Serialize)]
pub struct ParticipantInfo {
    pub id: Uuid,
    pub name: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "type")]
pub enum ServerEvent {
    PresenceSync {
        self_id: Uuid,
        room_code: String,
        participants: Vec<ParticipantInfo>,
    },
    UserJoined {
        participant: ParticipantInfo,
    },
    UserLeft {
        participant_id: Uuid,
        reason: &'static str,
    },
    ChatMessage {
        id: Uuid,
        sender_id: Uuid,
        sender_name: String,
        body: String,
        timestamp_ms: u128,
    },
    Error {
        code: &'static str,
        message: String,
    },
}

pub struct ParticipantEntry {
    pub name: String,
    pub conn_id: Uuid,
    pub shutdown_tx: Option<oneshot::Sender<()>>,
}

pub struct RoomInner {
    pub participants: HashMap<Uuid, ParticipantEntry>,
    pub cleanup_task: Option<JoinHandle<()>>,
    pub cleanup_token: u64,
}

pub struct Room {
    pub code: String,
    pub tx: broadcast::Sender<ServerEvent>,
    pub inner: Mutex<RoomInner>,
}

impl Room {
    pub fn new(code: String) -> Arc<Self> {
        let (tx, _) = broadcast::channel(BROADCAST_CAPACITY);
        Arc::new(Self {
            code,
            tx,
            inner: Mutex::new(RoomInner {
                participants: HashMap::new(),
                cleanup_task: None,
                cleanup_token: 0,
            }),
        })
    }
}

struct IpRateBucket {
    window_start: Instant,
    count: u32,
}

pub struct AppState {
    pub rooms: DashMap<String, Arc<Room>>,
    ip_buckets: DashMap<IpAddr, IpRateBucket>,
}

impl AppState {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            rooms: DashMap::new(),
            ip_buckets: DashMap::new(),
        })
    }

    /// DashMap lock-drop helper: clones Arc<Room> and drops the shard guard immediately.
    pub fn get_room(&self, code: &str) -> Option<Arc<Room>> {
        self.rooms.get(code).map(|entry| Arc::clone(entry.value()))
    }

    /// Fixed-window IP rate limit check for REST & WS handshake endpoints.
    pub fn check_ip_rate_limit(&self, ip: IpAddr) -> bool {
        let now = Instant::now();
        let mut entry = self.ip_buckets.entry(ip).or_insert(IpRateBucket {
            window_start: now,
            count: 0,
        });

        if now.duration_since(entry.window_start) >= IP_REST_WINDOW {
            entry.window_start = now;
            entry.count = 1;
            true
        } else if entry.count < IP_REST_MAX_REQUESTS {
            entry.count += 1;
            true
        } else {
            false
        }
    }

    /// Arm (or re-arm) a room deletion timer.
    /// Must NOT be called while holding `room.inner` lock.
    pub fn schedule_room_cleanup(self: &Arc<Self>, room: &Arc<Room>, delay: Duration) {
        let token = {
            let mut inner = room.inner.lock().expect("room mutex poisoned");
            if let Some(prev) = inner.cleanup_task.take() {
                prev.abort();
            }
            inner.cleanup_token = inner.cleanup_token.wrapping_add(1);
            inner.cleanup_token
        };

        let state = Arc::clone(self);
        let code = room.code.clone();
        let handle = tokio::spawn(async move {
            tokio::time::sleep(delay).await;
            state.try_expire_room(&code, token);
        });

        let mut inner = room.inner.lock().expect("room mutex poisoned");
        if inner.cleanup_token == token && inner.participants.is_empty() {
            inner.cleanup_task = Some(handle);
        } else {
            // Someone joined or another timer superseded us while spawning.
            handle.abort();
        }
    }

    /// Deletes the room only if it is still empty and matches the active cleanup token.
    /// Lock order: DashMap shard lock -> room.inner lock.
    pub fn try_expire_room(&self, code: &str, expected_token: u64) {
        let removed = self.rooms.remove_if(code, |_, room| {
            let inner = room.inner.lock().expect("room mutex poisoned");
            inner.participants.is_empty() && inner.cleanup_token == expected_token
        });

        if removed.is_some() {
            info!(room = %code, "Room expired and deleted");
        }
    }

    /// Immediately deletes the room if empty (used on explicit Leave by the last participant).
    /// Lock order: DashMap shard lock -> room.inner lock.
    pub fn delete_room_if_empty(&self, code: &str) {
        let removed = self.rooms.remove_if(code, |_, room| {
            let mut inner = room.inner.lock().expect("room mutex poisoned");
            if inner.participants.is_empty() {
                if let Some(handle) = inner.cleanup_task.take() {
                    handle.abort();
                }
                true
            } else {
                false
            }
        });

        if removed.is_some() {
            info!(room = %code, "Room deleted immediately after last participant left");
        }
    }
}

/// Ensures participant removal, presence broadcast, and room cleanup even on abrupt drops.
pub struct ParticipantGuard {
    pub state: Arc<AppState>,
    pub room: Arc<Room>,
    pub participant_id: Uuid,
    pub conn_id: Uuid,
    pub intentional_leave: bool,
}

impl Drop for ParticipantGuard {
    fn drop(&mut self) {
        enum Action {
            Superseded,
            DeleteNow,
            ScheduleGrace,
            None,
        }

        let action = {
            let mut inner = self.room.inner.lock().expect("room mutex poisoned");

            match inner.participants.get(&self.participant_id) {
                Some(entry) if entry.conn_id == self.conn_id => {
                    inner.participants.remove(&self.participant_id);
                    let reason = if self.intentional_leave {
                        "left"
                    } else {
                        "disconnected"
                    };
                    let _ = self.room.tx.send(ServerEvent::UserLeft {
                        participant_id: self.participant_id,
                        reason,
                    });

                    if inner.participants.is_empty() {
                        if self.intentional_leave {
                            Action::DeleteNow
                        } else {
                            Action::ScheduleGrace
                        }
                    } else {
                        Action::None
                    }
                }
                _ => Action::Superseded,
            }
        }; // `room.inner` lock is dropped BEFORE touching `state.rooms`!

        match action {
            Action::Superseded => {
                debug!(
                    room = %self.room.code,
                    participant_id = %self.participant_id,
                    "Old connection drop ignored (superseded by reconnect)"
                );
            }
            Action::DeleteNow => {
                self.state.delete_room_if_empty(&self.room.code);
            }
            Action::ScheduleGrace => {
                self.state
                    .schedule_room_cleanup(&self.room, EMPTY_ROOM_GRACE);
            }
            Action::None => {}
        }
    }
}

pub fn now_millis() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
}