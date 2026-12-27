use std::{net::SocketAddr, sync::Arc};

use axum::{
    extract::{ConnectInfo, Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use serde::Serialize;
use tracing::info;

use crate::{
    codes::{generate_unique_code, is_valid_code_format, normalize_code},
    state::{AppState, Room, INITIAL_ROOM_TTL, MAX_PARTICIPANTS_PER_ROOM, MAX_ROOMS_GLOBAL},
};

#[derive(Serialize)]
pub struct CreateRoomResponse {
    pub code: String,
    pub expires_in_secs: u64,
}

#[derive(Serialize)]
pub struct RoomInfoResponse {
    pub code: String,
    pub participant_count: usize,
    pub max_participants: usize,
}

#[derive(Serialize)]
pub struct ErrorResponse {
    pub error: &'static str,
    pub message: String,
}

pub fn json_error(status: StatusCode, error: &'static str, message: impl Into<String>) -> Response {
    (
        status,
        Json(ErrorResponse {
            error,
            message: message.into(),
        }),
    )
        .into_response()
}

pub async fn create_room(
    State(state): State<Arc<AppState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
) -> Response {
    if !state.check_ip_rate_limit(addr.ip()) {
        return json_error(
            StatusCode::TOO_MANY_REQUESTS,
            "RATE_LIMITED",
            "Too many requests. Please try again shortly.",
        );
    }

    if state.rooms.len() >= MAX_ROOMS_GLOBAL {
        return json_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "SERVER_FULL",
            "Maximum number of active rooms reached.",
        );
    }

    let Some(code) = generate_unique_code(&state) else {
        return json_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "CODE_GENERATION_FAILED",
            "Unable to allocate a unique room code.",
        );
    };

    let room = Room::new(code.clone());
    // Use entry() to guarantee no race if two requests generated the same code simultaneously.
    use dashmap::mapref::entry::Entry;
    match state.rooms.entry(code.clone()) {
        Entry::Occupied(_) => {
            return json_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "CODE_COLLISION",
                "Please retry room creation.",
            );
        }
        Entry::Vacant(slot) => {
            slot.insert(Arc::clone(&room));
        }
    }

    state.schedule_room_cleanup(&room, INITIAL_ROOM_TTL);
    info!(room = %code, "Room created");

    (
        StatusCode::CREATED,
        Json(CreateRoomResponse {
            code,
            expires_in_secs: INITIAL_ROOM_TTL.as_secs(),
        }),
    )
        .into_response()
}

pub async fn get_room(
    State(state): State<Arc<AppState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    Path(raw_code): Path<String>,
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

    // Lock-drop pattern: get_room clones Arc<Room> and drops DashMap shard guard immediately.
    let Some(room) = state.get_room(&code) else {
        return json_error(StatusCode::NOT_FOUND, "ROOM_NOT_FOUND", "Room not found.");
    };

    let participant_count = {
        let inner = room.inner.lock().expect("room mutex poisoned");
        inner.participants.len()
    };

    (
        StatusCode::OK,
        Json(RoomInfoResponse {
            code,
            participant_count,
            max_participants: MAX_PARTICIPANTS_PER_ROOM,
        }),
    )
        .into_response()
}