/**
 * Framework-agnostic WebSocket client hook for Roomkey.
 * Manages sessionStorage identity, status transitions, reconnects, and Leave semantics.
 */
export function createRoomSocket(onStateChange) {
  let ws = null;
  let reconnectTimer = null;
  let activeCode = null;
  let activeName = null;
  let participantId = null;
  let intentionalLeave = false;
  let hasJoinedOnce = false;
  let reconnectAttempt = 0;

  let state = {
    status: "idle", // "idle" | "connecting" | "connected" | "reconnecting" | "closed"
    statusMessage: "",
    error: "",
    roomCode: null,
    selfId: null,
    participants: [],
    feed: [], // { kind: "chat" | "system" | "error", ... }
  };

  function emit(patch) {
    state = { ...state, ...patch };
    onStateChange(state);
  }

  function storageKey(code) {
    return `roomkey:session:${code.toUpperCase()}`;
  }

  function loadSession(code) {
    try {
      const raw = sessionStorage.getItem(storageKey(code));
      return raw ? JSON.parse(raw) : null;
    } catch {
      return null;
    }
  }

  function saveSession(code, pid, name) {
    try {
      sessionStorage.setItem(
        storageKey(code),
        JSON.stringify({ participantId: pid, name }),
      );
    } catch {
      // Ignore storage quota / privacy mode errors
    }
  }

  function clearSession(code) {
    if (!code) return;
    try {
      sessionStorage.removeItem(storageKey(code));
    } catch {
      // Ignore
    }
  }

  function clearReconnectTimer() {
    if (reconnectTimer !== null) {
      clearTimeout(reconnectTimer);
      reconnectTimer = null;
    }
  }

  function appendFeed(item) {
    const next = [...state.feed, item];
    // Cap rendered DOM feed to last 300 entries in browser memory
    if (next.length > 300) next.shift();
    emit({ feed: next });
  }

  async function checkRoomExists(code) {
    try {
      const res = await fetch(`/api/rooms/${encodeURIComponent(code)}`);
      if (res.status === 404) return { exists: false, reason: "Room closed" };
      if (!res.ok) return { exists: true, transientError: true };
      const data = await res.json();
      return { exists: true, data };
    } catch {
      return { exists: true, transientError: true };
    }
  }

  function openSocket({ isReconnect }) {
    clearReconnectTimer();
    intentionalLeave = false;

    emit({
      status: isReconnect ? "reconnecting" : "connecting",
      statusMessage: isReconnect ? "Reconnecting..." : "Connecting...",
      error: "",
      roomCode: activeCode,
    });

    const proto = window.location.protocol === "https:" ? "wss:" : "ws:";
    const params = new URLSearchParams({ name: activeName });
    if (participantId) {
      params.set("participant_id", participantId);
    }

    const url = `${proto}//${window.location.host}/api/rooms/${encodeURIComponent(
      activeCode,
    )}/ws?${params.toString()}`;

    const socket = new WebSocket(url);
    ws = socket;

    socket.addEventListener("open", () => {
      reconnectAttempt = 0;
    });

    socket.addEventListener("message", (event) => {
      let msg;
      try {
        msg = JSON.parse(event.data);
      } catch {
        return;
      }

      switch (msg.type) {
        case "PresenceSync": {
          hasJoinedOnce = true;
          participantId = msg.self_id;
          activeCode = msg.room_code;
          saveSession(activeCode, participantId, activeName);
          emit({
            status: "connected",
            statusMessage: "",
            error: "",
            roomCode: msg.room_code,
            selfId: msg.self_id,
            participants: msg.participants,
          });
          break;
        }

        case "UserJoined": {
          const exists = state.participants.some(
            (p) => p.id === msg.participant.id,
          );
          const participants = exists
            ? state.participants
            : [...state.participants, msg.participant].sort((a, b) =>
                a.name.toLowerCase().localeCompare(b.name.toLowerCase()),
              );
          emit({ participants });
          appendFeed({
            kind: "system",
            id: `join-${msg.participant.id}-${Date.now()}`,
            text: `${msg.participant.name} joined`,
          });
          break;
        }

        case "UserLeft": {
          const departing = state.participants.find(
            (p) => p.id === msg.participant_id,
          );
          const participants = state.participants.filter(
            (p) => p.id !== msg.participant_id,
          );
          emit({ participants });
          if (departing) {
            const verb = msg.reason === "left" ? "left" : "disconnected";
            appendFeed({
              kind: "system",
              id: `left-${msg.participant_id}-${Date.now()}`,
              text: `${departing.name} ${verb}`,
            });
          }
          break;
        }

        case "ChatMessage": {
          appendFeed({
            kind: "chat",
            id: msg.id,
            senderId: msg.sender_id,
            senderName: msg.sender_name,
            body: msg.body,
            timestampMs: msg.timestamp_ms,
          });
          break;
        }

        case "Error": {
          appendFeed({
            kind: "error",
            id: `err-${Date.now()}`,
            text: msg.message || "Error from server.",
          });
          break;
        }
      }
    });

    socket.addEventListener("close", async () => {
      if (ws !== socket) return;
      ws = null;

      if (intentionalLeave) {
        return;
      }

      const check = await checkRoomExists(activeCode);
      if (!check.exists) {
        clearSession(activeCode);
        emit({
          status: "closed",
          statusMessage: "Room closed",
          error: "This room has expired or all participants have left.",
        });
        return;
      }

      // If initial handshake failed before ever joining (e.g. 409 name taken / 403 full)
      if (!hasJoinedOnce) {
        clearSession(activeCode);
        const full =
          check.data &&
          check.data.participant_count >= check.data.max_participants;
        emit({
          status: "idle",
          statusMessage: "",
          error: full
            ? "This room is full."
            : "Could not join. Display name may already be taken.",
        });
        return;
      }

      // Unexpected drop mid-session: reconnect with capped backoff
      scheduleReconnect();
    });
  }

  function scheduleReconnect() {
    clearReconnectTimer();
    const delayMs = Math.min(1000 * 2 ** reconnectAttempt, 8000);
    reconnectAttempt += 1;

    emit({
      status: "reconnecting",
      statusMessage: "Reconnecting...",
    });

    reconnectTimer = setTimeout(async () => {
      if (intentionalLeave || !activeCode || !activeName) return;
      const check = await checkRoomExists(activeCode);
      if (!check.exists) {
        clearSession(activeCode);
        emit({
          status: "closed",
          statusMessage: "Room closed",
          error: "This room has expired or all participants have left.",
        });
        return;
      }
      openSocket({ isReconnect: true });
    }, delayMs);
  }

  function connect(code, name, existingParticipantId = null) {
    disconnectSilent();
    activeCode = code.trim().toUpperCase();
    activeName = name.trim();
    participantId = existingParticipantId;
    hasJoinedOnce = false;
    reconnectAttempt = 0;

    emit({
      feed: [],
      participants: [],
      selfId: null,
      roomCode: activeCode,
      error: "",
    });

    openSocket({ isReconnect: false });
  }

  function tryResumeSession(code) {
    const normalized = code.trim().toUpperCase();
    const saved = loadSession(normalized);
    if (!saved || !saved.name || !saved.participantId) {
      return false;
    }
    connect(normalized, saved.name, saved.participantId);
    return true;
  }

  function sendMessage(body) {
    if (!ws || ws.readyState !== WebSocket.OPEN) return false;
    const trimmed = body.trim();
    if (!trimmed) return false;

    ws.send(JSON.stringify({ type: "SendMessage", body: trimmed }));
    return true;
  }

  function leave() {
    intentionalLeave = true;
    clearReconnectTimer();
    clearSession(activeCode);

    if (ws && ws.readyState === WebSocket.OPEN) {
      try {
        ws.send(JSON.stringify({ type: "Leave" }));
      } catch {
        // Ignore send errors on closing socket
      }
      ws.close(1000, "User left");
    } else if (ws) {
      ws.close();
    }

    ws = null;
    hasJoinedOnce = false;
    activeCode = null;
    activeName = null;
    participantId = null;

    emit({
      status: "idle",
      statusMessage: "",
      error: "",
      roomCode: null,
      selfId: null,
      participants: [],
      feed: [],
    });
  }

  function disconnectSilent() {
    intentionalLeave = true;
    clearReconnectTimer();
    if (ws) {
      ws.close();
      ws = null;
    }
  }

  return {
    connect,
    tryResumeSession,
    sendMessage,
    leave,
    checkRoomExists,
    getState: () => state,
  };
}
