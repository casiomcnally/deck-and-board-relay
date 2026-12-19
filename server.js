const http = require("http");
const { WebSocketServer, WebSocket } = require("ws");

const PORT = Number(process.env.PORT || 8080);
const MAX_PLAYERS_PER_ROOM = 12;
const MAX_PAYLOAD_BYTES = 256 * 1024;
const HEARTBEAT_INTERVAL_MS = 20000;
const ROOM_CODE_RE = /^[A-Z0-9]{4,8}$/;
const PEER_ID_RE = /^[A-Za-z0-9._-]{1,64}$/;

// roomCode -> Map<peerId, { ws, peerId, name, role, isAlive, joinedAt }>
const rooms = new Map();

function sendJSON(ws, obj) {
  if (ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(obj));
  }
}

function listPeers(room) {
  return Array.from(room.values()).map((p) => ({
    peerId: p.peerId,
    name: p.name,
    role: p.role
  }));
}

function findHostPeerId(room) {
  for (const p of room.values()) {
    if (p.role === "host") return p.peerId;
  }
  return null;
}

function broadcastToRoom(room, obj, excludePeerId = null) {
  const raw = JSON.stringify(obj);
  for (const p of room.values()) {
    if (p.peerId === excludePeerId) continue;
    if (p.ws.readyState === WebSocket.OPEN) {
      p.ws.send(raw);
    }
  }
}

function removePeer(roomCode, peerId, targetWs) {
  const room = rooms.get(roomCode);
  if (!room) return;
  const existing = room.get(peerId);
  if (!existing || existing.ws !== targetWs) return;
  room.delete(peerId);
  if (room.size === 0) {
    rooms.delete(roomCode);
    return;
  }
  broadcastToRoom(room, {
    type: "peer_left",
    peerId: existing.peerId,
    name: existing.name,
    role: existing.role
  });
}

const server = http.createServer((req, res) => {
  const url = new URL(req.url || "/", "http://localhost");
  if (url.pathname === "/health" || url.pathname === "/") {
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({
      ok: true,
      service: "deck-and-board-relay",
      rooms: rooms.size,
      uptimeSec: Math.round(process.uptime())
    }));
    return;
  }
  res.writeHead(404, { "Content-Type": "application/json" });
  res.end(JSON.stringify({ ok: false, error: "not_found" }));
});

const wss = new WebSocketServer({
  noServer: true,
  maxPayload: MAX_PAYLOAD_BYTES
});

server.on("upgrade", (req, socket, head) => {
  const url = new URL(req.url || "/", "http://localhost");
  if (url.pathname !== "/ws") {
    socket.write("HTTP/1.1 404 Not Found\r\n\r\n");
    socket.destroy();
    return;
  }
  wss.handleUpgrade(req, socket, head, (ws) => {
    wss.emit("connection", ws, req, url);
  });
});

wss.on("connection", (ws, _req, url) => {
  const roomCode = (url.searchParams.get("room") || "").trim().toUpperCase();
  const peerId = (url.searchParams.get("peerId") || "").trim();
  const name = (url.searchParams.get("name") || "Player").trim().slice(0, 32) || "Player";
  const role = (url.searchParams.get("role") || "guest").trim().toLowerCase();

  if (!ROOM_CODE_RE.test(roomCode)) {
    sendJSON(ws, { type: "error", code: "invalid_room", message: "Room code must be 4 to 8 letters or numbers." });
    ws.close(4000, "invalid_room");
    return;
  }
  if (!PEER_ID_RE.test(peerId)) {
    sendJSON(ws, { type: "error", code: "invalid_peer", message: "Invalid player ID." });
    ws.close(4001, "invalid_peer");
    return;
  }
  if (role !== "host" && role !== "guest") {
    sendJSON(ws, { type: "error", code: "invalid_role", message: "Role must be host or guest." });
    ws.close(4002, "invalid_role");
    return;
  }

  let room = rooms.get(roomCode);
  if (role === "guest") {
    if (!room || !findHostPeerId(room)) {
      sendJSON(ws, {
        type: "error",
        code: "room_not_found",
        message: "Room not found. Double-check the code and ask the host to open an online room."
      });
      ws.close(4004, "room_not_found");
      return;
    }
  } else {
    if (!room) {
      room = new Map();
      rooms.set(roomCode, room);
    } else {
      const existingHost = findHostPeerId(room);
      if (existingHost && existingHost !== peerId) {
        sendJSON(ws, {
          type: "error",
          code: "room_in_use",
          message: "That room code is already in use. Please try a new code."
        });
        ws.close(4009, "room_in_use");
        return;
      }
    }
  }

  const prev = room.get(peerId);
  if (prev && prev.ws !== ws) {
    try { prev.ws.close(4008, "replaced"); } catch (_) {}
    room.delete(peerId);
  }

  if (room.size >= MAX_PLAYERS_PER_ROOM) {
    sendJSON(ws, { type: "error", code: "room_full", message: "This room is full (max 12 players)." });
    ws.close(4003, "room_full");
    return;
  }

  const entry = {
    ws,
    peerId,
    name,
    role,
    isAlive: true,
    joinedAt: Date.now()
  };
  room.set(peerId, entry);

  ws.on("pong", () => {
    entry.isAlive = true;
  });

  sendJSON(ws, {
    type: "welcome",
    room: roomCode,
    peerId,
    role,
    hostPeerId: findHostPeerId(room),
    peers: listPeers(room)
  });

  broadcastToRoom(
    room,
    {
      type: "peer_joined",
      peerId,
      name,
      role
    },
    peerId
  );

  ws.on("message", (raw) => {
    entry.isAlive = true;
    let msg;
    try {
      msg = JSON.parse(raw.toString("utf8"));
    } catch (_) {
      sendJSON(ws, { type: "error", code: "bad_json", message: "Malformed message." });
      return;
    }

    if (!msg || typeof msg.type !== "string") return;

    if (msg.type === "ping") {
      sendJSON(ws, { type: "pong" });
      return;
    }

    if (msg.type === "relay" && typeof msg.payload === "string") {
      const currentRoom = rooms.get(roomCode);
      if (!currentRoom) return;
      const out = {
        type: "relay",
        from: peerId,
        payload: msg.payload
      };
      if (typeof msg.to === "string" && msg.to.length > 0 && msg.to !== "*") {
        const target = currentRoom.get(msg.to);
        if (target && target.ws.readyState === WebSocket.OPEN) {
          sendJSON(target.ws, out);
        }
      } else {
        broadcastToRoom(currentRoom, out, peerId);
      }
    }
  });

  ws.on("close", () => {
    removePeer(roomCode, peerId, ws);
  });

  ws.on("error", () => {
    removePeer(roomCode, peerId, ws);
  });
});

const heartbeat = setInterval(() => {
  for (const [roomCode, room] of rooms.entries()) {
    for (const [peerId, entry] of room.entries()) {
      if (!entry.isAlive) {
        try { entry.ws.terminate(); } catch (_) {}
        removePeer(roomCode, peerId, entry.ws);
        continue;
      }
      entry.isAlive = false;
      try {
        if (entry.ws.readyState === WebSocket.OPEN) {
          entry.ws.ping();
        }
      } catch (_) {}
    }
  }
}, HEARTBEAT_INTERVAL_MS);

wss.on("close", () => {
  clearInterval(heartbeat);
});

server.listen(PORT, "0.0.0.0", () => {
  console.log(`deck-and-board-relay listening on :${PORT}`);
});
