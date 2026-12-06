
const express = require("express");
const http = require("http");
const { Server } = require("socket.io");
const crypto = require("crypto");

const app = express();
const server = http.createServer(app);

const io = new Server(server, {
  cors: {
    origin: process.env.CLIENT_ORIGIN
      ? process.env.CLIENT_ORIGIN.split(",")
      : "*",
    methods: ["GET", "POST"]
  },
  pingInterval: 10000,
  pingTimeout: 20000
});

const PORT = process.env.PORT || 3000;
const rooms = new Map();
const socketRooms = new Map();

app.get("/", (req, res) => {
  res.json({
    name: "AI Arena Multiplayer Server",
    status: "online",
    rooms: rooms.size
  });
});

function makeRoomCode() {
  const chars = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
  let code;
  do {
    code = Array.from(
      { length: 6 },
      () => chars[crypto.randomInt(chars.length)]
    ).join("");
  } while (rooms.has(code));
  return code;
}

function publicPlayers(room) {
  return [...room.players.values()].map(p => ({
    id: p.id,
    name: p.name,
    x: p.x,
    y: p.y,
    angle: p.angle,
    health: p.health,
    ready: p.ready
  }));
}

function sendRoomInfo(code) {
  const room = rooms.get(code);
  if (!room) return;

  io.to(code).emit("room:update", {
    code,
    hostId: room.hostId,
    players: publicPlayers(room),
    maxPlayers: room.maxPlayers,
    started: room.started
  });
}

function leaveRoom(socket) {
  const code = socketRooms.get(socket.id);
  if (!code) return;

  const room = rooms.get(code);
  socketRooms.delete(socket.id);
  socket.leave(code);

  if (!room) return;

  room.players.delete(socket.id);

  if (room.hostId === socket.id) {
    const nextHost = room.players.keys().next().value;
    room.hostId = nextHost || null;
    if (nextHost) {
      io.to(code).emit("room:host-changed", { hostId: nextHost });
    }
  }

  if (room.players.size === 0) {
    rooms.delete(code);
    return;
  }

  io.to(code).emit("player:left", { playerId: socket.id });
  sendRoomInfo(code);
}

io.on("connection", socket => {
  socket.emit("server:ready", { id: socket.id });

  socket.on("room:create", (data = {}, callback = () => {}) => {
    leaveRoom(socket);

    const code = makeRoomCode();
    const name = cleanName(data.name);

    const room = {
      code,
      hostId: socket.id,
      maxPlayers: 4,
      started: false,
      players: new Map(),
      gameState: null
    };

    room.players.set(socket.id, newPlayer(socket.id, name));
    rooms.set(code, room);

    socket.join(code);
    socketRooms.set(socket.id, code);

    callback({
      ok: true,
      code,
      playerId: socket.id,
      host: true
    });

    sendRoomInfo(code);
  });

  socket.on("room:join", (data = {}, callback = () => {}) => {
    const code = String(data.code || "").trim().toUpperCase();
    const room = rooms.get(code);

    if (!room) {
      return callback({ ok: false, error: "Room not found." });
    }

    if (room.players.size >= room.maxPlayers) {
      return callback({ ok: false, error: "Room is full." });
    }

    if (room.started) {
      return callback({
        ok: false,
        error: "This match has already started."
      });
    }

    leaveRoom(socket);

    const player = newPlayer(
      socket.id,
      cleanName(data.name)
    );

    room.players.set(socket.id, player);
    socket.join(code);
    socketRooms.set(socket.id, code);

    callback({
      ok: true,
      code,
      playerId: socket.id,
      host: false
    });

    socket.to(code).emit("player:joined", {
      player,
      players: publicPlayers(room)
    });

    sendRoomInfo(code);
  });

  socket.on("player:update", (data = {}) => {
    const code = socketRooms.get(socket.id);
    const room = rooms.get(code);
    if (!room) return;

    const player = room.players.get(socket.id);
    if (!player) return;

    player.x = finite(data.x, player.x, -100000, 100000);
    player.y = finite(data.y, player.y, -100000, 100000);
    player.angle = finite(data.angle, player.angle, -100000, 100000);
    player.health = finite(data.health, player.health, 0, 100000);

    socket.to(code).volatile.emit("player:update", {
      id: socket.id,
      x: player.x,
      y: player.y,
      angle: player.angle,
      health: player.health
    });
  });

  // Host publishes the shared world snapshot.
  // Clients should apply this snapshot to their game world.
  socket.on("game:state", data => {
    const code = socketRooms.get(socket.id);
    const room = rooms.get(code);

    if (!room || room.hostId !== socket.id || !room.started) return;
    if (!data || typeof data !== "object") return;

    const snapshot = JSON.stringify(data);
    if (snapshot.length > 100000) return;

    room.gameState = data;
    socket.to(code).volatile.emit("game:state", data);
  });

  // Clients send actions such as shooting, taking damage,
  // enemy defeated, or collecting a drop.
  socket.on("game:event", data => {
    const code = socketRooms.get(socket.id);
    const room = rooms.get(code);
    if (!room || !room.started) return;

    if (!data || typeof data !== "object") return;

    const allowedTypes = new Set([
      "shoot",
      "player-hit",
      "enemy-hit",
      "enemy-defeated",
      "pickup",
      "effect"
    ]);

    if (!allowedTypes.has(data.type)) return;

    const payload = {
      type: data.type,
      playerId: socket.id,
      data: safeObject(data.data)
    };

    // Relay to all players, including the sender.
    io.to(code).emit("game:event", payload);
  });

  socket.on("match:start", (callback = () => {}) => {
    const code = socketRooms.get(socket.id);
    const room = rooms.get(code);

    if (!room || room.hostId !== socket.id) {
      return callback({ ok: false, error: "Only the host can start." });
    }

    if (room.players.size < 2) {
      return callback({
        ok: false,
        error: "At least two players are required."
      });
    }

    room.started = true;
    io.to(code).emit("match:started", {
      code,
      hostId: room.hostId,
      players: publicPlayers(room)
    });

    callback({ ok: true });
  });

  socket.on("match:end", () => {
    const code = socketRooms.get(socket.id);
    const room = rooms.get(code);
    if (!room || room.hostId !== socket.id) return;

    room.started = false;
    io.to(code).emit("match:ended");
    sendRoomInfo(code);
  });

  socket.on("room:leave", () => leaveRoom(socket));

  socket.on("disconnect", () => leaveRoom(socket));
});

function cleanName(value) {
  const name = String(value || "Player")
    .replace(/[^\w -]/g, "")
    .trim()
    .slice(0, 16);

  return name || "Player";
}

function newPlayer(id, name) {
  return {
    id,
    name,
    x: 0,
    y: 0,
    angle: 0,
    health: 100,
    ready: true
  };
}

function finite(value, fallback, min, max) {
  const n = Number(value);
  return Number.isFinite(n)
    ? Math.max(min, Math.min(max, n))
    : fallback;
}

function safeObject(value) {
  if (!value || typeof value !== "object" || Array.isArray(value)) {
    return {};
  }

  const json = JSON.stringify(value);
  if (json.length > 2000) return {};
  return JSON.parse(json);
}

server.listen(PORT, "0.0.0.0", () => {
  console.log(`AI Arena server listening on port ${PORT}`);
});
