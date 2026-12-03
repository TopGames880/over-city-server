
const http = require("http");
const crypto = require("crypto");
const WebSocket = require("ws");

const PORT = process.env.PORT || 3000;
const ROOM_RECONNECT_GRACE_MS = 120000;
const HEARTBEAT_INTERVAL_MS = 25000;
const rooms = new Map();
const clients = new Map();

const server = http.createServer((req, res) => {
  res.writeHead(200, { "Content-Type": "application/json" });
  res.end(JSON.stringify({
    name: "OVER CITY SERVER",
    status: "online",
    rooms: rooms.size,
    players: clients.size
  }));
});

const wss = new WebSocket.Server({ server, maxPayload: 4096 });

function send(ws, data) {
  if (ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(data));
  }
}

function broadcast(room, data, except = null) {
  for (const player of room.players.values()) {
    if (player.ws !== except) send(player.ws, data);
  }
}

function roomList() {
  return [...rooms.values()]
    .filter(room => room.type === "public" && room.players.size > 0)
    .map(room => ({
      id: room.id,
      name: room.name,
      players: room.players.size,
      maxPlayers: room.maxPlayers
    }));
}

function scheduleRoomCleanup(room) {
  if (room.cleanupTimer) clearTimeout(room.cleanupTimer);
  room.cleanupTimer = setTimeout(() => {
    if (room.players.size === 0) rooms.delete(room.id);
  }, ROOM_RECONNECT_GRACE_MS);
  if (room.cleanupTimer.unref) room.cleanupTimer.unref();
}

function leaveRoom(ws) {
  const player = clients.get(ws);
  if (!player || !player.room) return;

  const room = rooms.get(player.room);
  if (room) {
    room.players.delete(player.id);
    broadcast(room, { type: "player_left", playerId: player.id });
    if (room.players.size === 0) scheduleRoomCleanup(room);
  }
  player.room = null;
}

function joinRoom(ws, room) {
  const player = clients.get(ws);
  if (!player || !room) return;

  if (room.players.size >= room.maxPlayers) {
    return send(ws, { type: "error", message: "Room is full" });
  }

  if (room.cleanupTimer) {
    clearTimeout(room.cleanupTimer);
    room.cleanupTimer = null;
  }

  player.room = room.id;
  room.players.set(player.id, player);

  send(ws, {
    type: "joined",
    roomId: room.id,
    players: [...room.players.values()].map(p => ({ id:p.id,name:p.name,carKey:p.carKey,mode:p.mode,x:p.x,y:p.y,z:p.z,rotation:p.rotation }))
  });

  broadcast(room, {
    type: "player_joined",
    player: { id:player.id,name:player.name,carKey:player.carKey,mode:player.mode,x:player.x,y:player.y,z:player.z,rotation:player.rotation }
  }, ws);
}

wss.on("connection", ws => {
  const player = {
    id: crypto.randomUUID(),
    name: "Driver",
    room: null,
    ws,
    isAlive: true,
    carKey: "car01",
    mode: "driving",
    x: 0, y: 0, z: 0, rotation: 0
  };
  clients.set(ws, player);

  ws.on("pong", () => { player.isAlive = true; });

  send(ws, { type: "connected", playerId: player.id });

  ws.on("message", raw => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return send(ws, { type: "error", message: "Invalid JSON" });
    }

    const p = clients.get(ws);
    if (!p || !msg || typeof msg.type !== "string") return;

    if (msg.type === "set_name") {
      p.name = String(msg.name || "Driver")
        .replace(/[<>]/g, "")
        .trim()
        .slice(0, 20) || "Driver";
      return;
    }

    if (msg.type === "list_rooms") {
      return send(ws, { type: "room_list", rooms: roomList() });
    }

    if (msg.type === "create_room") {
      leaveRoom(ws);
      const type = msg.roomType === "private" ? "private" : "public";
      const id = crypto.randomBytes(4).toString("hex").toUpperCase();
      const room = {
        id,
        name: String(msg.name || "OVER CITY ROOM").replace(/[<>]/g, "").slice(0, 30),
        type,
        maxPlayers: 8,
        players: new Map(),
        cleanupTimer: null
      };
      rooms.set(id, room);
      joinRoom(ws, room);
      send(ws, { type: "room_created", roomId: id, roomType: type });
      return;
    }

    if (msg.type === "join_room") {
      leaveRoom(ws);
      const id = String(msg.roomId || "").toUpperCase();
      const room = rooms.get(id);
      if (!room) return send(ws, { type: "error", message: "Room not found" });
      return joinRoom(ws, room);
    }

    if (msg.type === "car_select") {
      const allowedCars = new Set(Array.from({length:14}, (_,i) => "car" + String(i+1).padStart(2,"0")));
      const key = String(msg.carKey || "car01");
      p.carKey = allowedCars.has(key) ? key : "car01";
      p.mode = msg.mode === "walking" ? "walking" : "driving";
      const room = rooms.get(p.room);
      if (room) broadcast(room, {type:"player_move",playerId:p.id,x:p.x,y:p.y,z:p.z,rotation:p.rotation,mode:p.mode,carKey:p.carKey}, ws);
      return;
    }

    if (msg.type === "chat") {
      const room = rooms.get(p.room);
      if (!room) return;
      const text = String(msg.text || "").trim().slice(0, 200);
      if (!text) return;
      broadcast(room, { type: "chat", playerId: p.id, name: p.name, text });
      return;
    }

    if (msg.type === "move") {
      const room = rooms.get(p.room);
      if (!room) return;
      const x = Number(msg.x);
      const y = Number(msg.y);
      const z = Number(msg.z);
      const rotation = Number(msg.rotation);
      if (![x, y, z, rotation].every(Number.isFinite)) return;
      if (Math.abs(x) > 250 || Math.abs(z) > 250 || Math.abs(y) > 20) return;
      p.x=x; p.y=y; p.z=z; p.rotation=rotation;
      if (msg.mode === "walking" || msg.mode === "driving") p.mode=msg.mode;
      if (typeof msg.carKey === "string" && /^car(0[1-9]|1[0-4])$/.test(msg.carKey)) p.carKey=msg.carKey;
      broadcast(room, {
        type:"player_move", playerId:p.id, x, y, z, rotation,
        mode:p.mode, carKey:p.carKey
      }, ws);
      return;
    }

    if (msg.type === "leave_room") {
      leaveRoom(ws);
      return send(ws, { type: "left_room" });
    }
  });

  ws.on("close", () => {
    leaveRoom(ws);
    clients.delete(ws);
  });

  ws.on("error", () => {
    // The close handler performs room cleanup and reconnect grace handling.
  });
});

// Server-side WebSocket ping/pong detects half-open mobile connections.
const heartbeat = setInterval(() => {
  for (const [ws, player] of clients) {
    if (player.isAlive === false) {
      ws.terminate();
      continue;
    }
    player.isAlive = false;
    if (ws.readyState === WebSocket.OPEN) ws.ping();
  }
}, HEARTBEAT_INTERVAL_MS);

server.on("close", () => clearInterval(heartbeat));

server.listen(PORT, "0.0.0.0", () => {
  console.log("OVER CITY server running on port " + PORT);
});
      
