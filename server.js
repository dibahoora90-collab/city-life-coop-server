const http = require("http");
const { WebSocketServer, WebSocket } = require("ws");
const crypto = require("crypto");

const PORT = Number(process.env.PORT || 8080);
const MAX_ROOM_PLAYERS = 12;
const rooms = new Map();
const clients = new Map();

const server = http.createServer((req, res) => {
  res.writeHead(200, { "content-type": "text/plain; charset=utf-8" });
  res.end("CITY LIFE co-op server is running.\n");
});

const wss = new WebSocketServer({ server, maxPayload: 4096 });

function send(ws, data) {
  if (ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(data));
  }
}

function broadcast(room, data, except) {
  const members = rooms.get(room);
  if (!members) return;
  for (const peer of members) {
    if (peer !== except) send(peer, data);
  }
}

function cleanName(value) {
  return String(value || "Player")
    .replace(/[<>]/g, "")
    .trim()
    .slice(0, 18) || "Player";
}

function cleanRoom(value) {
  return String(value || "")
    .replace(/[^a-zA-Z0-9_-]/g, "")
    .slice(0, 40);
}

function leave(ws) {
  const c = clients.get(ws);
  if (!c) return;

  clients.delete(ws);
  const members = rooms.get(c.room);

  if (members) {
    members.delete(ws);
    broadcast(c.room, { type: "leave", id: c.id });
    if (members.size === 0) rooms.delete(c.room);
  }
}

wss.on("connection", (ws) => {
  const client = {
    id: crypto.randomUUID(),
    room: "",
    name: "Player",
    lastState: 0
  };

  clients.set(ws, client);

  ws.on("message", (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return;
    }

    if (!msg || typeof msg !== "object") return;

    if (msg.type === "join" && !client.room) {
      const room = cleanRoom(msg.room);

      if (!room) {
        return send(ws, {
          type: "error",
          message: "Invalid room code"
        });
      }

      const members = rooms.get(room) || new Set();

      if (members.size >= MAX_ROOM_PLAYERS) {
        return send(ws, {
          type: "error",
          message: "Room is full"
        });
      }

      client.room = room;
      client.name = cleanName(msg.name);
      rooms.set(room, members);

      const players = [...members].map(peer => {
        const c = clients.get(peer);
        return c ? {
          id: c.id,
          name: c.name,
          ...(c.state || { x: 0, z: 0, h: 0 })
        } : null;
      }).filter(Boolean);

      members.add(ws);

      send(ws, {
        type: "welcome",
        id: client.id,
        players
      });

      broadcast(room, {
        type: "state",
        player: {
          id: client.id,
          name: client.name,
          x: 0,
          z: 0,
          h: 0
        }
      }, ws);

      return;
    }

    if (msg.type === "state" && client.room) {
      const now = Date.now();
      if (now - client.lastState < 70) return;
      client.lastState = now;

      const finite = n =>
        Number.isFinite(Number(n))
          ? Math.max(-5000, Math.min(5000, Number(n)))
          : 0;

      client.state = {
        x: finite(msg.x),
        z: finite(msg.z),
        h: finite(msg.h),
        y: finite(msg.y),
        vehicle: !!msg.vehicle
      };

      broadcast(client.room, {
        type: "state",
        player: {
          id: client.id,
          name: client.name,
          ...client.state
        }
      }, ws);
    }
  });

  ws.on("close", () => leave(ws));
  ws.on("error", () => leave(ws));
});

setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) {
      ws.terminate();
      continue;
    }

    ws.isAlive = false;
    ws.ping();
  }
}, 30000);

wss.on("connection", ws => {
  ws.isAlive = true;
  ws.on("pong", () => {
    ws.isAlive = true;
  });
});

server.listen(PORT, "0.0.0.0", () => {
  console.log(CITY LIFE co-op server listening on port ${PORT});
});
