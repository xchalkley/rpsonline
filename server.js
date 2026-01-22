// server.js
// Minimal WebSocket relay server for 2-player RPS rooms.
//
// Run:
//   npm init -y
//   npm i ws
//   node server.js
//
// Then open http://localhost:8080 in two browser tabs (or two devices on same LAN).

const http = require("http");
const path = require("path");
const fs = require("fs");
const WebSocket = require("ws");

const PORT = process.env.PORT || 8080;

// Serve static files (index.html) from current folder
const server = http.createServer((req, res) => {
  const urlPath = req.url === "/" ? "/index.html" : req.url;
  const filePath = path.join(process.cwd(), urlPath);

  fs.readFile(filePath, (err, data) => {
    if (err) {
      res.writeHead(404);
      res.end("Not found");
      return;
    }
    const ext = path.extname(filePath).toLowerCase();
    const type =
      ext === ".html" ? "text/html" :
      ext === ".js" ? "application/javascript" :
      ext === ".css" ? "text/css" :
      "application/octet-stream";
    res.writeHead(200, { "Content-Type": type });
    res.end(data);
  });
});

const wss = new WebSocket.Server({ server });

// roomCode -> { host: ws, join: ws }
const rooms = new Map();

// ws -> { roomCode, role }
const meta = new WeakMap();

function safeSend(ws, obj) {
  if (ws && ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(obj));
}

function otherPeer(room, role) {
  if (!room) return null;
  return role === "host" ? room.join : room.host;
}

function makeCode() {
  // 5 chars, avoids confusing characters
  const alphabet = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
  let out = "";
  for (let i = 0; i < 5; i++) out += alphabet[Math.floor(Math.random() * alphabet.length)];
  return out;
}

wss.on("connection", (ws) => {
  safeSend(ws, { type: "hello", serverTime: Date.now() });

  ws.on("message", (buf) => {
    let msg;
    try {
      msg = JSON.parse(buf.toString());
    } catch {
      safeSend(ws, { type: "error", message: "Invalid JSON" });
      return;
    }

    if (msg.type === "createRoom") {
      // Host requests a room code (or can provide one)
      let code = (msg.code || "").toString().toUpperCase().trim();
      if (!code) {
        do { code = makeCode(); } while (rooms.has(code));
      } else {
        if (!/^[A-Z2-9]{4,8}$/.test(code)) {
          safeSend(ws, { type: "error", message: "Bad code format" });
          return;
        }
        if (rooms.has(code)) {
          safeSend(ws, { type: "error", message: "Room code already in use" });
          return;
        }
      }

      rooms.set(code, { host: ws, join: null });
      meta.set(ws, { roomCode: code, role: "host" });

      safeSend(ws, { type: "roomCreated", code });
      return;
    }

    if (msg.type === "joinRoom") {
      const code = (msg.code || "").toString().toUpperCase().trim();
      const room = rooms.get(code);
      if (!room) {
        safeSend(ws, { type: "error", message: "Room not found" });
        return;
      }
      if (room.join) {
        safeSend(ws, { type: "error", message: "Room already has 2 players" });
        return;
      }
      room.join = ws;
      meta.set(ws, { roomCode: code, role: "join" });

      // notify both
      safeSend(ws, { type: "joined", code, role: "join" });
      safeSend(room.host, { type: "peerJoined", code, role: "host" });
      return;
    }

    // Relay gameplay / state messages
    const m = meta.get(ws);
    if (!m) {
      safeSend(ws, { type: "error", message: "Not in a room" });
      return;
    }
    const room = rooms.get(m.roomCode);
    if (!room) {
      safeSend(ws, { type: "error", message: "Room missing" });
      return;
    }

    // Only allow relay if both peers exist for gameplay events (except pings)
    const peer = otherPeer(room, m.role);

    if (msg.type === "leaveRoom") {
      // let peer know
      safeSend(peer, { type: "peerLeft" });
      // cleanup
      if (m.role === "host") {
        // close join if present
        if (room.join) meta.delete(room.join);
        rooms.delete(m.roomCode);
      } else {
        room.join = null;
      }
      meta.delete(ws);
      safeSend(ws, { type: "left" });
      return;
    }

    if (msg.type === "ping") {
      safeSend(ws, { type: "pong", t: Date.now() });
      return;
    }

    // Relay allowed types
    const allowed = new Set(["move", "ready", "playAgain", "chat", "sync"]);
    if (!allowed.has(msg.type)) {
      safeSend(ws, { type: "error", message: "Unknown message type" });
      return;
    }

    if (!peer) {
      safeSend(ws, { type: "error", message: "Waiting for other player..." });
      return;
    }

    // Attach who sent it
    safeSend(peer, { ...msg, from: m.role });
  });

  ws.on("close", () => {
    const m = meta.get(ws);
    if (!m) return;

    const room = rooms.get(m.roomCode);
    if (!room) return;

    const peer = otherPeer(room, m.role);
    safeSend(peer, { type: "peerLeft" });

    // cleanup room
    if (m.role === "host") {
      if (room.join) meta.delete(room.join);
      rooms.delete(m.roomCode);
    } else {
      room.join = null;
    }
    meta.delete(ws);
  });
});

server.listen(PORT, () => {
  console.log(`Server running on http://localhost:${PORT}`);
});
