const express = require("express");
const http = require("http");
const { Server } = require("socket.io");

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: true, methods: ["GET", "POST"] },
  maxHttpBufferSize: 1e4
});

app.use(express.static("public"));
app.get("/health", (_req, res) => res.json({ ok: true, service: "sawalf" }));

// Starter implementation: waiting users and rooms are held in memory.
// For production/multiple server instances, use Redis or a managed database.
const waiting = [];
const partners = new Map();
const pending = new Map();
const blockedPairs = new Set();

function pairKey(a, b) {
  return [a, b].sort().join(":");
}
function removeFromQueue(id) {
  const i = waiting.indexOf(id);
  if (i !== -1) waiting.splice(i, 1);
}
function leaveChat(id, notify = true) {
  const other = partners.get(id);
  partners.delete(id);
  pending.delete(id);
  if (other) {
    partners.delete(other);
    pending.delete(other);
    const s = io.sockets.sockets.get(other);
    if (s && notify) s.emit("partner-left");
  }
}
function findMatch(id) {
  const socket = io.sockets.sockets.get(id);
  if (!socket || !socket.data.saudiVerified || partners.has(id) || pending.has(id)) return;

  for (let i = waiting.length - 1; i >= 0; i--) {
    const candidate = waiting[i];
    if (!io.sockets.sockets.has(candidate)) {
      waiting.splice(i, 1);
      continue;
    }
    if (candidate === id || partners.has(candidate) || pending.has(candidate)) continue;
    if (blockedPairs.has(pairKey(id, candidate))) continue;

    removeFromQueue(candidate);
    pending.set(id, candidate);
    pending.set(candidate, id);
    const a = io.sockets.sockets.get(id);
    const b = io.sockets.sockets.get(candidate);
    a.emit("match-found", { nickname: "مجهول" });
    b.emit("match-found", { nickname: "مجهول" });
    return;
  }
  if (!waiting.includes(id)) waiting.push(id);
  socket.emit("searching");
}

io.on("connection", (socket) => {
  socket.on("verify-location", (coords, ack) => {
    // This browser-coordinate check is only a basic gate and can be spoofed.
    // It is NOT reliable proof of physical presence in Saudi Arabia.
    const lat = Number(coords && coords.latitude);
    const lon = Number(coords && coords.longitude);
    const inSaudiBoundingBox =
      Number.isFinite(lat) && Number.isFinite(lon) &&
      lat >= 16 && lat <= 33 && lon >= 34 && lon <= 56;

    socket.data.saudiVerified = inSaudiBoundingBox;
    if (typeof ack === "function") ack({ ok: inSaudiBoundingBox });
    if (!inSaudiBoundingBox) socket.emit("location-rejected");
  });

  socket.on("find-partner", () => {
    if (!socket.data.saudiVerified) {
      socket.emit("location-required");
      return;
    }
    leaveChat(socket.id);
    removeFromQueue(socket.id);
    findMatch(socket.id);
  });

  socket.on("accept-match", () => {
    const other = pending.get(socket.id);
    if (!other) return;
    socket.data.accepted = true;
    const otherSocket = io.sockets.sockets.get(other);
    if (!otherSocket) {
      pending.delete(socket.id);
      socket.emit("partner-left");
      return;
    }
    otherSocket.data.accepted = otherSocket.data.accepted || false;
    if (socket.data.accepted && otherSocket.data.accepted) {
      pending.delete(socket.id);
      pending.delete(other);
      partners.set(socket.id, other);
      partners.set(other, socket.id);
      socket.emit("chat-started", { nickname: "مجهول" });
      otherSocket.emit("chat-started", { nickname: "مجهول" });
      socket.data.accepted = false;
      otherSocket.data.accepted = false;
    } else {
      socket.emit("waiting-accept");
    }
  });

  socket.on("decline-match", () => {
    const other = pending.get(socket.id);
    pending.delete(socket.id);
    if (other) {
      pending.delete(other);
      const s = io.sockets.sockets.get(other);
      if (s) s.emit("partner-left");
    }
    findMatch(socket.id);
    if (other) findMatch(other);
  });

  socket.on("chat-message", (raw) => {
    const other = partners.get(socket.id);
    const text = String(raw || "").trim().slice(0, 1000);
    if (!other || !text) return;
    const s = io.sockets.sockets.get(other);
    if (s) s.emit("chat-message", { text });
  });

  socket.on("skip", () => {
    const other = partners.get(socket.id) || pending.get(socket.id);
    leaveChat(socket.id);
    removeFromQueue(socket.id);
    if (other) findMatch(other);
    findMatch(socket.id);
  });

  socket.on("report", () => {
    // Placeholder: connect a moderation/report database before public launch.
    socket.emit("report-received");
  });

  socket.on("disconnect", () => {
    removeFromQueue(socket.id);
    leaveChat(socket.id);
    const other = pending.get(socket.id);
    if (other) pending.delete(other);
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log(`Sawalf listening on ${PORT}`));
