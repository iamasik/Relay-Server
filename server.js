// Passes messages between two browsers that use the same PIN: one "sender" and one "receiver".
// Nothing is stored or logged; a room lives in memory only while a browser is connected.
const http = require('http');
const express = require('express');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = process.env.PORT || 3000; // hosting services set PORT themselves; nothing needs to be configured
const MAX_MESSAGE_BYTES = 16 * 1024 * 1024; // a question with four images
const MAX_JOINS_PER_MINUTE = 30; // per IP, so that PINs cannot be guessed quickly
const ROLES = ['sender', 'receiver'];
const FORWARDED = ['ask', 'status', 'answer'];

const rooms = new Map(); // pin -> { sender?: socket, receiver?: socket }
const joins = new Map(); // ip -> number of joins in the current minute
setInterval(() => joins.clear(), 60_000).unref();

const app = express();
app.disable('x-powered-by');
app.get('/', (_req, res) => res.json({ ok: true, service: 'copy-relay-server' }));

const server = http.createServer(app);
const wss = new WebSocketServer({
  server,
  path: '/relay',
  maxPayload: MAX_MESSAGE_BYTES,
  // Web pages may open sockets to any address, including localhost. Only the extension may.
  verifyClient: ({ origin }) => /^chrome-extension:\/\//.test(origin ?? ''),
});

const isOpen = (socket) => socket?.readyState === WebSocket.OPEN;
const send = (socket, message) => isOpen(socket) && socket.send(JSON.stringify(message));

function refuse(socket, code) {
  send(socket, { type: 'refused', code });
  socket.close();
}

function join(socket, ip, { pin, role, clientId }) {
  const count = (joins.get(ip) ?? 0) + 1;
  joins.set(ip, count);
  if (count > MAX_JOINS_PER_MINUTE) return refuse(socket, 'too-many');
  if (typeof pin !== 'string' || !/^\S{6,64}$/.test(pin) || !ROLES.includes(role) || typeof clientId !== 'string') {
    return refuse(socket, 'bad-request');
  }

  const room = rooms.get(pin) ?? {};
  const current = room[role];
  // The same browser may reconnect; a different one may not take over an occupied place.
  if (isOpen(current) && current.clientId !== clientId) return refuse(socket, 'taken');

  Object.assign(socket, { pin, role, clientId });
  room[role] = socket;
  rooms.set(pin, room);
  if (current && current !== socket) current.terminate();

  const peer = peerOf(socket);
  send(socket, { type: 'joined', peer: isOpen(peer) });
  send(peer, { type: 'peer', online: true });
}

function peerOf(socket) {
  return rooms.get(socket.pin)?.[socket.role === 'sender' ? 'receiver' : 'sender'];
}

function leave(socket) {
  const room = rooms.get(socket.pin);
  if (!room || room[socket.role] !== socket) return; // already replaced by a reconnect
  const peer = peerOf(socket);
  delete room[socket.role];
  if (!room.sender && !room.receiver) rooms.delete(socket.pin);
  send(peer, { type: 'peer', online: false });
}

wss.on('connection', (socket, req) => {
  socket.alive = true;
  socket.on('pong', () => (socket.alive = true));
  socket.on('error', () => socket.terminate());
  socket.on('close', () => leave(socket));
  socket.on('message', (data) => {
    socket.alive = true;
    let message;
    try {
      message = JSON.parse(data);
    } catch {
      return refuse(socket, 'bad-request');
    }
    if (message?.type === 'join' && !socket.pin) return join(socket, req.socket.remoteAddress, message);
    if (!socket.pin || !FORWARDED.includes(message?.type)) return; // includes keep-alive messages
    const peer = peerOf(socket);
    if (isOpen(peer)) send(peer, message);
    else if (message.type === 'ask') send(socket, { type: 'answer', id: message.id, error: 'no-peer' });
  });
});

// Notices browsers that vanished without closing the connection.
setInterval(() => {
  for (const socket of wss.clients) {
    if (!socket.alive) {
      socket.terminate();
      continue;
    }
    socket.alive = false;
    socket.ping();
  }
}, 30_000).unref();

server.listen(PORT, () => console.log(`Relay server is running: http://localhost:${PORT}`));
