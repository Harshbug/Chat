import { sub } from './redis.js';

const conns = new Map(); // userId -> Set<ws>
const MAX_BUFFERED = 1024 * 1024;

export function addConn(ws) {
  let set = conns.get(ws.userId);
  if (!set) {
    set = new Set();
    conns.set(ws.userId, set);
    sub.subscribe(`user:${ws.userId}`).catch(console.error);
  }
  set.add(ws);
}

export function removeConn(ws) {
  const set = conns.get(ws.userId);
  if (!set) return;
  set.delete(ws);
  if (set.size === 0) {
    conns.delete(ws.userId);
    sub.unsubscribe(`user:${ws.userId}`).catch(console.error);
  }
}

function sendLocal(userId, payload) {
  for (const ws of conns.get(userId) ?? []) {
    if (ws.readyState !== 1) continue;
    if (ws.bufferedAmount > MAX_BUFFERED) { ws.terminate(); continue; } // slow consumer
    ws.send(payload);
  }
}

sub.on('message', (channel, payload) => sendLocal(channel.slice(5), payload));