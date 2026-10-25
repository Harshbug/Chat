import 'dotenv/config';
import http from 'http';
import express from 'express';
import mongoose from 'mongoose';
import jwt from 'jsonwebtoken';
import { WebSocketServer } from 'ws';
import { authRouter } from './auth.js';
import { apiRouter } from './routes.js';
import { handleSend } from './handleSend.js';
import { handleSync } from './sync.js';
import { addConn, removeConn } from './connections.js';
import { redis } from './redis.js';

process.on('unhandledRejection', (e) => console.error('unhandledRejection', e));

const app = express();
app.use((req, res, next) => {
  res.set({
    'Access-Control-Allow-Origin': process.env.CORS_ORIGIN ?? '*',
    'Access-Control-Allow-Headers': 'content-type, authorization',
    'Access-Control-Allow-Methods': 'GET,POST,OPTIONS',
  });
  if (req.method === 'OPTIONS') return res.sendStatus(204);
  next();
});
app.use(express.json({ limit: '10kb' }));
app.get('/healthz', (req, res) => res.json({ ok: true, node: process.env.NODE_ID ?? 'local' }));
app.use('/auth', authRouter);
app.use('/api', apiRouter);
app.use((err, req, res, next) => { console.error(err); res.status(500).json({ error: 'server error' }); });

const server = http.createServer(app);
const wss = new WebSocketServer({ noServer: true, maxPayload: 16 * 1024 });
const send = (ws, o) => ws.readyState === 1 && ws.send(JSON.stringify(o));

server.on('upgrade', (req, socket, head) => {
  try {
    const token = new URL(req.url, 'http://x').searchParams.get('token');
    const { sub } = jwt.verify(token, process.env.JWT_SECRET);
    wss.handleUpgrade(req, socket, head, (ws) => { ws.userId = sub; wss.emit('connection', ws, req); });
  } catch {
    socket.write('HTTP/1.1 401 Unauthorized\r\n\r\n');
    socket.destroy();
  }
});

// fixed-window rate limit in Redis so it holds across gateway nodes
const RATE_LIMIT = 20; // frames per second per user
async function allowed(userId) {
  const key = `rl:${userId}:${Math.floor(Date.now() / 1000)}`;
  const n = await redis.incr(key);
  if (n === 1) await redis.expire(key, 2);
  return n <= RATE_LIMIT;
}

wss.on('connection', (ws) => {
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
  addConn(ws);
  ws.on('error', () => ws.terminate());
  ws.on('close', () => removeConn(ws));
  //tell where the user exist
  console.log(process.env.NODE_ID, 'connected', ws.userId);
  
  ws.on('message', async (raw) => {
    let msg;
    try { msg = JSON.parse(raw); } catch { return send(ws, { type: 'error', error: 'bad json' }); }
    try {
      if (!(await allowed(ws.userId))) return send(ws, { type: 'error', clientMsgId: msg?.clientMsgId, error: 'rate limited' });
      if (msg?.type === 'send') await handleSend(ws, msg);
      else if (msg?.type === 'sync') await handleSync(ws, msg);
      else send(ws, { type: 'error', error: 'unknown type' });
    } catch (e) {
      console.error(e);
      send(ws, { type: 'error', clientMsgId: msg?.clientMsgId, error: 'server error' });
    }
  });
});

// heartbeat: detect half-open TCP connections
const hb = setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) { ws.terminate(); continue; }
    ws.isAlive = false;
    ws.ping();
  }
}, 30000);

// graceful shutdown: tell clients to reconnect elsewhere instead of just dropping them
function shutdown() {
  clearInterval(hb);
  server.close();
  for (const ws of wss.clients) { send(ws, { type: 'reconnect' }); ws.close(1012, 'restarting'); }
  setTimeout(() => process.exit(0), 3000);
}
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);

await mongoose.connect(process.env.MONGO_URL);
server.listen(process.env.PORT, () => console.log(`${process.env.NODE_ID ?? 'local'} up on`, process.env.PORT));
