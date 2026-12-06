import http from 'k6/http';
import ws from 'k6/ws';
import { sleep } from 'k6';
import { Counter, Trend } from 'k6/metrics';

const BASE = __ENV.BASE || 'http://localhost:8080';
const WSURL = BASE.replace(/^http/, 'ws');
const PAIRS = Number(__ENV.PAIRS || 50);
const DURATION = Number(__ENV.DURATION || 60);

export const options = {
  scenarios: { chat: { executor: 'per-vu-iterations', vus: PAIRS * 2, iterations: 1, maxDuration: `${DURATION + 90}s` } },
};

const ackLatency = new Trend('send_to_ack_ms', true);
const sent = new Counter('msgs_sent');
const acked = new Counter('msgs_acked');
const uniqueReceived = new Counter('msgs_unique_received');
const json = { headers: { 'Content-Type': 'application/json' } };

export function setup() {
  const run = Date.now();
  const pairs = [];
  for (let i = 0; i < PAIRS; i++) {
    const users = [0, 1].map((j) =>
      http.post(`${BASE}/auth/register`, JSON.stringify({ username: `lt${run}_${i}_${j}`, password: 'loadtest-pass' }), json).json());
    const c = http.post(`${BASE}/api/conversations`, JSON.stringify({ userIds: [users[1].userId] }),
      { headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${users[0].token}` } });
    pairs.push({ users, conversationId: c.json('id') });
  }
  return { pairs };
}

export default function (data) {
  const idx = __VU - 1;
  const pair = data.pairs[Math.floor(idx / 2)];
  const me = pair.users[idx % 2];
  const convId = pair.conversationId;
  const end = Date.now() + DURATION * 1000;
  const pending = new Map(); // clientMsgId -> { payload, t }; survives reconnects, resent like the real client
  const seen = new Set();
  let cursor = 0;
  let n = 0;

  const take = (m) => { if (!seen.has(m.seq)) { seen.add(m.seq); uniqueReceived.add(1); } };

  function session(produce, ms) {
    ws.connect(`${WSURL}/?token=${me.token}`, {}, (socket) => {
      const sync = (c) => socket.send(JSON.stringify({ type: 'sync', cursors: { [convId]: c } }));
      socket.on('open', () => {
        sync(Math.max(0, cursor - 20));
        pending.forEach((p) => socket.send(JSON.stringify(p.payload)));
        if (produce) {
          socket.setInterval(() => {
            const payload = { type: 'send', conversationId: convId, clientMsgId: `${__VU}-${n++}`, body: 'load test message' };
            pending.set(payload.clientMsgId, { payload, t: Date.now() });
            sent.add(1);
            socket.send(JSON.stringify(payload));
          }, 1000);
        }
        socket.setTimeout(() => socket.close(), ms);
      });
      socket.on('message', (raw) => {
        const m = JSON.parse(raw);
        if (m.type === 'ack') {
          const p = pending.get(m.clientMsgId);
          if (p) { ackLatency.add(Date.now() - p.t); acked.add(1); pending.delete(m.clientMsgId); }
        } else if (m.type === 'message') take(m);
        else if (m.type === 'sync') {
          m.messages.forEach(take);
          if (m.messages.length) cursor = m.messages[m.messages.length - 1].seq;
          if (m.hasMore) sync(cursor);
        }
      });
    });
  }

  while (Date.now() < end) { session(true, Math.max(1, end - Date.now())); sleep(1); }
  session(false, 4000); // drain: resend leftovers and pull everything from the DB
}

export function handleSummary(data) {
  const v = (k) => data.metrics[k]?.values ?? {};
  const a = v('msgs_acked').count ?? 0;
  const r = v('msgs_unique_received').count ?? 0;
  const out = `\nsent=${v('msgs_sent').count} acked=${a} unique_received=${r} expected=${2 * a} LOST=${2 * a - r}\n` +
    `send->ack ms: p50=${v('send_to_ack_ms')['med']} p95=${v('send_to_ack_ms')['p(95)']} p99=${v('send_to_ack_ms')['p(99)']}\n`;
  return { stdout: out, 'summary.json': JSON.stringify(data) };
}
