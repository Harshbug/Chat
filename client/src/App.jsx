import { useEffect, useRef, useState } from 'react';

const API = import.meta.env.VITE_API ?? 'http://localhost:8080';
const WS = API.replace(/^http/, 'ws');
const OVERLAP = 20; // re-request a few seqs back: concurrent inserts can commit out of seq order

async function api(path, token, body) {
  const r = await fetch(API + path, {
    method: body ? 'POST' : 'GET',
    headers: { 'content-type': 'application/json', ...(token && { authorization: `Bearer ${token}` }) },
    body: body && JSON.stringify(body),
  });
  const data = await r.json().catch(() => ({}));
  if (!r.ok) throw new Error(data.error ?? 'request failed');
  return data;
}

// merge by clientMsgId so optimistic, acked, echoed and synced copies collapse into one
const upsert = (list = [], m) => {
  const i = list.findIndex((x) => x.clientMsgId === m.clientMsgId);
  const next = i >= 0 ? list.map((x, j) => (j === i ? { ...x, ...m, pending: false } : x)) : [...list, m];
  return next.sort((a, b) => (a.seq ?? 1e15) - (b.seq ?? 1e15));
};

function Auth({ onAuth }) {
  const [u, setU] = useState('');
  const [p, setP] = useState('');
  const [err, setErr] = useState('');
  const go = async (kind) => {
    try { onAuth({ ...(await api(`/auth/${kind}`, null, { username: u, password: p })), username: u }); }
    catch (e) { setErr(e.message); }
  };
  return (
    <div className="auth">
      <h2>Chat</h2>
      <input placeholder="username" value={u} onChange={(e) => setU(e.target.value)} />
      <input type="password" placeholder="password (8+ chars)" value={p} onChange={(e) => setP(e.target.value)} />
      <button onClick={() => go('login')}>Log in</button>
      <button onClick={() => go('register')}>Create account</button>
      {err && <p className="err">{err}</p>}
    </div>
  );
}

function loadCursors(userId) {
  try { return JSON.parse(localStorage.getItem(`cursors:${userId}`) ?? '{}'); } catch { return {}; }
}

function Chat({ session, onLogout }) {
  const { token, userId } = session;
  const [convs, setConvs] = useState([]);
  const [active, setActive] = useState(null);
  const [msgs, setMsgs] = useState({});
  const [online, setOnline] = useState(false);
  const [text, setText] = useState('');
  const [found, setFound] = useState([]);
  const [search, setSearch] = useState('');
  const wsRef = useRef(null);
  const pending = useRef(new Map()); // unacked sends; resent after reconnect (server dedupes by clientMsgId)
  const known = useRef(new Set());
  const cursors = useRef(loadCursors(userId));
  const endRef = useRef(null);

  const setCursor = (c, seq) => {
    cursors.current[c] = Math.max(cursors.current[c] ?? 0, seq);
    try { localStorage.setItem(`cursors:${userId}`, JSON.stringify(cursors.current)); } catch { /* ignore */ }
  };
  const ingest = (m) => setMsgs((s) => ({ ...s, [m.conversationId]: upsert(s[m.conversationId], m) }));

  const resync = async (ws) => {
    const list = await api('/api/conversations', token);
    setConvs(list);
    const cur = {};
    for (const c of list) {
      known.current.add(c.id);
      if (cursors.current[c.id] != null) cur[c.id] = Math.max(0, cursors.current[c.id] - OVERLAP);
      else {
        const hist = await api(`/api/conversations/${c.id}/messages`, token);
        hist.forEach(ingest);
        setCursor(c.id, hist.at(-1)?.seq ?? 0);
      }
    }
    if (ws.readyState === 1 && Object.keys(cur).length) ws.send(JSON.stringify({ type: 'sync', cursors: cur }));
  };

  const handle = (m, ws) => {
    if (m.type === 'message') {
      ingest(m); // cursor only advances via sync/history, so a dropped message can never be skipped
      if (!known.current.has(m.conversationId)) { known.current.add(m.conversationId); resync(ws).catch(console.error); }
    } else if (m.type === 'ack') {
      const p = pending.current.get(m.clientMsgId);
      if (!p) return;
      pending.current.delete(m.clientMsgId);
      ingest({ conversationId: p.conversationId, clientMsgId: m.clientMsgId, seq: m.seq });
    } else if (m.type === 'sync') {
      m.messages.forEach(ingest);
      if (m.messages.length) {
        const last = m.messages.at(-1).seq;
        setCursor(m.conversationId, last);
        if (m.hasMore) ws.send(JSON.stringify({ type: 'sync', cursors: { [m.conversationId]: last } }));
      }
    } else if (m.type === 'error' && m.clientMsgId) {
      const p = pending.current.get(m.clientMsgId);
      if (!p) return;
      pending.current.delete(m.clientMsgId);
      ingest({ conversationId: p.conversationId, clientMsgId: m.clientMsgId, failed: true });
    } else if (m.type === 'reconnect') ws.close();
  };

  useEffect(() => {
    const { exp } = JSON.parse(atob(token.split('.')[1]));
    if (exp * 1000 < Date.now()) { onLogout(); return undefined; }
    let stop = false, attempt = 0, timer;
    const connect = () => {
      const ws = new WebSocket(`${WS}/?token=${token}`);
      wsRef.current = ws;
      ws.onopen = () => {
        attempt = 0;
        setOnline(true);
        resync(ws).catch(console.error);
        pending.current.forEach((p) => ws.send(JSON.stringify(p)));
      };
      ws.onmessage = (e) => handle(JSON.parse(e.data), ws);
      ws.onclose = () => {
        setOnline(false);
        // full-jitter exponential backoff: avoids a reconnect stampede after a node dies
        if (!stop) timer = setTimeout(connect, Math.random() * Math.min(30000, 500 * 2 ** attempt++));
      };
    };
    connect();
    const iv = setInterval(() => { const ws = wsRef.current; if (ws?.readyState === 1) resync(ws).catch(console.error); }, 30000);
    return () => { stop = true; clearTimeout(timer); clearInterval(iv); wsRef.current?.close(); };
  }, [token]);

  useEffect(() => { endRef.current?.scrollIntoView(); }, [msgs, active]);

  const send = () => {
    const body = text.trim();
    if (!body || !active) return;
    const m = { type: 'send', conversationId: active, clientMsgId: crypto.randomUUID(), body };
    pending.current.set(m.clientMsgId, m);
    ingest({ conversationId: active, clientMsgId: m.clientMsgId, senderId: userId, body, pending: true });
    if (wsRef.current?.readyState === 1) wsRef.current.send(JSON.stringify(m));
    setText('');
  };

  const onSearch = async (e) => {
    setSearch(e.target.value);
    setFound(e.target.value.length >= 2 ? await api(`/api/users?q=${encodeURIComponent(e.target.value)}`, token).catch(() => []) : []);
  };
  const startChat = async (u) => {
    const { id } = await api('/api/conversations', token, { userIds: [u.id] });
    known.current.add(id);
    setSearch(''); setFound([]);
    setConvs(await api('/api/conversations', token));
    setActive(id);
  };
  const label = (c) => c.members.filter((m) => m.id !== userId).map((m) => m.username).join(', ') || 'Just you';

  return (
    <div className="app">
      <aside>
        <div className="top"><b>{session.username}</b><span className={online ? 'on' : 'off'}>{online ? 'connected' : 'reconnecting'}</span><button onClick={onLogout}>Log out</button></div>
        <input placeholder="Find a user to message" value={search} onChange={onSearch} />
        {found.map((u) => <div key={u.id} className="item" onClick={() => startChat(u)}>Message {u.username}</div>)}
        {convs.map((c) => <div key={c.id} className={'item' + (c.id === active ? ' sel' : '')} onClick={() => setActive(c.id)}>{label(c)}</div>)}
      </aside>
      <main>
        <div className="msgs">
          {(msgs[active] ?? []).map((m) => (
            <div key={m.clientMsgId} className={'msg' + (m.senderId === userId ? ' me' : '')}>
              {m.body}{m.pending && ' (sending)'}{m.failed && ' (failed)'}
            </div>
          ))}
          <div ref={endRef} />
        </div>
        {active && (
          <div className="bar">
            <input value={text} onChange={(e) => setText(e.target.value)} onKeyDown={(e) => e.key === 'Enter' && send()} placeholder="Write a message" />
            <button onClick={send}>Send</button>
          </div>
        )}
      </main>
    </div>
  );
}

export default function App() {
  const [session, setSession] = useState(null);
  return session ? <Chat session={session} onLogout={() => setSession(null)} /> : <Auth onAuth={setSession} />;
}
