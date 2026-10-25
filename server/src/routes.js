import { Router } from 'express';
import jwt from 'jsonwebtoken';
import mongoose from 'mongoose';
import { Conversation, Message, User } from './models.js';
import { getMembers } from './members.js';
import { toWire } from './sync.js';

export const apiRouter = Router();
const h = (fn) => (req, res, next) => fn(req, res, next).catch(next);

apiRouter.use((req, res, next) => {
  try {
    const token = (req.headers.authorization ?? '').replace(/^Bearer /, '');
    req.userId = jwt.verify(token, process.env.JWT_SECRET).sub;
    next();
  } catch {
    res.status(401).json({ error: 'unauthorized' });
  }
});

apiRouter.get('/users', h(async (req, res) => {
  const q = String(req.query.q ?? '').slice(0, 30);
  if (q.length < 2) return res.json([]);
  const safe = q.replace(/[.*+?^${}()|[\]\\]/g, '\\$&'); // escape regex input
  const users = await User.find({ username: new RegExp('^' + safe), _id: { $ne: req.userId } }, 'username')
    .limit(10).lean();
  res.json(users.map((u) => ({ id: String(u._id), username: u.username })));
  // console.log(users)
}));

apiRouter.post('/conversations', h(async (req, res) => {
  const extra = Array.isArray(req.body?.userIds) ? req.body.userIds : [];
  const ids = [...new Set([req.userId, ...extra].map(String))];
  if (ids.length < 2 || ids.length > 50 || !ids.every((i) => mongoose.isValidObjectId(i))) {
    return res.status(400).json({ error: 'need 2-50 valid user ids' });
  }
  if ((await User.countDocuments({ _id: { $in: ids } })) !== ids.length) {
    return res.status(400).json({ error: 'unknown user' });
  }
  if (ids.length === 2) { // 1:1 chats are unique per pair (small race window, see docs)
    const existing = await Conversation.findOne({ members: { $all: ids, $size: 2 } });
    if (existing) return res.json({ id: existing.id });
  }
  const conv = await Conversation.create({ members: ids });
  res.json({ id: conv.id });
}));

apiRouter.get('/conversations', h(async (req, res) => {
  const convs = await Conversation.find({ members: req.userId }).populate('members', 'username').lean();
  res.json(convs.map((c) => ({
    id: String(c._id),
    members: c.members.map((m) => ({ id: String(m._id), username: m.username })),
  })));
}));

// cursor pagination by seq (offsets break when new messages arrive)
apiRouter.get('/conversations/:id/messages', h(async (req, res) => {
  const { id } = req.params;
  if (!mongoose.isValidObjectId(id)) return res.status(400).json({ error: 'bad id' });
  const members = await getMembers(id);
  if (!members?.includes(req.userId)) return res.status(403).json({ error: 'forbidden' });
  const filter = { conversationId: id };
  if (req.query.before !== undefined) {
    const before = Number(req.query.before);
    if (!Number.isFinite(before)) return res.status(400).json({ error: 'bad cursor' });
    filter.seq = { $lt: before };
  }
  const limit = Math.min(Number(req.query.limit) || 50, 100);
  const rows = await Message.find(filter).sort({ seq: -1 }).limit(limit).lean();
  res.json(rows.reverse().map(toWire));
}));
