import { Conversation } from './models.js';
import { redis } from './redis.js';

//fetches conversation from mongoDB
export async function getMembers(conversationId) {
  const key = `members:${conversationId}`;
  const cached = await redis.smembers(key);
  if (cached.length) return cached;
  const conv = await Conversation.findById(conversationId, 'members').lean();
  if (!conv) return null;
  const ids = conv.members.map(String);
  await redis.sadd(key, ...ids);
  await redis.expire(key, 300);
  return ids;
}

export const invalidateMembers = (conversationId) => redis.del(`members:${conversationId}`);