import Redis from 'ioredis';

export const redis = new Redis(process.env.REDIS_URL);
export const sub = new Redis(process.env.REDIS_URL); // a subscribed connection can't run normal commands

export const publishToUser = (userId, obj) =>
  redis.publish(`user:${userId}`, JSON.stringify(obj));