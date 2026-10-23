import {Router} from 'express';
import bcrypt from 'bcryptjs';
import jwt from 'jsonwebtoken'
import {User} from './models.js'

export const authRouter=Router()

const sign=(u)=> jwt.sign({sub:u.id},process.env.JWT_SECRET,{expiresIn:'1h'});

authRouter.post('/register', async (req, res) => {
  const { username, password } = req.body ?? {};
  if (typeof username !== 'string' || typeof password !== 'string' || username.length < 3 || password.length < 8) {
    return res.status(400).json({ error: 'invalid input' });
  }
  try {
    const user = await User.create({ username, passwordHash: await bcrypt.hash(password, 10) });
    res.json({ token: sign(user), userId: user.id });
  } catch (e) {
    if (e.code === 11000) return res.status(409).json({ error: 'username already taken' });
    res.status(500).json({ error: 'server error' });
  }
});

authRouter.post('/login', async (req, res) => {
  const { username, password } = req.body ?? {};
  const user = typeof username === 'string' && await User.findOne({ username });
  if (!user || typeof password !== 'string' || !(await bcrypt.compare(password, user.passwordHash))) {
    return res.status(401).json({ error: 'bad credentials' });
  }
  res.json({ token: sign(user), userId: user.id });
});