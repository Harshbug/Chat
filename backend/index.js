import 'dotenv/config';
import http from 'http';
import express from 'express';
import mongoose from 'mongoose';
import jwt from 'jsonwebtoken';
import { WebSocketServer } from 'ws';
import { authRouter } from './auth.js';
import { handleSend } from './handleSend.js';

const app = express();
app.use(express.json({ limit: '10kb' }));
app.use('/auth', authRouter);

const server = http.createServer(app);
const wss = new WebSocketServer({ noServer: true, maxPayload: 16 * 1024 });
export const connections = new Map(); 