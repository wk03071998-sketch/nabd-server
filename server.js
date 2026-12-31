'use strict';

const http = require('node:http');
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');
const { URL } = require('node:url');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = Number(process.env.PORT || 3000);
const HOST = process.env.HOST || '0.0.0.0';
const DATABASE_URL = (process.env.DATABASE_URL || '').trim();
const DATA_DIR = path.resolve(process.env.DATA_DIR || path.join(__dirname, 'data'));
const DB_FILE = path.join(DATA_DIR, 'nabd_db.json');
const SECRET_FILE = path.join(DATA_DIR, '.jwt_secret');
const MAX_BODY_BYTES = 5 * 1024 * 1024;
const TOKEN_TTL_SEC = 60 * 60 * 24 * 30; // 30 days

const USE_PG = DATABASE_URL.length > 0;
let pgPool = null;
let TOKEN_SECRET = '';

// In-memory state (used directly in JSON mode; kept synced as cache for presence/lookup not relied on in PG mode)
let jsonDb = { users: [], conversations: [], messages: [] };
let savePending = null;

function flushJsonNow() {
  fs.mkdirSync(DATA_DIR, { recursive: true });
  const tmp = DB_FILE + '.tmp';
  fs.writeFileSync(tmp, JSON.stringify(jsonDb, null, 2), 'utf8');
  fs.renameSync(tmp, DB_FILE);
}

function scheduleJsonSave() {
  if (USE_PG || savePending) return;
  savePending = setTimeout(() => {
    savePending = null;
    try {
      flushJsonNow();
    } catch (err) {
      console.error('DB save error:', err.message);
    }
  }, 50);
}

function loadJsonDb() {
  fs.mkdirSync(DATA_DIR, { recursive: true });
  try {
    if (fs.existsSync(DB_FILE)) {
      const parsed = JSON.parse(fs.readFileSync(DB_FILE, 'utf8'));
      return {
        users: Array.isArray(parsed.users) ? parsed.users : [],
        conversations: Array.isArray(parsed.conversations) ? parsed.conversations : [],
        messages: Array.isArray(parsed.messages) ? parsed.messages : [],
      };
    }
  } catch (err) {
    console.error('Failed to read DB file, starting fresh:', err.message);
  }
  return { users: [], conversations: [], messages: [] };
}

function loadLocalSecret() {
  fs.mkdirSync(DATA_DIR, { recursive: true });
  if (process.env.JWT_SECRET && process.env.JWT_SECRET.length >= 16) {
    return process.env.JWT_SECRET;
  }
  if (fs.existsSync(SECRET_FILE)) {
    const existing = fs.readFileSync(SECRET_FILE, 'utf8').trim();
    if (existing.length >= 32) return existing;
  }
  const generated = crypto.randomBytes(32).toString('hex');
  fs.writeFileSync(SECRET_FILE, generated, { mode: 0o600 });
  return generated;
}

// ---------- PostgreSQL init ----------
async function initPostgres() {
  const { Pool } = require('pg');
  const isLocal = /localhost|127\.0\.0\.1/.test(DATABASE_URL);
  const useSsl = process.env.PGSSL === 'false' ? false : !isLocal;
  pgPool = new Pool({
    connectionString: DATABASE_URL,
    ssl: useSsl ? { rejectUnauthorized: false } : false,
    max: 10,
  });

  await pgPool.query(`
    create table if not exists app_meta (
      key text primary key,
      value text not null
    );
    create table if not exists users (
      id text primary key,
      email text not null unique,
      password_hash text not null,
      display_name text not null,
      username text not null unique,
      phone_number text default '',
      hide_contact boolean not null default true,
      screen_shield boolean not null default true,
      pulse_status text not null default 'متصل عبر نَبْض ⚡',
      created_at timestamptz not null default now()
    );
    create unique index if not exists idx_users_phone_nonempty
      on users (phone_number) where phone_number <> '';
    create table if not exists conversations (
      id text primary key,
      is_group boolean not null default false,
      title text,
      vibe_key text not null default 'emerald',
      created_by text references users (id) on delete set null,
      created_at timestamptz not null default now()
    );
    create table if not exists conversation_members (
      conversation_id text not null references conversations (id) on delete cascade,
      user_id text not null references users (id) on delete cascade,
      primary key (conversation_id, user_id)
    );
    create index if not exists idx_cm_user on conversation_members (user_id);
    create table if not exists messages (
      id text primary key,
      conversation_id text not null references conversations (id) on delete cascade,
      sender_id text not null references users (id) on delete cascade,
      sender_name text not null default '',
      msg_type text not null default 'text',
      body text not null default '',
      reply_to_sender text,
      reply_to_text text,
      metadata jsonb not null default '{}'::jsonb,
      created_at timestamptz not null default now()
    );
    create index if not exists idx_messages_conv_time on messages (conversation_id, created_at asc);
  `);

  // Persist JWT secret in Postgres so sessions survive restarts/redeploys forever
  if (process.env.JWT_SECRET && process.env.JWT_SECRET.length >= 16) {
    TOKEN_SECRET = process.env.JWT_SECRET;
  } else {
    const r = await pgPool.query(`select value from app_meta where key = 'jwt_secret'`);
    if (r.rows.length > 0 && r.rows[0].value.length >= 32) {
      TOKEN_SECRET = r.rows[0].value;
    } else {
      TOKEN_SECRET = crypto.randomBytes(32).toString('hex');
      await pgPool.query(
        `insert into app_meta (key, value) values ('jwt_secret', $1) on conflict (key) do nothing`,
        [TOKEN_SECRET]
      );
      const r2 = await pgPool.query(`select value from app_meta where key = 'jwt_secret'`);
      TOKEN_SECRET = r2.rows[0].value;
    }
  }
  console.log('Connected to PostgreSQL (permanent storage enabled)');
}

function rowToUser(r) {
  if (!r) return null;
  return {
    id: r.id,
    email: r.email,
    passwordHash: r.password_hash,
    displayName: r.display_name,
    username: r.username,
    phoneNumber: r.phone_number || '',
    hideContact: r.hide_contact !== false,
    screenShield: r.screen_shield !== false,
    pulseStatus: r.pulse_status || 'متصل عبر نَبْض ⚡',
    createdAt: r.created_at instanceof Date ? r.created_at.toISOString() : String(r.created_at),
  };
}

function rowToMsg(r) {
  return {
    id: r.id,
    conversationId: r.conversation_id,
    senderId: r.sender_id,
    senderName: r.sender_name,
    msgType: r.msg_type,
    body: r.body,
    replyToSender: r.reply_to_sender || null,
    replyToText: r.reply_to_text || null,
    metadata: r.metadata || {},
    createdAt: r.created_at instanceof Date ? r.created_at.toISOString() : String(r.created_at),
  };
}

// ---------- Unified Storage Repository ----------
const repo = {
  async stats() {
    if (USE_PG) {
      const [u, c, m] = await Promise.all([
        pgPool.query('select count(*)::int as n from users'),
        pgPool.query('select count(*)::int as n from conversations'),
        pgPool.query('select count(*)::int as n from messages'),
      ]);
      return { users: u.rows[0].n, conversations: c.rows[0].n, messages: m.rows[0].n };
    }
    return {
      users: jsonDb.users.length,
      conversations: jsonDb.conversations.length,
      messages: jsonDb.messages.length,
    };
  },

  async findUserById(id) {
    if (USE_PG) {
      const r = await pgPool.query('select * from users where id = $1', [id]);
      return rowToUser(r.rows[0]);
    }
    return jsonDb.users.find((u) => u.id === id) || null;
  },

  async findUserByEmail(email) {
    if (USE_PG) {
      const r = await pgPool.query('select * from users where email = $1', [email]);
      return rowToUser(r.rows[0]);
    }
    return jsonDb.users.find((u) => u.email === email) || null;
  },

  async findUserByHandle(handle) {
    if (USE_PG) {
      const r = await pgPool.query('select * from users where username = $1', [handle]);
      return rowToUser(r.rows[0]);
    }
    return jsonDb.users.find((u) => u.username === handle) || null;
  },

  async findUserByPhone(phone) {
    if (!phone) return null;
    if (USE_PG) {
      const r = await pgPool.query('select * from users where phone_number = $1', [phone]);
      return rowToUser(r.rows[0]);
    }
    return jsonDb.users.find((u) => u.phoneNumber === phone) || null;
  },

  async findUserForLogin(identifier) {
    const handle = normalizeHandle(identifier);
    if (USE_PG) {
      const r = await pgPool.query(
        'select * from users where email = $1 or username = $2 or (phone_number <> \'\' and phone_number = $1) limit 1',
        [identifier, handle]
      );
      return rowToUser(r.rows[0]);
    }
    return jsonDb.users.find(
      (u) =>
        u.email === identifier ||
        u.username === handle ||
        (identifier && u.phoneNumber === identifier)
    ) || null;
  },

  async createUser(user) {
    if (USE_PG) {
      await pgPool.query(
        `insert into users (id, email, password_hash, display_name, username, phone_number, hide_contact, screen_shield, pulse_status, created_at)
         values ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)`,
        [
          user.id, user.email, user.passwordHash, user.displayName, user.username,
          user.phoneNumber || '', user.hideContact, user.screenShield, user.pulseStatus, user.createdAt,
        ]
      );
      return user;
    }
    jsonDb.users.push(user);
    flushJsonNow();
    return user;
  },

  async updateUser(user) {
    if (USE_PG) {
      await pgPool.query(
        `update users set display_name=$2, username=$3, phone_number=$4, hide_contact=$5, screen_shield=$6, pulse_status=$7
         where id=$1`,
        [
          user.id, user.displayName, user.username, user.phoneNumber || '',
          user.hideContact, user.screenShield, user.pulseStatus,
        ]
      );
      return user;
    }
    scheduleJsonSave();
    return user;
  },

  async searchUsers(myId, q) {
    if (!q || q.length < 3) return [];
    if (USE_PG) {
      const prefix = `${q}%`;
      const r = await pgPool.query(
        `select * from users where id <> $1 and (username = $2 or username like $3) order by (username = $2) desc, username asc limit 10`,
        [myId, q, prefix]
      );
      return r.rows.map(rowToUser);
    }
    return jsonDb.users
      .filter((u) => u.id !== myId && (u.username === q || u.username.startsWith(q)))
      .sort((a, b) => (a.username === q ? -1 : b.username === q ? 1 : a.username.localeCompare(b.username)))
      .slice(0, 10);
  },

  async getConversationWithMembers(convId) {
    if (USE_PG) {
      const r = await pgPool.query('select * from conversations where id = $1', [convId]);
      if (r.rows.length === 0) return null;
      const c = r.rows[0];
      const mr = await pgPool.query('select user_id from conversation_members where conversation_id = $1', [convId]);
      return {
        id: c.id,
        isGroup: c.is_group,
        title: c.title,
        vibeKey: c.vibe_key || 'emerald',
        members: mr.rows.map((x) => x.user_id),
        createdBy: c.created_by,
        createdAt: c.created_at instanceof Date ? c.created_at.toISOString() : String(c.created_at),
      };
    }
    return jsonDb.conversations.find((c) => c.id === convId) || null;
  },

  async findOrCreateDirectConversation(meId, otherId) {
    if (USE_PG) {
      const existing = await pgPool.query(
        `select c.id from conversations c
         join conversation_members m1 on m1.conversation_id = c.id and m1.user_id = $1
         join conversation_members m2 on m2.conversation_id = c.id and m2.user_id = $2
         where c.is_group = false limit 1`,
        [meId, otherId]
      );
      if (existing.rows.length > 0) {
        return await this.getConversationWithMembers(existing.rows[0].id);
      }
      const id = crypto.randomUUID();
      await pgPool.query(
        `insert into conversations (id, is_group, vibe_key, created_by) values ($1, false, 'emerald', $2)`,
        [id, meId]
      );
      await pgPool.query(
        `insert into conversation_members (conversation_id, user_id) values ($1,$2),($1,$3) on conflict do nothing`,
        [id, meId, otherId]
      );
      return await this.getConversationWithMembers(id);
    }
    let conv = jsonDb.conversations.find(
      (c) => !c.isGroup && c.members.includes(meId) && c.members.includes(otherId)
    );
    if (!conv) {
      conv = {
        id: crypto.randomUUID(),
        isGroup: false,
        title: null,
        vibeKey: 'emerald',
        members: [meId, otherId],
        createdBy: meId,
        createdAt: new Date().toISOString(),
      };
      jsonDb.conversations.push(conv);
      flushJsonNow();
    }
    return conv;
  },

  async createGroupConversation(meId, title, vibeKey, extraMembers) {
    const members = Array.from(new Set([meId, ...extraMembers]));
    const id = crypto.randomUUID();
    const createdAt = new Date().toISOString();
    if (USE_PG) {
      await pgPool.query(
        `insert into conversations (id, is_group, title, vibe_key, created_by, created_at) values ($1, true, $2, $3, $4, $5)`,
        [id, title, vibeKey, meId, createdAt]
      );
      for (const uid of members) {
        await pgPool.query(
          `insert into conversation_members (conversation_id, user_id) values ($1,$2) on conflict do nothing`,
          [id, uid]
        );
      }
      return await this.getConversationWithMembers(id);
    }
    const conv = { id, isGroup: true, title, vibeKey, members, createdBy: meId, createdAt };
    jsonDb.conversations.push(conv);
    flushJsonNow();
    return conv;
  },

  async addMember(convId, userId) {
    if (USE_PG) {
      await pgPool.query(
        `insert into conversation_members (conversation_id, user_id) values ($1,$2) on conflict do nothing`,
        [convId, userId]
      );
      return await this.getConversationWithMembers(convId);
    }
    const conv = jsonDb.conversations.find((c) => c.id === convId);
    if (conv && !conv.members.includes(userId)) {
      conv.members.push(userId);
      flushJsonNow();
    }
    return conv;
  },

  async listConversationsForUser(myId) {
    if (USE_PG) {
      const r = await pgPool.query(
        `select
           c.id,
           c.is_group,
           c.title as group_title,
           c.vibe_key,
           c.created_at,
           peer.id as peer_id,
           peer.display_name as peer_name,
           peer.username as peer_username,
           lm.body as last_body,
           lm.msg_type as last_type,
           lm.created_at as last_at
         from conversation_members me
         join conversations c on c.id = me.conversation_id
         left join lateral (
           select u.id, u.display_name, u.username
           from conversation_members om
           join users u on u.id = om.user_id
           where om.conversation_id = c.id and om.user_id <> $1
           limit 1
         ) peer on true
         left join lateral (
           select m.body, m.msg_type, m.created_at
           from messages m
           where m.conversation_id = c.id
           order by m.created_at desc
           limit 1
         ) lm on true
         where me.user_id = $1
         order by coalesce(lm.created_at, c.created_at) desc`,
        [myId]
      );
      return r.rows.map((x) => ({
        id: x.id,
        is_group: x.is_group,
        title: x.is_group ? (x.group_title || 'مجموعة') : (x.peer_name || 'مستخدم'),
        peer_username: x.is_group ? null : x.peer_username,
        peer_online: x.is_group ? false : isUserOnline(x.peer_id),
        vibe_key: x.vibe_key || 'emerald',
        last_message_body: x.last_body || '',
        last_message_type: x.last_type || 'text',
        last_message_at: (x.last_at || x.created_at) instanceof Date
          ? (x.last_at || x.created_at).toISOString()
          : String(x.last_at || x.created_at),
      }));
    }
    return jsonDb.conversations
      .filter((c) => c.members.includes(myId))
      .map((c) => formatJsonConversation(c, myId))
      .sort((a, b) => String(b.last_message_at).localeCompare(String(a.last_message_at)));
  },

  async listMessages(convId, afterIso) {
    if (USE_PG) {
      const r = afterIso
        ? await pgPool.query(
            `select * from messages where conversation_id = $1 and created_at > $2 order by created_at asc limit 200`,
            [convId, afterIso]
          )
        : await pgPool.query(
            `select * from (
               select * from messages where conversation_id = $1 order by created_at desc limit 200
             ) sub order by created_at asc`,
            [convId]
          );
      return r.rows.map(rowToMsg);
    }
    return jsonDb.messages
      .filter((m) => m.conversationId === convId && (!afterIso || m.createdAt > afterIso))
      .slice(-200);
  },

  async createMessage(msg) {
    if (USE_PG) {
      await pgPool.query(
        `insert into messages (id, conversation_id, sender_id, sender_name, msg_type, body, reply_to_sender, reply_to_text, metadata, created_at)
         values ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)`,
        [
          msg.id, msg.conversationId, msg.senderId, msg.senderName, msg.msgType,
          msg.body, msg.replyToSender, msg.replyToText, JSON.stringify(msg.metadata || {}), msg.createdAt,
        ]
      );
      return msg;
    }
    jsonDb.messages.push(msg);
    scheduleJsonSave();
    return msg;
  },
};

// ---------- Crypto & JWT helpers ----------
function hashPassword(password) {
  const salt = crypto.randomBytes(16).toString('hex');
  const hash = crypto.scryptSync(password, salt, 64).toString('hex');
  return `${salt}:${hash}`;
}

function verifyPassword(password, stored) {
  if (!stored || !stored.includes(':')) return false;
  const [salt, keyHex] = stored.split(':');
  const keyBuf = Buffer.from(keyHex, 'hex');
  const derived = crypto.scryptSync(password, salt, 64);
  if (keyBuf.length !== derived.length) return false;
  return crypto.timingSafeEqual(keyBuf, derived);
}

function base64Url(input) {
  return Buffer.from(input)
    .toString('base64')
    .replace(/=/g, '')
    .replace(/\+/g, '-')
    .replace(/\//g, '_');
}

function signToken(payload) {
  const header = base64Url(JSON.stringify({ alg: 'HS256', typ: 'JWT' }));
  const now = Math.floor(Date.now() / 1000);
  const body = base64Url(JSON.stringify({ ...payload, iat: now, exp: now + TOKEN_TTL_SEC }));
  const sig = crypto
    .createHmac('sha256', TOKEN_SECRET)
    .update(`${header}.${body}`)
    .digest('base64')
    .replace(/=/g, '')
    .replace(/\+/g, '-')
    .replace(/\//g, '_');
  return `${header}.${body}.${sig}`;
}

function verifyToken(token) {
  if (!token || typeof token !== 'string') return null;
  const parts = token.split('.');
  if (parts.length !== 3) return null;
  const [header, body, sig] = parts;
  const expected = crypto
    .createHmac('sha256', TOKEN_SECRET)
    .update(`${header}.${body}`)
    .digest('base64')
    .replace(/=/g, '')
    .replace(/\+/g, '-')
    .replace(/\//g, '_');
  const a = Buffer.from(sig);
  const b = Buffer.from(expected);
  if (a.length !== b.length || !crypto.timingSafeEqual(a, b)) return null;
  try {
    const padded = body.replace(/-/g, '+').replace(/_/g, '/');
    const decoded = JSON.parse(Buffer.from(padded, 'base64').toString('utf8'));
    if (decoded.exp && decoded.exp < Math.floor(Date.now() / 1000)) return null;
    return decoded;
  } catch {
    return null;
  }
}

function normalizeHandle(raw) {
  return String(raw || '')
    .trim()
    .toLowerCase()
    .replace(/^@+/, '')
    .replace(/[^a-z0-9._]/g, '');
}

function publicUser(u) {
  return {
    id: u.id,
    display_name: u.displayName,
    username: u.username,
    pulse_status: u.pulseStatus || 'متصل عبر نَبْض ⚡',
    online: isUserOnline(u.id),
  };
}

function privateUser(u) {
  return {
    id: u.id,
    display_name: u.displayName,
    username: u.username,
    email: u.email,
    phone_number: u.phoneNumber || '',
    hide_contact: u.hideContact !== false,
    screen_shield: u.screenShield !== false,
    pulse_status: u.pulseStatus || 'متصل عبر نَبْض ⚡',
    created_at: u.createdAt,
  };
}

function formatJsonConversation(conv, myUserId) {
  let title = conv.title || 'مجموعة';
  let peerUsername = null;
  let peerOnline = false;
  if (!conv.isGroup) {
    const peerId = conv.members.find((m) => m !== myUserId);
    const peer = jsonDb.users.find((u) => u.id === peerId);
    if (peer) {
      title = peer.displayName;
      peerUsername = peer.username;
      peerOnline = isUserOnline(peer.id);
    } else {
      title = 'مستخدم';
    }
  }
  let lastMsg = null;
  for (let i = jsonDb.messages.length - 1; i >= 0; i--) {
    if (jsonDb.messages[i].conversationId === conv.id) {
      lastMsg = jsonDb.messages[i];
      break;
    }
  }
  return {
    id: conv.id,
    is_group: conv.isGroup,
    title,
    peer_username: peerUsername,
    peer_online: peerOnline,
    vibe_key: conv.vibeKey || 'emerald',
    last_message_body: lastMsg ? lastMsg.body : '',
    last_message_type: lastMsg ? lastMsg.msgType : 'text',
    last_message_at: lastMsg ? lastMsg.createdAt : conv.createdAt,
  };
}

function formatMessage(m) {
  return {
    id: m.id,
    conversation_id: m.conversationId,
    sender_id: m.senderId,
    sender_name: m.senderName,
    msg_type: m.msgType,
    body: m.body,
    reply_to_sender: m.replyToSender || null,
    reply_to_text: m.replyToText || null,
    metadata: m.metadata || {},
    created_at: m.createdAt,
  };
}

// ---------- WebSocket Hub ----------
const socketsByUser = new Map();

function isUserOnline(userId) {
  const set = socketsByUser.get(userId);
  return !!(set && set.size > 0);
}

function sendToUser(userId, payload) {
  const set = socketsByUser.get(userId);
  if (!set || set.size === 0) return;
  const raw = JSON.stringify(payload);
  for (const ws of set) {
    if (ws.readyState === WebSocket.OPEN) {
      try {
        ws.send(raw);
      } catch { /* ignore */ }
    }
  }
}

function broadcastToConversation(conv, payload, excludeUserId) {
  for (const memberId of conv.members) {
    if (excludeUserId && memberId === excludeUserId) continue;
    sendToUser(memberId, payload);
  }
}

// ---------- HTTP Helpers ----------
function setCors(res) {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET,POST,PUT,OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type,Authorization');
}

function sendJson(res, status, data) {
  setCors(res);
  res.writeHead(status, { 'Content-Type': 'application/json; charset=utf-8' });
  res.end(JSON.stringify(data));
}

function readJsonBody(req) {
  return new Promise((resolve, reject) => {
    let size = 0;
    const chunks = [];
    req.on('data', (chunk) => {
      size += chunk.length;
      if (size > MAX_BODY_BYTES) {
        reject(new Error('Body too large'));
        req.destroy();
        return;
      }
      chunks.push(chunk);
    });
    req.on('end', () => {
      const raw = Buffer.concat(chunks).toString('utf8').trim();
      if (!raw) return resolve({});
      try {
        resolve(JSON.parse(raw));
      } catch {
        reject(new Error('Invalid JSON'));
      }
    });
    req.on('error', reject);
  });
}

async function getAuthUser(req) {
  const auth = req.headers.authorization || '';
  if (!auth.startsWith('Bearer ')) return null;
  const decoded = verifyToken(auth.slice(7).trim());
  if (!decoded || !decoded.sub) return null;
  return await repo.findUserById(decoded.sub);
}

// ---------- Server ----------
const server = http.createServer(async (req, res) => {
  setCors(res);
  if (req.method === 'OPTIONS') {
    res.writeHead(204);
    res.end();
    return;
  }

  let parsedUrl;
  try {
    parsedUrl = new URL(req.url || '/', `http://${req.headers.host || 'localhost'}`);
  } catch {
    return sendJson(res, 400, { error: 'Bad URL' });
  }
  const pathname = parsedUrl.pathname.replace(/\/+$/, '') || '/';

  try {
    if (req.method === 'GET' && pathname === '/') {
      const st = await repo.stats();
      const storageLabel = USE_PG ? 'تخزين دائم (PostgreSQL) ✅' : 'تخزين محلي (JSON File)';
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
      res.end(`<!DOCTYPE html><html lang="ar" dir="rtl"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>سيرفر نَبْض</title>
<style>body{margin:0;min-height:100vh;display:flex;align-items:center;justify-content:center;background:#090D10;color:#F2F6F5;font-family:system-ui,sans-serif;padding:24px}
.card{max-width:440px;width:100%;background:#12181D;border:1px solid #222D35;border-radius:24px;padding:28px;text-align:center}
.dot{display:inline-block;width:10px;height:10px;border-radius:99px;background:#10B981;margin-left:6px}
h1{margin:0 0 8px;font-size:24px}p{color:#8FA0A8;font-size:14px;line-height:1.6}
.badge{display:inline-block;margin-top:8px;padding:6px 12px;border-radius:999px;background:rgba(16,185,129,.14);color:#10B981;font-size:12px;font-weight:700}</style></head>
<body><div class="card"><h1><span class="dot"></span>سيرفر نَبْض يعمل</h1>
<div class="badge">${storageLabel}</div>
<p>خادم الدردشة الفورية الخاص بك (بدون Supabase) جاهز لاستقبال اتصالات تطبيق Android عبر REST و WebSocket.</p>
<p style="font-size:12px">المستخدمون: ${st.users} • المحادثات: ${st.conversations} • الرسائل: ${st.messages} • متصلون الآن: ${socketsByUser.size}</p></div></body></html>`);
      return;
    }

    if (req.method === 'GET' && pathname === '/health') {
      const st = await repo.stats();
      return sendJson(res, 200, {
        ok: true,
        service: 'nabd-server',
        storage: USE_PG ? 'postgres' : 'json',
        users: st.users,
        conversations: st.conversations,
        messages: st.messages,
        online: socketsByUser.size,
      });
    }

    // POST /api/auth/signup
    if (req.method === 'POST' && pathname === '/api/auth/signup') {
      const body = await readJsonBody(req);
      const email = String(body.email || '').trim().toLowerCase();
      const password = String(body.password || '');
      const displayName = String(body.display_name || '').trim();
      const phone = String(body.phone_number || '').trim();
      let username = normalizeHandle(body.username);

      if (!email || !email.includes('@')) {
        return sendJson(res, 400, { error: 'الرجاء إدخال بريد إلكتروني صحيح.' });
      }
      if (password.length < 6) {
        return sendJson(res, 400, { error: 'كلمة المرور يجب أن تكون 6 أحرف على الأقل.' });
      }
      if (displayName.length < 1) {
        return sendJson(res, 400, { error: 'الرجاء إدخال الاسم الظاهر.' });
      }
      if (username.length < 3) {
        username = 'u_' + crypto.randomBytes(4).toString('hex');
      }

      if (await repo.findUserByEmail(email)) {
        return sendJson(res, 409, { error: 'هذا البريد الإلكتروني مسجّل مسبقاً.' });
      }
      if (await repo.findUserByHandle(username)) {
        return sendJson(res, 409, { error: 'اسم المستخدم @' + username + ' محجوز، جرّب اسماً آخر.' });
      }
      if (phone && (await repo.findUserByPhone(phone))) {
        return sendJson(res, 409, { error: 'رقم الهاتف هذا مربوط بحساب آخر.' });
      }

      const user = {
        id: crypto.randomUUID(),
        email,
        passwordHash: hashPassword(password),
        displayName,
        username,
        phoneNumber: phone,
        hideContact: body.hide_contact !== false,
        screenShield: body.screen_shield !== false,
        pulseStatus: String(body.pulse_status || 'متصل عبر نَبْض ⚡').trim(),
        createdAt: new Date().toISOString(),
      };
      await repo.createUser(user);

      const token = signToken({ sub: user.id });
      return sendJson(res, 201, { token, user: privateUser(user) });
    }

    // POST /api/auth/login
    if (req.method === 'POST' && pathname === '/api/auth/login') {
      const body = await readJsonBody(req);
      const identifier = String(body.email || body.identifier || '').trim().toLowerCase();
      const password = String(body.password || '');
      const user = await repo.findUserForLogin(identifier);
      if (!user || !verifyPassword(password, user.passwordHash)) {
        return sendJson(res, 401, { error: 'بيانات الدخول غير صحيحة.' });
      }
      const token = signToken({ sub: user.id });
      return sendJson(res, 200, { token, user: privateUser(user) });
    }

    // Protected routes
    const me = await getAuthUser(req);
    if (!me) {
      return sendJson(res, 401, { error: 'يرجى تسجيل الدخول أولاً.' });
    }

    if (req.method === 'GET' && pathname === '/api/me') {
      return sendJson(res, 200, { user: privateUser(me) });
    }

    if (req.method === 'PUT' && pathname === '/api/me') {
      const body = await readJsonBody(req);
      if (body.display_name !== undefined && String(body.display_name).trim().length >= 1) {
        me.displayName = String(body.display_name).trim();
      }
      if (body.username !== undefined) {
        const nextHandle = normalizeHandle(body.username);
        if (nextHandle.length >= 3) {
          const taken = await repo.findUserByHandle(nextHandle);
          if (taken && taken.id !== me.id) return sendJson(res, 409, { error: 'اسم المستخدم محجوز.' });
          me.username = nextHandle;
        }
      }
      if (body.phone_number !== undefined) {
        const nextPhone = String(body.phone_number).trim();
        if (nextPhone) {
          const taken = await repo.findUserByPhone(nextPhone);
          if (taken && taken.id !== me.id) return sendJson(res, 409, { error: 'رقم الهاتف مربوط بحساب آخر.' });
        }
        me.phoneNumber = nextPhone;
      }
      if (body.hide_contact !== undefined) me.hideContact = !!body.hide_contact;
      if (body.screen_shield !== undefined) me.screenShield = !!body.screen_shield;
      if (body.pulse_status !== undefined) me.pulseStatus = String(body.pulse_status).trim();
      await repo.updateUser(me);
      return sendJson(res, 200, { user: privateUser(me) });
    }

    if (req.method === 'GET' && pathname === '/api/users') {
      const q = (parsedUrl.searchParams.get('q') || '').trim().toLowerCase().replace(/^@+/, '');
      const users = await repo.searchUsers(me.id, q);
      return sendJson(res, 200, { users: users.map(publicUser) });
    }

    if (req.method === 'GET' && pathname === '/api/conversations') {
      const conversations = await repo.listConversationsForUser(me.id);
      return sendJson(res, 200, { conversations });
    }

    if (req.method === 'POST' && pathname === '/api/conversations/direct') {
      const body = await readJsonBody(req);
      const otherId = String(body.other_user_id || '').trim();
      const other = await repo.findUserById(otherId);
      if (!other || other.id === me.id) {
        return sendJson(res, 400, { error: 'المستخدم غير موجود.' });
      }
      const conv = await repo.findOrCreateDirectConversation(me.id, other.id);
      const formatted = {
        id: conv.id,
        is_group: false,
        title: other.displayName,
        peer_username: other.username,
        peer_online: isUserOnline(other.id),
        vibe_key: conv.vibeKey || 'emerald',
        last_message_body: '',
        last_message_type: 'text',
        last_message_at: conv.createdAt,
      };
      return sendJson(res, 200, { conversation: formatted });
    }

    if (req.method === 'POST' && pathname === '/api/conversations/group') {
      const body = await readJsonBody(req);
      const title = String(body.title || '').trim();
      if (!title) return sendJson(res, 400, { error: 'أدخل اسم المجموعة.' });
      const extraMembers = [];
      if (Array.isArray(body.member_ids)) {
        for (const id of body.member_ids) {
          if (await repo.findUserById(id)) extraMembers.push(id);
        }
      }
      const conv = await repo.createGroupConversation(
        me.id,
        title,
        String(body.vibe_key || 'ocean'),
        extraMembers
      );
      return sendJson(res, 201, {
        conversation: {
          id: conv.id,
          is_group: true,
          title: conv.title,
          peer_username: null,
          peer_online: false,
          vibe_key: conv.vibeKey,
          last_message_body: '',
          last_message_type: 'text',
          last_message_at: conv.createdAt,
        },
      });
    }

    const addMemberMatch = pathname.match(/^\/api\/conversations\/([^/]+)\/members$/);
    if (req.method === 'POST' && addMemberMatch) {
      const conv = await repo.getConversationWithMembers(addMemberMatch[1]);
      if (!conv || !conv.members.includes(me.id) || !conv.isGroup) {
        return sendJson(res, 404, { error: 'المجموعة غير موجودة.' });
      }
      const body = await readJsonBody(req);
      const handle = normalizeHandle(body.username);
      const target = body.user_id
        ? await repo.findUserById(body.user_id)
        : (handle ? await repo.findUserByHandle(handle) : null);
      if (!target) return sendJson(res, 404, { error: 'المستخدم غير موجود.' });
      const updated = await repo.addMember(conv.id, target.id);
      convMembersCache.delete(conv.id);
      return sendJson(res, 200, { conversation: { id: updated.id, members: updated.members.length } });
    }

    const msgMatch = pathname.match(/^\/api\/conversations\/([^/]+)\/messages$/);
    if (msgMatch && req.method === 'GET') {
      const convId = msgMatch[1];
      const conv = await repo.getConversationWithMembers(convId);
      if (!conv || !conv.members.includes(me.id)) {
        return sendJson(res, 403, { error: 'غير مصرح لك بالوصول لهذه المحادثة.' });
      }
      const after = parsedUrl.searchParams.get('after') || '';
      const msgs = await repo.listMessages(convId, after || null);
      return sendJson(res, 200, { messages: msgs.map(formatMessage) });
    }

    if (msgMatch && req.method === 'POST') {
      const convId = msgMatch[1];
      const conv = await repo.getConversationWithMembers(convId);
      if (!conv || !conv.members.includes(me.id)) {
        return sendJson(res, 403, { error: 'غير مصرح لك بالإرسال في هذه المحادثة.' });
      }
      const body = await readJsonBody(req);
      const allowedTypes = ['text', 'poll', 'file', 'voice'];
      const msgType = allowedTypes.includes(body.msg_type) ? body.msg_type : 'text';
      const msg = {
        id: crypto.randomUUID(),
        conversationId: convId,
        senderId: me.id,
        senderName: me.displayName,
        msgType,
        body: String(body.body || '').slice(0, 4000),
        replyToSender: body.reply_to_sender ? String(body.reply_to_sender) : null,
        replyToText: body.reply_to_text ? String(body.reply_to_text) : null,
        metadata: body.metadata && typeof body.metadata === 'object' ? body.metadata : {},
        createdAt: new Date().toISOString(),
      };
      await repo.createMessage(msg);

      const dto = formatMessage(msg);
      broadcastToConversation(conv, {
        type: 'message',
        conversation_id: convId,
        message: dto,
      });
      return sendJson(res, 201, { message: dto });
    }

    return sendJson(res, 404, { error: 'Endpoint not found' });
  } catch (err) {
    console.error('Request error:', err.message);
    return sendJson(res, 400, { error: err.message || 'Bad Request' });
  }
});

// ---------- WebSocket Server ----------
const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 512 * 1024 });
const convMembersCache = new Map(); // convId -> { members: string[], expiresAt: number }

async function getCachedMembers(convId) {
  const now = Date.now();
  const hit = convMembersCache.get(convId);
  if (hit && hit.expiresAt > now) return hit.members;
  const conv = await repo.getConversationWithMembers(convId);
  if (!conv) return null;
  convMembersCache.set(convId, { members: conv.members, expiresAt: now + 60000 });
  return conv.members;
}

wss.on('connection', async (ws, req) => {
  let token = '';
  try {
    const u = new URL(req.url || '/ws', 'http://localhost');
    token = u.searchParams.get('token') || '';
  } catch {
    token = '';
  }
  const decoded = verifyToken(token);
  const user = decoded && decoded.sub ? await repo.findUserById(decoded.sub) : null;
  if (!user) {
    ws.close(4001, 'Unauthorized');
    return;
  }

  ws.isAlive = true;
  ws.userId = user.id;
  if (!socketsByUser.has(user.id)) socketsByUser.set(user.id, new Set());
  socketsByUser.get(user.id).add(ws);

  ws.send(JSON.stringify({ type: 'welcome', user_id: user.id }));

  ws.on('pong', () => {
    ws.isAlive = true;
  });

  ws.on('message', async (raw) => {
    try {
      const data = JSON.parse(raw.toString('utf8'));
      const t = data.type;
      if (t === 'ping') {
        ws.send(JSON.stringify({ type: 'pong' }));
        return;
      }
      const convId = data.conversation_id;
      if (!convId) return;

      const members = await getCachedMembers(convId);
      if (!members || !members.includes(user.id)) return;

      if (t === 'typing') {
        broadcastToConversation(
          { members },
          {
            type: 'typing',
            conversation_id: convId,
            user_id: user.id,
            display_name: user.displayName,
          },
          user.id
        );
      } else if (t === 'call_invite') {
        const others = members.filter((id) => id !== user.id);
        const anyOnline = others.some((id) => isUserOnline(id));
        if (!anyOnline) {
          ws.send(JSON.stringify({
            type: 'call_unavailable',
            conversation_id: convId,
            call_id: data.call_id,
          }));
          return;
        }
        broadcastToConversation(
          { members },
          {
            type: 'call_incoming',
            conversation_id: convId,
            call_id: data.call_id,
            from_user_id: user.id,
            from_name: user.displayName,
            from_username: user.username,
          },
          user.id
        );
      } else if (t === 'call_accept' || t === 'call_reject' || t === 'call_end') {
        broadcastToConversation(
          { members },
          {
            type: t,
            conversation_id: convId,
            call_id: data.call_id,
            from_user_id: user.id,
          },
          user.id
        );
      } else if (t === 'call_audio' && typeof data.data === 'string' && data.data.length <= 120000) {
        broadcastToConversation(
          { members },
          {
            type: 'call_audio',
            conversation_id: convId,
            call_id: data.call_id,
            from_user_id: user.id,
            data: data.data,
          },
          user.id
        );
      }
    } catch { /* ignore */ }
  });

  ws.on('close', () => {
    const set = socketsByUser.get(user.id);
    if (set) {
      set.delete(ws);
      if (set.size === 0) socketsByUser.delete(user.id);
    }
  });
});

const pingTimer = setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) {
      ws.terminate();
      continue;
    }
    ws.isAlive = false;
    try { ws.ping(); } catch { /* ignore */ }
  }
}, 25000);

wss.on('close', () => clearInterval(pingTimer));

process.on('SIGINT', () => {
  if (!USE_PG) { try { flushJsonNow(); } catch {} }
  process.exit(0);
});
process.on('SIGTERM', () => {
  if (!USE_PG) { try { flushJsonNow(); } catch {} }
  process.exit(0);
});

async function boot() {
  if (USE_PG) {
    await initPostgres();
  } else {
    jsonDb = loadJsonDb();
    TOKEN_SECRET = loadLocalSecret();
    console.log(`Using local JSON storage at ${DB_FILE}`);
  }
  server.listen(PORT, HOST, () => {
    console.log(`NABD Server listening on http://${HOST}:${PORT} (WS at /ws) [storage=${USE_PG ? 'postgres' : 'json'}]`);
  });
}

boot().catch((err) => {
  console.error('Fatal boot error:', err);
  process.exit(1);
});
