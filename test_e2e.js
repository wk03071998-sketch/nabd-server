'use strict';

const assert = require('node:assert/strict');
const { spawn } = require('node:child_process');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { WebSocket } = require('ws');

const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'nabd-test-'));
const PORT = 4321;
const BASE = `http://127.0.0.1:${PORT}`;
const WS_BASE = `ws://127.0.0.1:${PORT}/ws`;

async function req(method, url, body, token) {
  const res = await fetch(BASE + url, {
    method,
    headers: {
      'Content-Type': 'application/json',
      ...(token ? { Authorization: `Bearer ${token}` } : {}),
    },
    body: body ? JSON.stringify(body) : undefined,
  });
  const data = await res.json();
  return { status: res.status, data };
}

function waitForLine(proc, match) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('Server start timeout')), 5000);
    proc.stdout.on('data', (chunk) => {
      if (chunk.toString().includes(match)) {
        clearTimeout(timer);
        resolve();
      }
    });
    proc.stderr.on('data', (chunk) => process.stderr.write(chunk));
  });
}

(async () => {
  const proc = spawn(process.execPath, ['server.js'], {
    cwd: __dirname,
    env: { ...process.env, PORT: String(PORT), DATA_DIR: tmpDir },
  });

  try {
    await waitForLine(proc, 'NABD Server listening');

    // 1. Health check
    const health = await req('GET', '/health');
    assert.equal(health.status, 200);
    assert.equal(health.data.ok, true);

    // 2. Register User A & User B (Email + Phone + @username)
    const a = await req('POST', '/api/auth/signup', {
      email: 'alice@nabd.test',
      password: 'password123',
      display_name: 'أليس',
      username: 'alice.dev',
      phone_number: '+970591111111',
      hide_contact: true,
    });
    assert.equal(a.status, 201);
    assert.ok(a.data.token);

    const b = await req('POST', '/api/auth/signup', {
      email: 'bob@nabd.test',
      password: 'password456',
      display_name: 'بوب',
      username: 'bob_chat',
      phone_number: '+970592222222',
      hide_contact: true,
    });
    assert.equal(b.status, 201);
    assert.ok(b.data.token);

    // 3. Unauthenticated request rejected
    const unauth = await req('GET', '/api/conversations');
    assert.equal(unauth.status, 401);

    // 4. Privacy check: Alice searches Bob and MUST NOT see email or phone
    const search = await req('GET', '/api/users?q=bob', null, a.data.token);
    assert.equal(search.status, 200);
    assert.equal(search.data.users.length, 1);
    assert.equal(search.data.users[0].username, 'bob_chat');
    assert.equal(search.data.users[0].email, undefined);
    assert.equal(search.data.users[0].phone_number, undefined);

    // 5. Alice creates direct conversation with Bob
    const dm = await req('POST', '/api/conversations/direct', { other_user_id: b.data.user.id }, a.data.token);
    assert.equal(dm.status, 200);
    const convId = dm.data.conversation.id;
    assert.ok(convId);

    // 6. Connect Bob's WebSocket and wait for welcome
    const bobWs = new WebSocket(`${WS_BASE}?token=${encodeURIComponent(b.data.token)}`);
    const received = [];
    await new Promise((resolve, reject) => {
      bobWs.on('message', (raw) => {
        const msg = JSON.parse(raw.toString());
        if (msg.type === 'welcome') resolve();
        else received.push(msg);
      });
      bobWs.on('error', reject);
    });

    // 7. Alice sends a REAL message; assert Bob receives it over WebSocket instantly!
    const sendA = await req(
      'POST',
      `/api/conversations/${convId}/messages`,
      { msg_type: 'text', body: 'مرحبا بوب! كيفك؟' },
      a.data.token
    );
    assert.equal(sendA.status, 201);

    await new Promise((resolve, reject) => {
      const start = Date.now();
      const iv = setInterval(() => {
        if (received.some((m) => m.type === 'message' && m.message.body === 'مرحبا بوب! كيفك؟')) {
          clearInterval(iv);
          resolve();
        } else if (Date.now() - start > 3000) {
          clearInterval(iv);
          reject(new Error('Did not receive WebSocket message in time'));
        }
      }, 30);
    });

    // 8. Bob reads history and replies
    const hist = await req('GET', `/api/conversations/${convId}/messages`, null, b.data.token);
    assert.equal(hist.status, 200);
    assert.equal(hist.data.messages.length, 1);
    assert.equal(hist.data.messages[0].body, 'مرحبا بوب! كيفك؟');

    const sendB = await req(
      'POST',
      `/api/conversations/${convId}/messages`,
      { msg_type: 'text', body: 'الحمد لله تمام يا أليس!' },
      b.data.token
    );
    assert.equal(sendB.status, 201);

    // 9. Alice checks conversation list sees latest message
    const convs = await req('GET', '/api/conversations', null, a.data.token);
    assert.equal(convs.status, 200);
    assert.equal(convs.data.conversations[0].last_message_body, 'الحمد لله تمام يا أليس!');

    bobWs.close();
    console.log('ALL E2E TESTS PASSED! (Auth, Privacy, DM, Realtime WebSocket, History)');
  } finally {
    proc.kill('SIGTERM');
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
})().catch((err) => {
  console.error('E2E TEST FAILED:', err);
  process.exit(1);
});
