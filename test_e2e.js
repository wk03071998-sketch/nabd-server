'use strict';

const assert = require('node:assert/strict');
const { spawn } = require('node:child_process');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { WebSocket } = require('ws');

const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'nabd-test-'));
const PORT = 4322;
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

    const health = await req('GET', '/health');
    assert.equal(health.status, 200);
    assert.equal(health.data.ok, true);

    const a = await req('POST', '/api/auth/signup', {
      email: 'alice@nabd.test',
      password: 'password123',
      display_name: 'أليس',
      username: 'alice.dev',
      phone_number: '+970591111111',
      hide_contact: true,
    });
    assert.equal(a.status, 201);

    const b = await req('POST', '/api/auth/signup', {
      email: 'bob@nabd.test',
      password: 'password456',
      display_name: 'بوب',
      username: 'bob_chat',
      phone_number: '+970592222222',
      hide_contact: true,
    });
    assert.equal(b.status, 201);

    // Privacy check 1: Empty & short queries MUST return []
    const emptySearch = await req('GET', '/api/users?q=', null, a.data.token);
    assert.equal(emptySearch.status, 200);
    assert.equal(emptySearch.data.users.length, 0);

    const shortSearch = await req('GET', '/api/users?q=bo', null, a.data.token);
    assert.equal(shortSearch.status, 200);
    assert.equal(shortSearch.data.users.length, 0);

    // Privacy check 2: Searching by display name only MUST NOT leak users
    const byName = await req('GET', '/api/users?q=بوب', null, a.data.token);
    assert.equal(byName.status, 200);
    assert.equal(byName.data.users.length, 0);

    // Privacy check 3: Prefix/exact @username finds Bob WITHOUT email/phone
    const search = await req('GET', '/api/users?q=bob_chat', null, a.data.token);
    assert.equal(search.status, 200);
    assert.equal(search.data.users.length, 1);
    assert.equal(search.data.users[0].username, 'bob_chat');
    assert.equal(search.data.users[0].email, undefined);
    assert.equal(search.data.users[0].phone_number, undefined);

    // Direct conversation
    const dm = await req('POST', '/api/conversations/direct', { other_user_id: b.data.user.id }, a.data.token);
    const convId = dm.data.conversation.id;

    // Connect both WebSockets
    const aliceWs = new WebSocket(`${WS_BASE}?token=${encodeURIComponent(a.data.token)}`);
    const bobWs = new WebSocket(`${WS_BASE}?token=${encodeURIComponent(b.data.token)}`);
    const aliceEvents = [];
    const bobEvents = [];

    await Promise.all([
      new Promise((resolve, reject) => {
        aliceWs.on('message', (raw) => {
          const msg = JSON.parse(raw.toString());
          if (msg.type === 'welcome') resolve();
          else aliceEvents.push(msg);
        });
        aliceWs.on('error', reject);
      }),
      new Promise((resolve, reject) => {
        bobWs.on('message', (raw) => {
          const msg = JSON.parse(raw.toString());
          if (msg.type === 'welcome') resolve();
          else bobEvents.push(msg);
        });
        bobWs.on('error', reject);
      }),
    ]);

    // Real voice message with base64 audio payload
    const fakeAudio = Buffer.from('FAKE_AAC_AUDIO_BYTES_FOR_TEST').toString('base64');
    const voiceSend = await req(
      'POST',
      `/api/conversations/${convId}/messages`,
      {
        msg_type: 'voice',
        body: 'رسالة صوتية',
        metadata: { duration: '0:04', audio_b64: fakeAudio, mime: 'audio/mp4' },
      },
      a.data.token
    );
    assert.equal(voiceSend.status, 201);
    assert.equal(voiceSend.data.message.metadata.audio_b64, fakeAudio);

    // Voice call signaling + audio frame relay
    aliceWs.send(JSON.stringify({ type: 'call_invite', conversation_id: convId, call_id: 'call-1' }));
    await new Promise((resolve, reject) => {
      const start = Date.now();
      const iv = setInterval(() => {
        if (bobEvents.some((m) => m.type === 'call_incoming' && m.call_id === 'call-1')) {
          clearInterval(iv);
          resolve();
        } else if (Date.now() - start > 3000) {
          clearInterval(iv);
          reject(new Error('Bob did not receive call_incoming'));
        }
      }, 25);
    });

    bobWs.send(JSON.stringify({ type: 'call_accept', conversation_id: convId, call_id: 'call-1' }));
    aliceWs.send(JSON.stringify({ type: 'call_audio', conversation_id: convId, call_id: 'call-1', data: 'AQIDBA==' }));
    await new Promise((resolve, reject) => {
      const start = Date.now();
      const iv = setInterval(() => {
        const gotAccept = aliceEvents.some((m) => m.type === 'call_accept' && m.call_id === 'call-1');
        const gotAudio = bobEvents.some((m) => m.type === 'call_audio' && m.data === 'AQIDBA==');
        if (gotAccept && gotAudio) {
          clearInterval(iv);
          resolve();
        } else if (Date.now() - start > 3000) {
          clearInterval(iv);
          reject(new Error('Call accept/audio relay failed'));
        }
      }, 25);
    });

    aliceWs.close();
    bobWs.close();
    console.log('ALL E2E TESTS PASSED! (Privacy Search, Voice Audio Payload, Call Signaling & Relay)');
  } finally {
    proc.kill('SIGTERM');
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
})().catch((err) => {
  console.error('E2E TEST FAILED:', err);
  process.exit(1);
});
