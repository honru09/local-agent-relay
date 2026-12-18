'use strict';
// Relay for the local resident agent. Zero dependencies (Node >= 18).
//
// Agent side (Windows B, outbound only):
//   GET  /jobs/next?agent=<id>[&waitMs=20000]  -> 200 job | 204
//   POST /jobs/:id/result                      -> store result, mark done
//   POST /heartbeat                            -> store liveness
// Muse side (same bearer token):
//   POST /jobs                                 -> enqueue (idempotencyKey unique)
//   GET  /jobs/:id                             -> job + status + result
//   GET  /status                               -> heartbeat + queue counts
//   GET  /health                               -> unauthenticated liveness only
//
// Delivery is at-least-once with a lease: a delivered job stays in_flight
// until its result arrives or the lease expires, then it is redelivered.
// The agent's own idempotency store turns a redelivery into the stored
// result instead of a re-send, so the pair is effectively-once for sends.
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const TOKEN = process.env.RELAY_TOKEN || '';
const PORT = Number(process.env.RELAY_PORT || process.env.PORT || 8787);
const TAILNET_ONLY = process.env.RELAY_TAILNET_ONLY === '1';
const DATA_FILE = process.env.RELAY_DATA_FILE || path.join(__dirname, 'relay-data.json');
const LEASE_MS = Number(process.env.RELAY_LEASE_MS || 10 * 60 * 1000);
const MAX_BODY = 1024 * 1024;
const JOB_TYPES = new Set([
  'discord_dm_read', 'discord_dm_send',
  'reddit_read', 'reddit_send',
  'crowdworks_read', 'generic_open_read'
]);

if (!TAILNET_ONLY && (TOKEN.length < 24 || TOKEN.includes('REPLACE'))) {
  console.error('RELAY_TOKEN must be set to a real secret of at least 24 chars; refusing to start.');
  process.exit(1);
}

// ---- state -------------------------------------------------------------
let state = { jobs: [], heartbeats: {} };
if (fs.existsSync(DATA_FILE)) {
  state = JSON.parse(fs.readFileSync(DATA_FILE, 'utf8'));
}
function save() {
  const tmp = DATA_FILE + '.tmp';
  fs.writeFileSync(tmp, JSON.stringify(state, null, 2));
  fs.renameSync(tmp, DATA_FILE);
}
const waiters = new Set(); // long-poll resolvers
function wake() { for (const w of [...waiters]) { waiters.delete(w); w(); } }

// ---- helpers -----------------------------------------------------------
function isTailnetIp(ip) {
  const m = String(ip || '').replace('::ffff:', '').match(/^(\d+)\.(\d+)\./);
  return !!m && Number(m[1]) === 100 && Number(m[2]) >= 64 && Number(m[2]) <= 127;
}
function authed(req) {
  if (TAILNET_ONLY && isTailnetIp(req.socket && req.socket.remoteAddress)) return true;
  if (TAILNET_ONLY && ['127.0.0.1', '::1'].includes(String(req.socket && req.socket.remoteAddress).replace('::ffff:', ''))) return true;
  const got = Buffer.from(String(req.headers.authorization || ''));
  const want = Buffer.from('Bearer ' + TOKEN);
  return got.length === want.length && crypto.timingSafeEqual(got, want);
}
function send(res, code, obj) {
  if (obj === undefined) { res.writeHead(code); res.end(); return; }
  const body = JSON.stringify(obj);
  res.writeHead(code, { 'Content-Type': 'application/json' });
  res.end(body);
}
function readBody(req) {
  return new Promise((resolve, reject) => {
    let size = 0; const chunks = [];
    req.on('data', (c) => {
      size += c.length;
      if (size > MAX_BODY) { reject(new Error('body too large')); req.destroy(); return; }
      chunks.push(c);
    });
    req.on('end', () => {
      if (!chunks.length) return resolve({});
      try { resolve(JSON.parse(Buffer.concat(chunks).toString('utf8'))); }
      catch (e) { reject(new Error('invalid JSON')); }
    });
    req.on('error', reject);
  });
}
function claimNext(agentId) {
  const now = Date.now();
  // FIFO: oldest queued job, or an in_flight job whose lease expired.
  const job = state.jobs.find((j) =>
    j.status === 'queued' ||
    (j.status === 'in_flight' && j.leaseUntil < now));
  if (!job) return null;
  job.status = 'in_flight';
  job.agentId = agentId;
  job.leaseUntil = now + LEASE_MS;
  job.deliveries = (job.deliveries || 0) + 1;
  save();
  const { status, leaseUntil, result, ...pub } = job;
  return pub;
}

// ---- server ------------------------------------------------------------
const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, 'http://relay');
  const route = req.method + ' ' + url.pathname;
  try {
    if (route === 'GET /health') return send(res, 200, { ok: true });
    if (!authed(req)) return send(res, 401, { error: 'unauthorized' });

    if (route === 'POST /jobs') {
      const b = await readBody(req);
      if (!JOB_TYPES.has(b.type)) return send(res, 400, { error: 'unknown job type' });
      if (!/^https:\/\//.test(String(b.url || ''))) return send(res, 400, { error: 'url must be https' });
      if (b.type.endsWith('_send') && !String(b.text || '').trim()) {
        return send(res, 400, { error: 'send job needs text' });
      }
      const key = b.idempotencyKey || crypto.randomUUID();
      const existing = state.jobs.find((j) => j.idempotencyKey === key);
      if (existing) return send(res, 200, { id: existing.id, idempotencyKey: key, status: existing.status, deduplicated: true });
      const job = {
        id: crypto.randomUUID(),
        idempotencyKey: key,
        type: b.type, url: b.url,
        ...(b.text ? { text: b.text } : {}),
        ...(b.limit ? { limit: b.limit } : {}),
        createdAt: new Date().toISOString(),
        status: 'queued', deliveries: 0
      };
      state.jobs.push(job); save(); wake();
      return send(res, 201, { id: job.id, idempotencyKey: key, status: 'queued' });
    }

    if (route === 'GET /jobs/next') {
      const agentId = url.searchParams.get('agent') || 'windows-b';
      const waitMs = Math.min(Number(url.searchParams.get('waitMs') || 20000), 25000);
      let job = claimNext(agentId);
      if (!job && waitMs > 0) {
        await new Promise((resolve) => {
          const t = setTimeout(() => { waiters.delete(done); resolve(); }, waitMs);
          const done = () => { clearTimeout(t); resolve(); };
          waiters.add(done);
        });
        job = claimNext(agentId);
      }
      return job ? send(res, 200, job) : send(res, 204);
    }

    const resultMatch = url.pathname.match(/^\/jobs\/([^/]+)\/result$/);
    if (req.method === 'POST' && resultMatch) {
      const job = state.jobs.find((j) => j.id === decodeURIComponent(resultMatch[1]));
      if (!job) return send(res, 404, { error: 'unknown job' });
      const b = await readBody(req);
      if (job.status !== 'done') { // first result wins; repeats are no-ops
        job.status = 'done';
        job.result = b;
        job.finishedAt = new Date().toISOString();
        save();
      }
      return send(res, 200, { id: job.id, status: 'done' });
    }

    const jobMatch = url.pathname.match(/^\/jobs\/([^/]+)$/);
    if (req.method === 'GET' && jobMatch) {
      const job = state.jobs.find((j) => j.id === decodeURIComponent(jobMatch[1]));
      return job ? send(res, 200, job) : send(res, 404, { error: 'unknown job' });
    }

    if (route === 'POST /heartbeat') {
      const b = await readBody(req);
      const id = b.agentId || 'windows-b';
      state.heartbeats[id] = { ...b, receivedAt: new Date().toISOString() };
      save();
      return send(res, 200, { ok: true });
    }

    if (route === 'GET /status') {
      const counts = {};
      for (const j of state.jobs) counts[j.status] = (counts[j.status] || 0) + 1;
      return send(res, 200, { counts, heartbeats: state.heartbeats });
    }

    return send(res, 404, { error: 'no such route' });
  } catch (e) {
    return send(res, 400, { error: String(e.message || e) });
  }
});

server.listen(PORT, () => {
  console.log(JSON.stringify({ event: 'relay_start', port: PORT, dataFile: DATA_FILE }));
});
