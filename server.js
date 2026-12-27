// server.js — موقع تنصيب البوت
// كل رقم واتساب بيشغّل نسخة معزولة من البوت (ملفات + جلسة + بيانات خاصة بيه)
// والسيرفر بيدير النسخ دي: يجيب كود الربط، ويعيد تشغيلها، ويمسحها عند الطلب.

import express from 'express';
import fs from 'fs';
import path from 'path';
import crypto from 'crypto';
import { fork } from 'child_process';
import { fileURLToPath } from 'url';

const ROOT = path.dirname(fileURLToPath(import.meta.url));
const TEMPLATE_DIR = process.env.TEMPLATE_DIR || path.join(ROOT, 'bot');
const INSTANCES_DIR = process.env.INSTANCES_DIR || path.join(ROOT, 'instances');
const PORT = Number(process.env.PORT) || 3000;
const MAX_INSTANCES = Number(process.env.MAX_INSTANCES) || 20;

const SESSION_DIR_NAME = 'ملف_الاتصال';   // نفس اسم مجلد الجلسة في البوت
const CODE_WAIT_MS = 45_000;               // أقصى مدة نستنى فيها كود الربط
const UNLINKED_TTL_MS = 10 * 60_000;       // رقم ما اتربطش في 10 دقايق = نمسح نسخته
const MAX_RESTARTS = 5;                    // أقصى عدد إعادة تشغيل تلقائي لنسخة مربوطة
const RATE_WINDOW_MS = 10 * 60_000;
const RATE_MAX_LINKS = 5;                  // أقصى طلبات كود من نفس الـ IP في الفترة دي

fs.mkdirSync(INSTANCES_DIR, { recursive: true });

/** @type {Map<string, any>} */
const instances = new Map();
const rateHits = new Map();

// ---------- أدوات مساعدة ----------

const isValidPhone = (p) => /^\d{8,15}$/.test(p);
const instanceDir = (phone) => path.join(INSTANCES_DIR, phone);
const credsFile = (phone) => path.join(instanceDir(phone), SESSION_DIR_NAME, 'creds.json');
const ownerFile = (phone) => path.join(instanceDir(phone), 'owner.json');
const sha256 = (s) => crypto.createHash('sha256').update(s).digest('hex');

function isRegistered(phone) {
  try {
    return JSON.parse(fs.readFileSync(credsFile(phone), 'utf8')).registered === true;
  } catch {
    return false;
  }
}

// التوكن بيتدّي للمستخدم مرة واحدة عند الربط، والسيرفر بيحفظ الـ hash بس
function checkToken(phone, token) {
  try {
    const { hash } = JSON.parse(fs.readFileSync(ownerFile(phone), 'utf8'));
    if (typeof token !== 'string' || !token) return false;
    const a = Buffer.from(hash, 'hex');
    const b = Buffer.from(sha256(token), 'hex');
    return a.length === b.length && crypto.timingSafeEqual(a, b);
  } catch {
    return false;
  }
}

function countInstances() {
  return fs.readdirSync(INSTANCES_DIR).filter(isValidPhone).length;
}

function createInstance(phone) {
  const dir = instanceDir(phone);
  fs.cpSync(TEMPLATE_DIR, dir, {
    recursive: true,
    filter: (src) => !/[\\/](node_modules|ملف_الاتصال)([\\/]|$)/.test(src),
  });
  fs.mkdirSync(path.join(dir, SESSION_DIR_NAME), { recursive: true });
  const token = crypto.randomBytes(24).toString('hex');
  fs.writeFileSync(ownerFile(phone), JSON.stringify({ hash: sha256(token), created: new Date().toISOString() }));
  return token;
}

function resolveWaiters(inst, code) {
  inst.waiters.splice(0).forEach((w) => w.resolve(code));
}
function rejectWaiters(inst, message) {
  inst.waiters.splice(0).forEach((w) => w.reject(new Error(message)));
}
function waitForCode(inst) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('timeout')), CODE_WAIT_MS);
    inst.waiters.push({
      resolve: (c) => { clearTimeout(timer); resolve(c); },
      reject: (e) => { clearTimeout(timer); reject(e); },
    });
  });
}

// ---------- إدارة النسخ (Instances) ----------

function spawnBot(phone) {
  const dir = instanceDir(phone);
  const pairing = !isRegistered(phone);
  const inst = instances.get(phone) || { phone, waiters: [], code: null, restarts: 0, state: 'starting', ttl: null };
  instances.set(phone, inst);

  // fork بيقبل fd مش WriteStream، فبنفتح ملف اللوج ونبعت الـ fd للنسخة
  const logFd = fs.openSync(path.join(dir, 'bot.log'), 'a');
  let child;
  try {
    child = fork(path.join(dir, 'main.js'), [], {
      cwd: dir,
      stdio: ['ignore', logFd, logFd, 'ipc'],
      env: { ...process.env, PAIR_PHONE: pairing ? phone : '' },
    });
  } finally {
    fs.closeSync(logFd); // النسخة الفرعية عندها الـ fd لوحدها
  }

  inst.child = child;
  inst.stopping = false;
  inst.code = null;
  inst.state = 'starting';

  child.on('message', (msg) => {
    if (msg === 'ready') {
      inst.state = 'connected';
      inst.restarts = 0;
      clearTimeout(inst.ttl);
    } else if (msg?.type === 'pairing') {
      inst.code = msg.code;
      inst.state = 'waiting';
      resolveWaiters(inst, msg.code);
    } else if (msg?.type === 'pairing-error') {
      rejectWaiters(inst, msg.message || 'pairing-error');
    }
  });

  child.on('exit', (code) => {
    if (inst.child !== child) return; // نسخة قديمة اتقفلت بعد ما اتعملت نسخة جديدة
    inst.child = null;
    rejectWaiters(inst, 'exited');

    if (inst.stopping) { inst.state = 'stopped'; return; }
    // exit 0 = البوت قفل بنفسه (مثلاً تسجيل خروج من واتساب) — منعيدش التشغيل
    if (code === 0) { inst.state = 'stopped'; return; }

    if (isRegistered(phone) && inst.restarts < MAX_RESTARTS) {
      inst.restarts++;
      inst.state = 'restarting';
      setTimeout(() => { if (!inst.stopping && !inst.child) spawnBot(phone); }, 5000 * inst.restarts);
    } else {
      inst.state = 'stopped';
    }
  });

  if (pairing) {
    clearTimeout(inst.ttl);
    inst.ttl = setTimeout(() => {
      if (!isRegistered(phone)) stopInstance(phone, { remove: true });
    }, UNLINKED_TTL_MS);
  }
  return inst;
}

function stopInstance(phone, { remove = false } = {}) {
  const inst = instances.get(phone);
  if (inst) {
    inst.stopping = true;
    clearTimeout(inst.ttl);
    rejectWaiters(inst, 'stopped');
    try { inst.child?.kill(); } catch {}
  }
  if (remove) {
    instances.delete(phone);
    try { fs.rmSync(instanceDir(phone), { recursive: true, force: true }); } catch {}
  }
}

function restoreInstances() {
  let delay = 0;
  for (const name of fs.readdirSync(INSTANCES_DIR)) {
    if (!isValidPhone(name)) continue;
    if (isRegistered(name)) {
      // نسخ مربوطة: نرجعها تشتغل تلقائي بعد restart السيرفر (بفاصل عشان مانضغطش على واتساب)
      setTimeout(() => spawnBot(name), delay);
      delay += 4000;
    } else {
      fs.rmSync(instanceDir(name), { recursive: true, force: true });
    }
  }
}

// ---------- الـ API ----------

const app = express();
app.set('trust proxy', 1);
app.use(express.json({ limit: '2kb' }));
app.use(express.static(path.join(ROOT, 'public')));

function rateLimit(req, res, next) {
  const now = Date.now();
  const hits = (rateHits.get(req.ip) || []).filter((t) => now - t < RATE_WINDOW_MS);
  if (hits.length >= RATE_MAX_LINKS) {
    return res.status(429).json({ error: 'طلبات كتير. استنى شوية وحاول تاني.' });
  }
  hits.push(now);
  rateHits.set(req.ip, hits);
  next();
}

// طلب كود ربط جديد (أو إعادة طلبه لرقم لسه مربوطش)
app.post('/api/link', rateLimit, async (req, res) => {
  const phone = String(req.body?.phone || '').replace(/\D/g, '').replace(/^00/, '');
  if (!isValidPhone(phone)) {
    return res.status(400).json({ error: 'اكتب الرقم بالكود الدولي بدون + ولا مسافات (مثال: 2189XXXXXXXX).' });
  }
  if (req.body?.consent !== true) {
    return res.status(400).json({ error: 'لازم توافق على الشروط الأول.' });
  }

  let token;
  if (fs.existsSync(instanceDir(phone))) {
    if (isRegistered(phone)) {
      return res.status(409).json({ error: 'الرقم ده متربط بالفعل.' });
    }
    if (!checkToken(phone, req.body?.token)) {
      return res.status(409).json({ error: 'الرقم ده بيتربط حالياً من جهاز تاني. استنى شوية وحاول تاني.' });
    }
  } else {
    if (countInstances() >= MAX_INSTANCES) {
      return res.status(503).json({ error: 'السيرفر مليان حالياً. حاول تاني بعد شوية.' });
    }
    token = createInstance(phone);
  }

  // كود قديم ممكن يكون خلص، فبنقفل النسخة اللي قبل كده ونشغّل واحدة جديدة تطلب كود جديد
  stopInstance(phone);
  const inst = spawnBot(phone);

  try {
    const code = await waitForCode(inst);
    res.json({ status: 'waiting', code, ...(token ? { token } : {}) });
  } catch {
    stopInstance(phone, { remove: !isRegistered(phone) });
    res.status(504).json({ error: 'ما قدرناش نجيب كود الربط. حاول تاني بعد دقيقة.' });
  }
});

// حالة الربط (بتتطلب التوكن)
app.get('/api/status/:phone', (req, res) => {
  const phone = req.params.phone;
  if (!isValidPhone(phone)) return res.status(400).json({ error: 'رقم غير صالح.' });
  if (!fs.existsSync(instanceDir(phone))) return res.json({ status: 'none' });
  if (!checkToken(phone, req.get('x-instance-token'))) {
    return res.status(403).json({ error: 'مش مسموح.' });
  }

  const inst = instances.get(phone);
  if (isRegistered(phone)) {
    return res.json({ status: inst?.state === 'connected' ? 'connected' : 'linked' });
  }
  if (inst?.state === 'waiting' && inst.code) {
    return res.json({ status: 'waiting', code: inst.code });
  }
  return res.json({ status: inst?.child ? 'starting' : 'stopped' });
});

// فصل البوت ومسح النسخة من السيرفر
app.delete('/api/instance/:phone', (req, res) => {
  const phone = req.params.phone;
  if (!isValidPhone(phone) || !fs.existsSync(instanceDir(phone))) {
    return res.status(404).json({ error: 'مفيش بوت بالرقم ده.' });
  }
  if (!checkToken(phone, req.get('x-instance-token'))) {
    return res.status(403).json({ error: 'مش مسموح.' });
  }
  stopInstance(phone, { remove: true });
  res.json({ status: 'removed' });
});

app.get('/api/health', (_req, res) => res.json({ ok: true, instances: countInstances() }));

// ---------- التشغيل ----------

const server = app.listen(PORT, () => {
  console.log(`🌐 موقع التنصيب شغال على http://localhost:${PORT}`);
  restoreInstances();
});

function shutdown() {
  for (const phone of instances.keys()) stopInstance(phone);
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 3000).unref();
}
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);
