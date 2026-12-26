/**
 * SUNWIN Tài Xỉu API (Full Realtime Sync - RAM + KV Snapshot 5m + Token Auth & Admin Panel)
 * Owner: @cskhzeuss9
 *
 * Cấu hình trên Cloudflare Worker (Secrets / Vars):
 * - ADMIN_PASSWORD : mật khẩu admin vào /admin/taotoken (mặc định nếu chưa set: "zeuss9admin")
 * - KV Binding     : TX_KV (hoặc KEYS_KV / ZEUSS_KV)
 */

const CFG = {
  API_URL: 'https://api.azhkthg1.net/id',
  WS_URL: 'wss://websocket.azhkthg1.net/websocket',
  SECRET: 'kUHH2za4EuRjWGPk',
  BRAND: 'sun.win',
  PLATFORM_ID: 4,
  USER: 'cdmmsunwjn',
  PASS: 'Huykhang@123',
};

const CORS = {
  'Access-Control-Allow-Origin': '*',
  'Access-Control-Allow-Methods': 'GET,POST,DELETE,OPTIONS',
  'Access-Control-Allow-Headers': '*',
  'Content-Type': 'application/json; charset=utf-8',
  'Cache-Control': 'no-store',
};

const HTML_HEADERS = {
  'Content-Type': 'text/html; charset=utf-8',
  'Cache-Control': 'no-store',
};

const OWNER = '@cskhzeuss9';
const GAME_NAME = 'SUNWIN';

const MAX_HIST_RAM = 5000;
const KV_SNAPSHOT_KEY = 'tx:snap';
const KV_SNAPSHOT_MIN_MS = 5 * 60 * 1000; // 5 phút mới snapshot 1 key
const KV_TOKENS_KEY = 'tx:tokens';        // Lưu danh sách token do admin tạo

const S = () => (globalThis.__TX ??= {
  ws: null,
  connecting: null,
  connectSeq: 0,
  token: null,
  tokenAt: 0,
  info: null,
  hist: new Map(),
  sid: null,
  rmT: 0,
  gS: null,
  connected: false,
  frames: 0,
  version: 0,
  lastMsg: 0,
  lastErr: null,
  predictions: [],
  lastConnectAttempt: 0,
  askTimer: null,
  lastSidAt: 0,
  kvHydrated: false,
  kvHydrating: null,
  kvDirty: false,
  lastKvFlushAt: 0,
  lastKvMaxSid: 0,
  kvFlushing: null,
  // Token store (RAM cache + KV sync)
  tokens: {},
  tokensHydrated: false,
  tokensDirty: false,
  lastTokenFlushAt: 0,
});

function getKv(env) {
  return (env && (env.TX_KV || env.KEYS_KV || env.ZEUSS_KV)) || null;
}

function getAdminPass(env) {
  return (env && (env.ADMIN_PASSWORD || env.ADMIN_KEY)) || 'zeuss9admin';
}

/* ═══════════════════════════════════════════════════════════════
   TOKEN STORE (TẠO / XÁC MINH / GIỚI HẠN / HẾT HẠN)
   ═══════════════════════════════════════════════════════════════ */
async function hydrateTokens(env) {
  const s = S();
  if (s.tokensHydrated) return;
  const kv = getKv(env);
  if (kv) {
    try {
      const saved = await kv.get(KV_TOKENS_KEY, { type: 'json' });
      if (saved && typeof saved === 'object') s.tokens = saved;
    } catch (_) {}
  }
  s.tokensHydrated = true;
}

async function flushTokens(env, force = false) {
  const s = S();
  const kv = getKv(env);
  if (!kv || (!force && !s.tokensDirty)) return;
  try {
    await kv.put(KV_TOKENS_KEY, JSON.stringify(s.tokens));
    s.tokensDirty = false;
    s.lastTokenFlushAt = Date.now();
  } catch (_) {}
}

function genToken(prefix = 'SW_') {
  const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnpqrstuvwxyz23456789';
  const buf = new Uint8Array(20);
  crypto.getRandomValues(buf);
  let out = prefix;
  for (let i = 0; i < buf.length; i++) out += chars[buf[i] % chars.length];
  return out;
}

/**
 * Tách route & token từ URL:
 * Hỗ trợ cả 2 kiểu:
 *   - /predict/token=ABC123
 *   - /history/token=ABC123
 *   - /predict?token=ABC123
 *   - Header: x-api-token hoặc Authorization: Bearer ...
 */
function parseRouteAndToken(url, request) {
  let pathname = url.pathname.replace(/\/+$/, '') || '/';
  let token = '';

  const m = pathname.match(/^(\/[^/]+)\/token=([^/]+)$/i);
  if (m) {
    pathname = m[1];
    token = decodeURIComponent(m[2]).trim();
  } else {
    token = (
      url.searchParams.get('token') ||
      request.headers.get('x-api-token') ||
      request.headers.get('authorization')?.replace(/^Bearer\s+/i, '') ||
      ''
    ).trim();
  }

  return { pathname, token };
}

async function verifyUserToken(token, env, ctx) {
  if (!token) {
    return { ok: false, status: 401, error: 'Vui lòng xác minh token để truy cập!' };
  }
  await hydrateTokens(env);
  const s = S();
  const rec = s.tokens[token];
  if (!rec) {
    return { ok: false, status: 403, error: 'Vui lòng xác minh token để truy cập!' };
  }
  if (rec.revoked) {
    return { ok: false, status: 403, error: 'Token đã bị admin thu hồi!' };
  }
  const now = Date.now();
  if (rec.expiresAt && now > rec.expiresAt) {
    return { ok: false, status: 403, error: 'Token đã hết hạn!' };
  }
  if (rec.limit > 0 && rec.used >= rec.limit) {
    return { ok: false, status: 429, error: 'Token đã hết lượt truy cập!' };
  }

  rec.used = (rec.used || 0) + 1;
  rec.lastUsedAt = now;
  s.tokensDirty = true;

  // Lưu ngay nếu gần chạm hạn mức hoặc cách lần lưu trước > 5s
  if (forceSaveToken(rec, s)) {
    const p = flushTokens(env, true);
    if (ctx && typeof ctx.waitUntil === 'function') ctx.waitUntil(p);
  }

  return { ok: true, rec };
}

function forceSaveToken(rec, s) {
  return (
    (rec.limit > 0 && rec.used >= rec.limit) ||
    Date.now() - s.lastTokenFlushAt > 5000
  );
}

/* ═══════════════════════════════════════════════════════════════
   ADMIN HTML PANEL (/admin/taotoken)
   ═══════════════════════════════════════════════════════════════ */
function adminHtml() {
  return `<!DOCTYPE html>
<html lang="vi">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Admin - Tạo Token API SUNWIN</title>
<style>
  *{box-sizing:border-box;font-family:system-ui,-apple-system,Segoe UI,Roboto,sans-serif}
  body{margin:0;padding:24px;background:#0f172a;color:#e2e8f0}
  .wrap{max-width:860px;margin:0 auto}
  .card{background:#1e293b;border:1px solid #334155;border-radius:12px;padding:20px;margin-bottom:18px}
  h1{margin:0 0 6px;font-size:20px;color:#38bdf8}
  p.sub{margin:0 0 16px;color:#94a3b8;font-size:13px}
  label{display:block;font-size:13px;color:#cbd5e1;margin:10px 0 4px}
  input,select{width:100%;padding:10px 12px;border-radius:8px;border:1px solid #475569;background:#0f172a;color:#f8fafc;font-size:14px}
  .grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(180px,1fr));gap:12px}
  button{margin-top:14px;padding:10px 16px;border:0;border-radius:8px;background:#0284c7;color:#fff;font-weight:600;cursor:pointer;font-size:14px}
  button:hover{background:#0369a1}
  button.danger{background:#dc2626;padding:6px 10px;font-size:12px;margin:0}
  button.copy{background:#334155;padding:6px 10px;font-size:12px;margin:0 6px 0 0}
  .out{margin-top:14px;padding:12px;border-radius:8px;background:#0f172a;border:1px solid #334155;font-size:13px;word-break:break-all;display:none}
  table{width:100%;border-collapse:collapse;font-size:13px;margin-top:10px}
  th,td{padding:8px;border-bottom:1px solid #334155;text-align:left}
  th{color:#94a3b8;font-weight:600}
  .badge{padding:2px 8px;border-radius:999px;font-size:11px;font-weight:600}
  .ok{background:#065f46;color:#6ee7b7}
  .exp{background:#7f1d1d;color:#fca5a5}
</style>
</head>
<body>
<div class="wrap">
  <div class="card">
    <h1>Admin Tạo Token - SUNWIN API</h1>
    <p class="sub">Owner: ${OWNER} • Người dùng truy cập bằng <code>/predict/token=TOKEN</code> hoặc <code>/history/token=TOKEN</code></p>

    <label>Mật khẩu Admin</label>
    <input id="pass" type="password" placeholder="Nhập ADMIN_PASSWORD">

    <div class="grid">
      <div>
        <label>Tên / Ghi chú</label>
        <input id="note" type="text" placeholder="vd: khach_A">
      </div>
      <div>
        <label>Giới hạn lượt (0 = không giới hạn)</label>
        <input id="limit" type="number" min="0" value="100">
      </div>
      <div>
        <label>Thời gian hết hạn (giá trị, 0 = vĩnh viễn)</label>
        <input id="expVal" type="number" min="0" value="24">
      </div>
      <div>
        <label>Đơn vị thời gian</label>
        <select id="expUnit">
          <option value="60000">Phút</option>
          <option value="3600000" selected>Giờ</option>
          <option value="86400000">Ngày</option>
        </select>
      </div>
    </div>

    <label>Token tùy chỉnh (để trống = tự random)</label>
    <input id="customToken" type="text" placeholder="Để trống để hệ thống tự tạo">

    <button onclick="createToken()">+ Tạo Token</button>
    <button style="background:#334155;margin-left:8px" onclick="loadTokens()">Tải danh sách</button>

    <div id="out" class="out"></div>
  </div>

  <div class="card">
    <h1 style="font-size:16px">Danh sách Token đã tạo</h1>
    <div id="listWrap"><p class="sub">Nhập mật khẩu Admin và bấm "Tải danh sách".</p></div>
  </div>
</div>

<script>
const origin = location.origin;
async function createToken(){
  const pass = document.getElementById('pass').value.trim();
  const note = document.getElementById('note').value.trim();
  const limit = Number(document.getElementById('limit').value || 0);
  const expVal = Number(document.getElementById('expVal').value || 0);
  const expUnit = Number(document.getElementById('expUnit').value || 3600000);
  const customToken = document.getElementById('customToken').value.trim();
  const ttlMs = expVal > 0 ? expVal * expUnit : 0;

  const res = await fetch('/admin/api/create', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', 'x-admin-password': pass },
    body: JSON.stringify({ note, limit, ttlMs, customToken })
  });
  const data = await res.json();
  const out = document.getElementById('out');
  out.style.display = 'block';
  if (!data.ok) {
    out.innerHTML = '<span style="color:#f87171">Lỗi: ' + (data.error || 'unknown') + '</span>';
    return;
  }
  const t = data.token;
  out.innerHTML =
    '<div><b>Token:</b> <code>' + t + '</code></div>' +
    '<div><b>Predict:</b> <code>' + origin + '/predict/token=' + encodeURIComponent(t) + '</code></div>' +
    '<div><b>History:</b> <code>' + origin + '/history/token=' + encodeURIComponent(t) + '</code></div>' +
    '<div><b>Hết hạn:</b> ' + (data.record.expiresAt ? new Date(data.record.expiresAt).toLocaleString('vi-VN') : 'Vĩnh viễn') + ' • <b>Giới hạn:</b> ' + (data.record.limit || '∞') + ' lượt</div>';
  loadTokens();
}

async function loadTokens(){
  const pass = document.getElementById('pass').value.trim();
  const res = await fetch('/admin/api/list', { headers: { 'x-admin-password': pass } });
  const data = await res.json();
  const wrap = document.getElementById('listWrap');
  if (!data.ok) {
    wrap.innerHTML = '<p style="color:#f87171">Lỗi: ' + (data.error || 'unknown') + '</p>';
    return;
  }
  const entries = Object.entries(data.tokens || {});
  if (!entries.length) {
    wrap.innerHTML = '<p class="sub">Chưa có token nào.</p>';
    return;
  }
  let html = '<table><tr><th>Token</th><th>Ghi chú</th><th>Lượt</th><th>Hết hạn</th><th>Trạng thái</th><th></th></tr>';
  const now = Date.now();
  for (const [k, r] of entries) {
    const expired = r.expiresAt && now > r.expiresAt;
    const exhausted = r.limit > 0 && r.used >= r.limit;
    const bad = r.revoked || expired || exhausted;
    const st = r.revoked ? 'Thu hồi' : expired ? 'Hết hạn' : exhausted ? 'Hết lượt' : 'Hoạt động';
    html += '<tr>' +
      '<td><code>' + k + '</code></td>' +
      '<td>' + (r.note || '-') + '</td>' +
      '<td>' + (r.used || 0) + ' / ' + (r.limit || '∞') + '</td>' +
      '<td>' + (r.expiresAt ? new Date(r.expiresAt).toLocaleString('vi-VN') : 'Vĩnh viễn') + '</td>' +
      '<td><span class="badge ' + (bad ? 'exp' : 'ok') + '">' + st + '</span></td>' +
      '<td><button class="copy" onclick="navigator.clipboard.writeText(\\'' + k + '\\')">Copy</button>' +
      '<button class="danger" onclick="delToken(\\'' + k + '\\')">Xóa</button></td>' +
      '</tr>';
  }
  html += '</table>';
  wrap.innerHTML = html;
}

async function delToken(token){
  const pass = document.getElementById('pass').value.trim();
  await fetch('/admin/api/delete?token=' + encodeURIComponent(token), {
    method: 'DELETE',
    headers: { 'x-admin-password': pass }
  });
  loadTokens();
}
</script>
</body>
</html>`;
}

/* ═══════════════════════════════════════════════════════════════
   MD5 & LOGIN SUNWIN (GIỮ NGUYÊN)
   ═══════════════════════════════════════════════════════════════ */
function md5(str) {
  const utf8 = unescape(encodeURIComponent(str));
  const bytes = [];
  for (let i = 0; i < utf8.length; i++) bytes.push(utf8.charCodeAt(i));
  const msgLen = bytes.length, bitLen = msgLen * 8;
  bytes.push(0x80);
  while (bytes.length % 64 !== 56) bytes.push(0);
  const hi = Math.floor(bitLen / 4294967296), lo = bitLen >>> 0;
  for (let i = 0; i < 4; i++) bytes.push((lo >>> (8 * i)) & 0xff);
  for (let i = 0; i < 4; i++) bytes.push((hi >>> (8 * i)) & 0xff);

  let a0 = 0x67452301, b0 = 0xefcdab89, c0 = 0x98badcfe, d0 = 0x10325476;
  const S_SHIFT = [7,12,17,22,7,12,17,22,7,12,17,22,7,12,17,22,5,9,14,20,5,9,14,20,5,9,14,20,5,9,14,20,4,11,16,23,4,11,16,23,4,11,16,23,4,11,16,23,6,10,15,21,6,10,15,21,6,10,15,21,6,10,15,21];
  const K = new Array(64).fill(0).map((_, i) => Math.floor(Math.abs(Math.sin(i + 1)) * 4294967296));
  const rotl = (x, c) => ((x << c) | (x >>> (32 - c))) >>> 0;

  for (let off = 0; off < bytes.length; off += 64) {
    const M = [];
    for (let i = 0; i < 16; i++) M[i] = bytes[off+i*4] | (bytes[off+i*4+1]<<8) | (bytes[off+i*4+2]<<16) | (bytes[off+i*4+3]<<24);
    let A = a0, B = b0, C = c0, D = d0;
    for (let i = 0; i < 64; i++) {
      let F, g;
      if (i < 16) { F = (B & C) | (~B & D); g = i; }
      else if (i < 32) { F = (D & B) | (~D & C); g = (5*i+1)%16; }
      else if (i < 48) { F = B ^ C ^ D; g = (3*i+5)%16; }
      else { F = C ^ (B | ~D); g = (7*i)%16; }
      F = (F + A + K[i] + M[g]) >>> 0;
      A = D; D = C; C = B; B = (B + rotl(F, S_SHIFT[i])) >>> 0;
    }
    a0 = (a0 + A) >>> 0; b0 = (b0 + B) >>> 0; c0 = (c0 + C) >>> 0; d0 = (d0 + D) >>> 0;
  }
  const hex = (n) => [0,8,16,24].map((s) => ((n >>> s) & 0xff).toString(16).padStart(2, '0')).join('');
  return hex(a0) + hex(b0) + hex(c0) + hex(d0);
}

async function loginToken(cfg) {
  const ts = String(Date.now());
  const hash = md5(cfg.USER + cfg.PASS + cfg.PLATFORM_ID + ts + cfg.SECRET);
  const body = {
    command: 'loginWebHash', username: cfg.USER, password: cfg.PASS,
    platformId: cfg.PLATFORM_ID, advId: '', deviceId: '', hash,
    brand: cfg.BRAND, sessionId: '', timestamp: ts
  };
  const res = await fetch(cfg.API_URL, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', 'User-Agent': 'Mozilla/5.0', Origin: 'https://web.sunwin.bike' },
    body: JSON.stringify(body)
  });
  const txt = await res.text();
  let j; try { j = JSON.parse(txt); } catch { throw new Error('login: bad json'); }
  const d = j && j.data;
  if (!d || !d.wsToken) throw new Error('login fail: ' + (j && j.message || 'no token'));
  const s = S();
  s.token = d.wsToken;
  s.tokenAt = Date.now();
  s.info = { signature: d.signature, wsToken: d.wsToken };
  return d;
}

/* ═══════════════════════════════════════════════════════════════
   KV SNAPSHOT HYDRATE & FLUSH (1 KEY / 5 MIN - NO QUOTA BURN)
   ═══════════════════════════════════════════════════════════════ */
async function hydrateFromKv(env) {
  const s = S();
  if (s.kvHydrated) return;
  if (s.kvHydrating) return s.kvHydrating;

  s.kvHydrating = (async () => {
    const kv = getKv(env);
    if (!kv) { s.kvHydrated = true; return; }
    try {
      const snap = await kv.get(KV_SNAPSHOT_KEY, { type: 'json' });
      const rows = Array.isArray(snap && snap.hist) ? snap.hist : [];
      for (const r of rows) {
        const sid = Number(r && r.sid);
        if (sid && !s.hist.has(sid)) {
          s.hist.set(sid, { sid, d1: Number(r.d1), d2: Number(r.d2), d3: Number(r.d3) });
        }
      }
      if (Array.isArray(snap && snap.predictions) && !s.predictions.length) {
        s.predictions = snap.predictions.slice(-200);
      }
      if (s.hist.size > 0) {
        s.version++;
        settlePredictionsFromHist(s);
      }
    } catch (_) {}
    s.kvHydrated = true;
  })().finally(() => { s.kvHydrating = null; });

  return s.kvHydrating;
}

async function flushKvIfNeeded(env, force = false) {
  const s = S();
  const kv = getKv(env);
  if (!kv || !s.kvDirty || s.hist.size === 0) return;

  const now = Date.now();
  if (!force && now - s.lastKvFlushAt < KV_SNAPSHOT_MIN_MS) return;
  if (s.kvFlushing) return s.kvFlushing;

  s.kvFlushing = (async () => {
    const arr = [...s.hist.values()].sort((a, b) => a.sid - b.sid);
    const maxSid = arr[arr.length - 1].sid;
    if (!force && maxSid <= s.lastKvMaxSid) {
      s.kvDirty = false;
      return;
    }

    const tail = arr.slice(-MAX_HIST_RAM);
    const payload = {
      updatedAt: Date.now(),
      maxSid,
      hist: tail,
      predictions: s.predictions.slice(-200),
    };
    await kv.put(KV_SNAPSHOT_KEY, JSON.stringify(payload), { expirationTtl: 7 * 86400 }).catch(() => {});

    s.lastKvFlushAt = Date.now();
    s.lastKvMaxSid = maxSid;
    s.kvDirty = false;
  })().finally(() => { s.kvFlushing = null; });

  return s.kvFlushing;
}

/* ═══════════════════════════════════════════════════════════════
   INGEST & PREDICT (GIỮ NGUYÊN THUẬT TOÁN)
   ═══════════════════════════════════════════════════════════════ */
const isBao = (d1, d2, d3) => d1 === d2 && d2 === d3;
const totalOf = (d1, d2, d3) => d1 + d2 + d3;
const resultOf = (d1, d2, d3) => isBao(d1, d2, d3) ? 'BÃO' : (totalOf(d1, d2, d3) >= 12 ? 'TÀI' : 'XỈU');

function settlePredictionsFromHist(s) {
  if (!s.predictions.length || !s.hist.size) return;
  for (const p of s.predictions) {
    if (p.resolved) continue;
    const rec = s.hist.get(Number(p.phien));
    if (!rec) continue;
    const total = totalOf(rec.d1, rec.d2, rec.d3);
    const kq = resultOf(rec.d1, rec.d2, rec.d3);
    p.ket_qua = kq === 'BÃO' ? (total >= 12 ? 'TÀI' : 'XỈU') : kq;
    p.resolved = true;
  }
}

function ingest(o) {
  const s = S();
  s.frames++;
  s.lastMsg = Date.now();
  let changed = false;

  if (Array.isArray(o.htr) && o.htr.length) {
    for (const r of o.htr) {
      const sid = Number(r.sid);
      if (sid) {
        s.hist.set(sid, { sid, d1: Number(r.d1), d2: Number(r.d2), d3: Number(r.d3) });
        changed = true;
      }
    }
    if (s.hist.size > MAX_HIST_RAM) {
      const keys = [...s.hist.keys()].sort((a, b) => a - b);
      for (const k of keys.slice(0, s.hist.size - MAX_HIST_RAM)) s.hist.delete(k);
    }
    settlePredictionsFromHist(s);
  } else if (o.d1 && o.d2 && o.d3 && o.sid) {
    const sid = Number(o.sid);
    s.hist.set(sid, { sid, d1: Number(o.d1), d2: Number(o.d2), d3: Number(o.d3) });
    changed = true;
    const pred = s.predictions.find(p => Number(p.phien) === sid && !p.resolved);
    if (pred) {
      const total = totalOf(Number(o.d1), Number(o.d2), Number(o.d3));
      const kq = resultOf(Number(o.d1), Number(o.d2), Number(o.d3));
      pred.ket_qua = kq === 'BÃO' ? (total >= 12 ? 'TÀI' : 'XỈU') : kq;
      pred.resolved = true;
    }
  }

  if (o.sid != null) {
    const newSid = Number(o.sid);
    if (newSid && newSid !== s.sid) {
      s.sid = newSid;
      s.lastSidAt = Date.now();
      changed = true;
    }
  }
  if (o.rmT != null) s.rmT = Number(o.rmT);
  if (o.gS != null) s.gS = o.gS;
  if (changed) {
    s.version++;
    s.kvDirty = true;
  }
}

function histArr() { return [...S().hist.values()].sort((a, b) => a.sid - b.sid); }

function shape(r) {
  const total = totalOf(r.d1, r.d2, r.d3);
  const res = resultOf(r.d1, r.d2, r.d3);
  return {
    phien: r.sid, xuc_xac: [r.d1, r.d2, r.d3], tong: total,
    ket_qua: res,
    tai_xiu: res === 'BÃO' ? (total >= 12 ? 'TÀI' : 'XỈU') : res,
    chan_le: total % 2 === 0 ? 'CHẴN' : 'LẺ'
  };
}

function predict() {
  const arr = histArr();
  if (arr.length < 3) return null;
  const s = S();
  const seq = arr.map((r) => shape(r).tai_xiu);
  const last = seq[seq.length - 1];
  let streak = 1;
  for (let i = seq.length - 2; i >= 0 && seq[i] === last; i--) streak++;

  let cau = `${streak} tay ${last}`;
  let patternType = 'bam';
  let alt = 0;
  for (let i = seq.length - 2; i > 0; i--) { if (seq[i] !== seq[i - 1]) alt++; else break; }

  if (streak >= 3) { patternType = 'bet'; cau = `bệt ${last} ${streak} tay`; }
  else if (alt >= 5) { patternType = '1-1'; cau = 'cầu 1-1'; }
  else if (streak === 2) { patternType = '2-2'; cau = 'cầu 2-2'; }

  const du_doan = streak >= 3 ? (last === 'TÀI' ? 'XỈU' : 'TÀI') : last;
  let conf = 51 + Math.min(streak, 6) * 1.8;
  if (patternType === '1-1') conf += 3;
  conf = Math.min(66, Math.max(50, conf));

  const lastHistSid = arr[arr.length - 1].sid;
  const phienTiepTheo = (s.sid && s.sid > lastHistSid) ? s.sid : (lastHistSid + 1);
  if (!s.predictions.find(p => p.phien === phienTiepTheo)) {
    s.predictions.push({ phien: phienTiepTheo, du_doan, ket_qua: null, resolved: false });
    if (s.predictions.length > 200) s.predictions.shift();
  }

  return {
    phien_tiep_theo: phienTiepTheo,
    du_doan,
    do_tin_cay: Math.round(conf * 10) / 10,
    cau_: cau,
    phien_hien_tai: s.sid,
    phien_chot_gan_nhat: lastHistSid,
    giay_con_lai: Math.max(0, Math.round(s.rmT / 1000)),
    data_version: s.version,
    updated_at: s.lastMsg || Date.now(),
    chi_tiet: { pattern: patternType, streak }
  };
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function killSocket(s) {
  try { if (s.ws) s.ws.close(); } catch (e) {}
  s.ws = null;
  s.connected = false;
  if (s.askTimer) { clearInterval(s.askTimer); s.askTimer = null; }
}

async function connect(cfg) {
  const s = S();
  if (s.ws && s.connected && s.ws.readyState === 1) return;

  const seq = ++s.connectSeq;
  if (!s.token || Date.now() - s.tokenAt > 8 * 60 * 1000) {
    await loginToken(cfg);
  }
  if (seq !== s.connectSeq) return;

  killSocket(s);

  const ws = new WebSocket(`${cfg.WS_URL}?token=${s.token}`);
  s.ws = ws;

  await new Promise((resolve, reject) => {
    const to = setTimeout(() => reject(new Error('ws timeout')), 9000);
    ws.addEventListener('open', () => { clearTimeout(to); resolve(); });
    ws.addEventListener('error', () => { clearTimeout(to); reject(new Error('ws error')); });
  });

  if (seq !== s.connectSeq) {
    try { ws.close(); } catch (e) {}
    return;
  }

  s.connected = true;
  s.lastErr = null;
  s.lastConnectAttempt = Date.now();

  try {
    ws.send(JSON.stringify([1, 'MiniGame', cfg.USER, cfg.PASS, {
      info: s.info, signature: s.info.signature, pid: cfg.PLATFORM_ID
    }]));
  } catch (e) {}

  const ask = () => {
    try {
      if (ws.readyState === 1) {
        ws.send(JSON.stringify([6, 'MiniGame', 'taixiuPlugin', { cmd: 1005 }]));
      }
    } catch (e) {}
  };
  setTimeout(ask, 400);
  s.askTimer = setInterval(ask, 2000);

  ws.addEventListener('message', (ev) => {
    try {
      const j = JSON.parse(typeof ev.data === 'string' ? ev.data : String(ev.data));
      const o = j && j[1];
      if (o && typeof o === 'object') ingest(o);
    } catch (e) {}
  });

  ws.addEventListener('close', () => {
    if (s.ws !== ws) return;
    s.connected = false;
    if (s.askTimer) { clearInterval(s.askTimer); s.askTimer = null; }
    const delay = Date.now() - s.lastConnectAttempt < 3000 ? 2500 : 600;
    setTimeout(() => { connect(cfg).catch(() => {}); }, delay);
  });
  ws.addEventListener('error', () => { s.lastErr = 'ws error'; });
}

async function ensureConnected(cfg) {
  const s = S();
  if (s.ws && s.connected && s.ws.readyState === 1) return true;
  if (s.lastMsg && Date.now() - s.lastMsg > 15000) killSocket(s);
  if (s.connecting) return s.connecting;
  s.connecting = connect(cfg)
    .then(() => true)
    .catch((e) => { s.lastErr = String(e.message); return false; })
    .finally(() => { s.connecting = null; });
  return s.connecting;
}

const json = (obj, status = 200) => new Response(JSON.stringify(obj, null, 2), { status, headers: CORS });

export default {
  async fetch(request, env, ctx) {
    try {
      const url = new URL(request.url);
      if (request.method === 'OPTIONS') return new Response(null, { status: 204, headers: CORS });

      const { pathname, token } = parseRouteAndToken(url, request);
      const s = S();

      // ─────────── ADMIN PANEL: /admin/taotoken ───────────
      if (pathname === '/admin/taotoken') {
        return new Response(adminHtml(), { status: 200, headers: HTML_HEADERS });
      }

      if (pathname.startsWith('/admin/api/')) {
        const adminPass = getAdminPass(env);
        const given = (
          request.headers.get('x-admin-password') ||
          url.searchParams.get('admin_pass') ||
          ''
        ).trim();
        if (!given || given !== adminPass) {
          return json({ ok: false, error: 'Sai mật khẩu admin!' }, 401);
        }

        await hydrateTokens(env);

        if (pathname === '/admin/api/list' && request.method === 'GET') {
          return json({ ok: true, owner: OWNER, kv_bound: !!getKv(env), tokens: s.tokens });
        }

        if (pathname === '/admin/api/create' && request.method === 'POST') {
          let body = {};
          try { body = await request.json(); } catch (_) {}
          const newToken = (body.customToken || '').trim() || genToken('SW_');
          const limit = Math.max(0, Number(body.limit || 0));
          const ttlMs = Math.max(0, Number(body.ttlMs || 0));
          const note = String(body.note || '').slice(0, 80);
          const now = Date.now();

          const rec = {
            note,
            limit,
            used: 0,
            createdAt: now,
            expiresAt: ttlMs > 0 ? now + ttlMs : 0,
            lastUsedAt: 0,
            revoked: false,
          };
          s.tokens[newToken] = rec;
          s.tokensDirty = true;
          await flushTokens(env, true);

          return json({
            ok: true,
            token: newToken,
            record: rec,
            examples: {
              predict: `${url.origin}/predict/token=${encodeURIComponent(newToken)}`,
              history: `${url.origin}/history/token=${encodeURIComponent(newToken)}`,
            },
          });
        }

        if (pathname === '/admin/api/delete' && request.method === 'DELETE') {
          const t = (url.searchParams.get('token') || '').trim();
          if (t && s.tokens[t]) {
            delete s.tokens[t];
            s.tokensDirty = true;
            await flushTokens(env, true);
            return json({ ok: true, deleted: t });
          }
          return json({ ok: false, error: 'Không tìm thấy token' }, 404);
        }

        return json({ ok: false, error: 'not found' }, 404);
      }

      // ─────────── TRANG GỐC (KHÔNG CẦN TOKEN) ───────────
      if (pathname === '/') {
        return json({
          ok: true,
          owner: OWNER,
          game: GAME_NAME,
          message: 'Vui lòng xác minh token để truy cập!',
          usage: {
            predict: '/predict/token=TOKEN_CUA_BAN',
            history: '/history/token=TOKEN_CUA_BAN',
            thongkedungsai: '/thongkedungsai/token=TOKEN_CUA_BAN',
            health: '/health/token=TOKEN_CUA_BAN',
            admin: '/admin/taotoken',
          },
        });
      }

      // ─────────── KIỂM TRA TOKEN CHO TẤT CẢ API DỮ LIỆU ───────────
      const protectedPaths = ['/predict', '/history', '/thongkedungsai', '/health', '/debug'];
      if (protectedPaths.includes(pathname)) {
        const auth = await verifyUserToken(token, env, ctx);
        if (!auth.ok) {
          return json({ ok: false, error: auth.error, owner: OWNER, game: GAME_NAME }, auth.status);
        }
      }

      // ─────────── KẾT NỐI REALTIME SUNWIN ───────────
      const cfg = {
        ...CFG,
        USER: (env && env.TX_USER) || url.searchParams.get('user') || CFG.USER,
        PASS: (env && env.TX_PASS) || url.searchParams.get('pass') || CFG.PASS,
        BRAND: (env && env.TX_BRAND) || CFG.BRAND,
        PLATFORM_ID: Number((env && env.TX_PID) || CFG.PLATFORM_ID),
      };

      if (!s.kvHydrated) {
        const hp = hydrateFromKv(env);
        if (s.hist.size === 0) {
          await Promise.race([hp, sleep(1200)]);
        } else if (ctx && typeof ctx.waitUntil === 'function') {
          ctx.waitUntil(hp);
        }
      }

      if (s.hist.size === 0) {
        const connPromise = ensureConnected(cfg);
        if (ctx && typeof ctx.waitUntil === 'function') ctx.waitUntil(connPromise);
        await connPromise;
        const t0 = Date.now();
        while (s.hist.size === 0 && Date.now() - t0 < 7000) await sleep(150);
      } else {
        const p = ensureConnected(cfg).catch(() => {});
        if (ctx && typeof ctx.waitUntil === 'function') ctx.waitUntil(p);
      }

      if (s.lastMsg && Date.now() - s.lastMsg > 20000) {
        killSocket(s);
        const p = ensureConnected(cfg).catch(() => {});
        if (ctx && typeof ctx.waitUntil === 'function') ctx.waitUntil(p);
      }

      if (s.kvDirty && Date.now() - s.lastKvFlushAt >= KV_SNAPSHOT_MIN_MS) {
        const fp = flushKvIfNeeded(env, false);
        if (ctx && typeof ctx.waitUntil === 'function') ctx.waitUntil(fp);
      }

      if (pathname === '/health') {
        return json({
          ok: s.hist.size > 0, owner: OWNER, game: GAME_NAME, storage: 'ram+kv-snap-5m',
          kv_bound: !!getKv(env),
          socket: s.connected ? 'CONNECTED' : 'DISCONNECTED',
          ws_state: s.ws ? s.ws.readyState : -1,
          phien_dang_mo: s.sid,
          giay_con_lai: Math.max(0, Math.round(s.rmT / 1000)),
          tong_ky: s.hist.size,
          frames: s.frames,
          data_version: s.version,
          last_kv_flush_ago_ms: s.lastKvFlushAt ? Date.now() - s.lastKvFlushAt : null,
          last_msg_ago_ms: s.lastMsg ? Date.now() - s.lastMsg : null
        });
      }

      if (pathname === '/debug') {
        return json({
          ok: true, storage: 'ram+kv-snap-5m', kv_bound: !!getKv(env),
          kv_hydrated: s.kvHydrated, kv_dirty: s.kvDirty, last_kv_max_sid: s.lastKvMaxSid,
          token_age_ms: s.token ? Date.now() - s.tokenAt : null,
          ws_state: s.ws ? s.ws.readyState : -1,
          connected: s.connected, frames: s.frames, data_version: s.version,
          sid: s.sid, rmT: s.rmT, hist_size: s.hist.size, lastErr: s.lastErr
        });
      }

      if (pathname === '/history') {
        const limit = Math.min(1000, Math.max(1, Number(url.searchParams.get('limit') || 30)));
        const out = histArr().slice(-limit).map(shape).reverse();
        return json({
          ok: out.length > 0, owner: OWNER, game: GAME_NAME,
          phien_dang_mo: s.sid,
          giay_con_lai: Math.max(0, Math.round(s.rmT / 1000)),
          data_version: s.version,
          history: out
        });
      }

      if (pathname === '/predict') {
        if (url.searchParams.get('wait') === '1') {
          const startVer = s.version;
          const t0 = Date.now();
          while (s.version === startVer && Date.now() - t0 < 800) await sleep(80);
        }
        const p = predict();
        if (!p) {
          return json({ ok: false, error: 'chưa đủ dữ liệu', owner: OWNER, game: GAME_NAME, hist_size: s.hist.size }, 503);
        }
        return json({ ok: true, owner: OWNER, game: GAME_NAME, ...p });
      }

      if (pathname === '/thongkedungsai') {
        settlePredictionsFromHist(s);
        const preds = s.predictions || [];
        let win = 0, loss = 0;
        const details = preds.map((p, idx) => {
          let status = '⏳';
          if (p.resolved) {
            status = p.du_doan === p.ket_qua ? '✅' : '❌';
            if (p.du_doan === p.ket_qua) win++; else loss++;
          }
          return { '#': idx + 1, phien: p.phien, du_doan: p.du_doan, ket_qua: p.ket_qua || '---', trang_thai: status };
        });
        return json({ ok: true, owner: OWNER, game: GAME_NAME, win, loss, details });
      }

      return json({ ok: false, error: 'Vui lòng xác minh token để truy cập!', owner: OWNER, game: GAME_NAME }, 401);
    } catch (error) {
      return json({ ok: false, error: error.message || 'Internal Server Error', owner: OWNER, game: GAME_NAME }, 500);
    }
  }
};
