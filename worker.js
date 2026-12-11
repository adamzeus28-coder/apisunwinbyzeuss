/**
 * SUNWIN Tài Xỉu API (Full Realtime Sync - NO STUCK SESSION)
 * Owner: @cskhzeuss9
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
  'Access-Control-Allow-Methods': 'GET,OPTIONS',
  'Access-Control-Allow-Headers': '*',
  'Content-Type': 'application/json; charset=utf-8',
  'Cache-Control': 'no-store',
};

const OWNER = "@cskhzeuss9";
const GAME_NAME = "SUNWIN";

/* ═══════════════════════════════════════════════════════════════
   STATE — singleton trong isolate
   ═══════════════════════════════════════════════════════════════ */
const S = () => (globalThis.__TX ??= {
  ws: null, connecting: null, token: null, tokenAt: 0, info: null,
  hist: new Map(), sid: null, rmT: 0, gS: null,
  connected: false, frames: 0, lastMsg: 0, lastErr: null,
  predictions: [], lastConnectAttempt: 0,
  askTimer: null, watchdogTimer: null,
  lastSidAt: 0, // thời điểm lần cuối sid thay đổi
});

/* ═══════════════════════════════════════════════════════════════
   MD5 & LOGIN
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
  const body = { command: 'loginWebHash', username: cfg.USER, password: cfg.PASS, platformId: cfg.PLATFORM_ID, advId: '', deviceId: '', hash, brand: cfg.BRAND, sessionId: '', timestamp: ts };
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
   INGEST & SHAPE
   ═══════════════════════════════════════════════════════════════ */
const isBao = (d1, d2, d3) => d1 === d2 && d2 === d3;
const totalOf = (d1, d2, d3) => d1 + d2 + d3;
const resultOf = (d1, d2, d3) => isBao(d1, d2, d3) ? 'BÃO' : (totalOf(d1, d2, d3) >= 12 ? 'TÀI' : 'XỈU');

function ingest(o) {
  const s = S();
  s.frames++;
  s.lastMsg = Date.now();

  if (o.htr) {
    for (const r of o.htr) {
      const sid = Number(r.sid);
      if (sid) s.hist.set(sid, { sid, d1: Number(r.d1), d2: Number(r.d2), d3: Number(r.d3) });
    }
    if (s.hist.size > 2000) {
      const keys = [...s.hist.keys()].sort((a, b) => a - b);
      for (const k of keys.slice(0, s.hist.size - 2000)) s.hist.delete(k);
    }
  } else if (o.d1 && o.d2 && o.d3 && o.sid) {
    const sid = Number(o.sid);
    s.hist.set(sid, { sid, d1: Number(o.d1), d2: Number(o.d2), d3: Number(o.d3) });
    const pred = s.predictions.find(p => p.phien === sid && !p.resolved);
    if (pred) {
      const total = totalOf(Number(o.d1), Number(o.d2), Number(o.d3));
      const kq = resultOf(Number(o.d1), Number(o.d2), Number(o.d3));
      pred.ket_qua = kq === 'BÃO' ? (total >= 12 ? 'TÀI' : 'XỈU') : kq;
      pred.resolved = true;
    }
  }

  if (o.sid != null) {
    const newSid = Number(o.sid);
    if (newSid !== s.sid) {
      s.sid = newSid;
      s.lastSidAt = Date.now(); // đánh dấu thời điểm sid đổi
    }
  }
  if (o.rmT != null) s.rmT = Number(o.rmT);
  if (o.gS != null) s.gS = o.gS;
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

/* ═══════════════════════════════════════════════════════════════
   PREDICT
   ═══════════════════════════════════════════════════════════════ */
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
  else if (alt >= 5) { patternType = '1-1'; cau = `cầu 1-1`; }
  else if (streak === 2) { patternType = '2-2'; cau = `cầu 2-2`; }

  const du_doan = streak >= 3 ? (last === 'TÀI' ? 'XỈU' : 'TÀI') : last;
  let conf = 51 + Math.min(streak, 6) * 1.8;
  if (patternType === '1-1') conf += 3;
  conf = Math.min(66, Math.max(50, conf));

  const phienTiepTheo = arr[arr.length - 1].sid + 1;
  if (!s.predictions.find(p => p.phien === phienTiepTheo)) {
    s.predictions.push({ phien: phienTiepTheo, du_doan, ket_qua: null, resolved: false });
    if (s.predictions.length > 100) s.predictions.shift();
  }

  return {
    phien_tiep_theo: phienTiepTheo, du_doan,
    do_tin_cay: Math.round(conf * 10) / 10,
    cau_: cau, phien_hien_tai: s.sid,
    chi_tiet: { pattern: patternType, streak }
  };
}

/* ═══════════════════════════════════════════════════════════════
   SOCKET — với watchdog tự sửa
   ═══════════════════════════════════════════════════════════════ */
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function killSocket(s) {
  try { if (s.ws) s.ws.close(); } catch (e) {}
  s.ws = null;
  s.connected = false;
  if (s.askTimer) { clearInterval(s.askTimer); s.askTimer = null; }
}

async function connect(cfg) {
  const s = S();
  // Nếu đã có socket đang mở thì bỏ qua
  if (s.ws && s.connected && s.ws.readyState === 1) return;

  // Token hết hạn thì login lại
  if (!s.token || Date.now() - s.tokenAt > 8 * 60 * 1000) {
    await loginToken(cfg);
  }

  killSocket(s);

  const ws = new WebSocket(`${cfg.WS_URL}?token=${s.token}`);
  s.ws = ws;

  await new Promise((resolve, reject) => {
    const to = setTimeout(() => reject(new Error('ws timeout')), 9000);
    ws.addEventListener('open', () => { clearTimeout(to); resolve(); });
    ws.addEventListener('error', () => { clearTimeout(to); reject(new Error('ws error')); });
  });

  s.connected = true;
  s.lastErr = null;
  s.lastConnectAttempt = Date.now();

  // Auth frame
  try {
    ws.send(JSON.stringify([1, 'MiniGame', cfg.USER, cfg.PASS, {
      info: s.info, signature: s.info.signature, pid: 4
    }]));
  } catch (e) {}

  // Hỏi dữ liệu liên tục (3s)
  const ask = () => {
    try {
      if (ws.readyState === 1) {
        ws.send(JSON.stringify([6, 'MiniGame', 'taixiuPlugin', { cmd: 1005 }]));
      }
    } catch (e) {}
  };
  setTimeout(ask, 600);
  s.askTimer = setInterval(ask, 3000);

  // Nhận data
  ws.addEventListener('message', (ev) => {
    try {
      const j = JSON.parse(typeof ev.data === 'string' ? ev.data : String(ev.data));
      const o = j && j[1];
      if (o && typeof o === 'object') ingest(o);
    } catch (e) {}
  });

  // Khi socket chết — reconnect (có guard chống đè)
  const onDead = () => {
    if (s.ws !== ws) return; // socket cũ, bỏ qua
    s.connected = false;
    if (s.askTimer) { clearInterval(s.askTimer); s.askTimer = null; }
    const now = Date.now();
    const delay = now - s.lastConnectAttempt < 3000 ? 3000 : 800;
    setTimeout(() => { connect(cfg).catch(() => {}); }, delay);
  };
  ws.addEventListener('close', onDead);
  ws.addEventListener('error', () => { s.lastErr = 'ws error'; });
}

async function ensureConnected(cfg) {
  const s = S();
  if (s.ws && s.connected && s.ws.readyState === 1) return true;

  // Watchdog: nếu lastMsg cũ > 15s thì coi như chết và kill
  if (s.lastMsg && Date.now() - s.lastMsg > 15000) {
    killSocket(s);
  }

  if (s.connecting) return s.connecting;
  s.connecting = connect(cfg)
    .catch((e) => { s.lastErr = String(e.message); return false; })
    .finally(() => { s.connecting = null; });
  return s.connecting;
}

/* ═══════════════════════════════════════════════════════════════
   WAIT FOR UPDATE — KHÔNG BAO GIỜ KẸT
   Điều kiện thoát:
   1. Có sid mới hơn prevSid
   2. Hết timeout
   3. Socket chết → reconnect ngay (không chờ hết timeout)
   ═══════════════════════════════════════════════════════════════ */
async function waitForUpdate(cfg, prevSid, timeoutMs = 2500) {
  const s = S();
  const t0 = Date.now();

  while (Date.now() - t0 < timeoutMs) {
    // 1. Có phiên mới → thoát ngay
    if (s.sid && s.sid > prevSid) return true;

    // 2. Socket chết → kích reconnect ngay, không ngồi chờ
    if (!s.connected || !s.ws || s.ws.readyState !== 1) {
      ensureConnected(cfg).catch(() => {});
      // vẫn tiếp tục vòng lặp nhưng rút ngắn sleep để phản ứng nhanh
      await sleep(100);
      continue;
    }

    // 3. Watchdog: data cũ quá 12s → coi như kẹt, kill socket
    if (s.lastMsg && Date.now() - s.lastMsg > 12000) {
      killSocket(s);
      ensureConnected(cfg).catch(() => {});
      await sleep(100);
      continue;
    }

    await sleep(120);
  }

  // Hết thời gian chờ — trả về trạng thái hiện tại (không throw)
  return s.sid && s.sid > prevSid;
}

/* ═══════════════════════════════════════════════════════════════
   ROUTER
   ═══════════════════════════════════════════════════════════════ */
const json = (obj, status = 200) => new Response(JSON.stringify(obj, null, 2), { status, headers: CORS });

export default {
  async fetch(request, env) {
    try {
      const url = new URL(request.url);
      if (request.method === 'OPTIONS') return new Response(null, { status: 204, headers: CORS });

      const cfg = {
        ...CFG,
        USER: (env && env.TX_USER) || url.searchParams.get('user') || CFG.USER,
        PASS: (env && env.TX_PASS) || url.searchParams.get('pass') || CFG.PASS,
      };
      const s = S();

      // ═══ Đảm bảo kết nối ═══
      if (s.hist.size === 0) {
        // Lần đầu: đợi có data (tối đa 7s)
        await ensureConnected(cfg);
        const t0 = Date.now();
        while (s.hist.size === 0 && Date.now() - t0 < 7000) await sleep(200);
      } else {
        // Các lần sau: non-blocking ensure
        ensureConnected(cfg).catch(() => {});
      }

      // Watchdog toàn cục: socket chết quá 20s → force reconnect
      if (s.lastMsg && Date.now() - s.lastMsg > 20000) {
        killSocket(s);
        ensureConnected(cfg).catch(() => {});
      }

      /* ─── ROUTES ─── */
      if (url.pathname === '/') {
        return json({
          ok: true, owner: OWNER, game: GAME_NAME,
          endpoints: ['/health', '/history?limit=30', '/predict', '/thongkedungsai', '/debug']
        });
      }

      if (url.pathname === '/health') {
        return json({
          ok: s.hist.size > 0,
          owner: OWNER, game: GAME_NAME,
          socket: s.connected ? 'CONNECTED' : 'DISCONNECTED',
          ws_state: s.ws ? s.ws.readyState : -1,
          phien_dang_mo: s.sid,
          giay_con_lai: Math.max(0, Math.round(s.rmT / 1000)),
          tong_ky: s.hist.size,
          frames: s.frames,
          last_msg_ago_ms: s.lastMsg ? Date.now() - s.lastMsg : null,
          last_sid_ago_ms: s.lastSidAt ? Date.now() - s.lastSidAt : null
        });
      }

      if (url.pathname === '/debug') {
        return json({
          ok: true,
          token_age_ms: s.token ? Date.now() - s.tokenAt : null,
          ws_state: s.ws ? s.ws.readyState : -1,
          connected: s.connected,
          frames: s.frames,
          last_msg_ago_ms: s.lastMsg ? Date.now() - s.lastMsg : null,
          last_sid_ago_ms: s.lastSidAt ? Date.now() - s.lastSidAt : null,
          sid: s.sid, rmT: s.rmT,
          hist_size: s.hist.size,
          lastErr: s.lastErr
        });
      }

      if (url.pathname === '/history') {
        const arr = histArr();
        const lastSid = arr.length ? arr[arr.length - 1].sid : 0;

        // Chờ sid mới (có timeout bảo vệ, không kẹt)
        await waitForUpdate(cfg, lastSid, 2000);

        const limit = Math.min(1000, Math.max(1, Number(url.searchParams.get('limit') || 30)));
        const out = histArr().slice(-limit).map(shape).reverse();
        return json({
          ok: out.length > 0,
          owner: OWNER, game: GAME_NAME,
          phien_dang_mo: s.sid,
          giay_con_lai: Math.max(0, Math.round(s.rmT / 1000)),
          history: out
        });
      }

      if (url.pathname === '/predict') {
        const arr = histArr();
        const lastSid = arr.length ? arr[arr.length - 1].sid : 0;

        await waitForUpdate(cfg, lastSid, 2000);

        const p = predict();
        if (!p) {
          return json({
            ok: false, error: 'chưa đủ dữ liệu',
            owner: OWNER, game: GAME_NAME,
            hist_size: s.hist.size
          }, 503);
        }
        return json({ ok: true, owner: OWNER, game: GAME_NAME, ...p });
      }

      if (url.pathname === '/thongkedungsai') {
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

      return json({ ok: false, error: 'not found', owner: OWNER, game: GAME_NAME }, 404);

    } catch (error) {
      return json({ ok: false, error: error.message || 'Internal Server Error', owner: OWNER, game: GAME_NAME }, 500);
    }
  }
};
