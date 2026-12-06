/**
 * SUNWIN — Tài Xỉu API (Cloudflare Worker, 1 file, zero deps, no KV)
 */

const CFG = {
  API_URL: "https://api.azhkthg1.net/id",
  WS_URL: "wss://websocket.azhkthg1.net/websocket",
  SECRET: "kUHH2za4EuRjWGPk",
  BRAND: "sun.win",
  PLATFORM_ID: 4,
  USER: "cdmmsunwjn",
  PASS: "Huykhang@123",
  KEEP: 3000,
  OWNER: "@cskhzeuss9",
  GAME: "SUNWIN",
};

const CORS = {
  "Access-Control-Allow-Origin": "*",
  "Access-Control-Allow-Methods": "GET,OPTIONS",
  "Access-Control-Allow-Headers": "*",
  "Content-Type": "application/json; charset=utf-8",
  "Cache-Control": "no-store",
};

const S = () =>
  (globalThis.__TX_WORKER_STATE ??= {
    token: null,
    tokenAt: 0,
    infoObj: null,
    signature: "",
    hist: new Map(), // sid -> { sid, d1, d2, d3 }
    sid: null,
    rmT: 0,
    rmTAt: 0,
    gS: null,
    bets: null,
    connected: false,
    frames: 0,
    lastMsg: 0,
    lastErr: null,
    started: Date.now(),
    polls: 0,
    pendingPred: null, // { phien, du_doan }
    checkedSids: new Set(),
    logsDungSai: [], // [{ phien, du_doan, ket_qua, dung, trang_thai }]
  });

let cfgGlobal = CFG;

function setErr(err) {
  try {
    S().lastErr = String(err?.message || err || "unknown error").slice(0, 240);
  } catch {}
}

/* ----------------------------- md5 ----------------------------- */
function md5(str) {
  const utf8 = unescape(encodeURIComponent(String(str)));
  const bytes = [];
  for (let i = 0; i < utf8.length; i++) bytes.push(utf8.charCodeAt(i));

  const msgLen = bytes.length;
  const bitLen = msgLen * 8;
  bytes.push(0x80);
  while (bytes.length % 64 !== 56) bytes.push(0);

  const hi = Math.floor(bitLen / 4294967296);
  const lo = bitLen >>> 0;
  for (let i = 0; i < 4; i++) bytes.push((lo >>> (8 * i)) & 0xff);
  for (let i = 0; i < 4; i++) bytes.push((hi >>> (8 * i)) & 0xff);

  let a0 = 0x67452301,
    b0 = 0xefcdab89,
    c0 = 0x98badcfe,
    d0 = 0x10325476;

  const S_SHIFT = [
    7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22,
    5, 9, 14, 20, 5, 9, 14, 20, 5, 9, 14, 20, 5, 9, 14, 20,
    4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23,
    6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21,
  ];
  const K = new Array(64)
    .fill(0)
    .map((_, i) => Math.floor(Math.abs(Math.sin(i + 1)) * 4294967296));
  const rotl = (x, c) => ((x << c) | (x >>> (32 - c))) >>> 0;

  for (let off = 0; off < bytes.length; off += 64) {
    const M = [];
    for (let i = 0; i < 16; i++) {
      M[i] =
        bytes[off + i * 4] |
        (bytes[off + i * 4 + 1] << 8) |
        (bytes[off + i * 4 + 2] << 16) |
        (bytes[off + i * 4 + 3] << 24);
    }
    let A = a0,
      B = b0,
      C = c0,
      D = d0;
    for (let i = 0; i < 64; i++) {
      let F, g;
      if (i < 16) {
        F = (B & C) | (~B & D);
        g = i;
      } else if (i < 32) {
        F = (D & B) | (~D & C);
        g = (5 * i + 1) % 16;
      } else if (i < 48) {
        F = B ^ C ^ D;
        g = (3 * i + 5) % 16;
      } else {
        F = C ^ (B | ~D);
        g = (7 * i) % 16;
      }
      F = (F + A + K[i] + M[g]) >>> 0;
      A = D;
      D = C;
      C = B;
      B = (B + rotl(F, S_SHIFT[i])) >>> 0;
    }
    a0 = (a0 + A) >>> 0;
    b0 = (b0 + B) >>> 0;
    c0 = (c0 + C) >>> 0;
    d0 = (d0 + D) >>> 0;
  }

  const hex = (n) =>
    [0, 8, 16, 24]
      .map((s) => ((n >>> s) & 0xff).toString(16).padStart(2, "0"))
      .join("");
  return hex(a0) + hex(b0) + hex(c0) + hex(d0);
}

/* ---------------------------- login ---------------------------- */
async function loginToken(cfg) {
  const ts = String(Date.now());
  const hash = md5(cfg.USER + cfg.PASS + cfg.PLATFORM_ID + ts + cfg.SECRET);
  const body = {
    command: "loginWebHash",
    username: cfg.USER,
    password: cfg.PASS,
    platformId: cfg.PLATFORM_ID,
    advId: "",
    deviceId: "",
    hash,
    brand: cfg.BRAND,
    sessionId: "",
    timestamp: ts,
  };

  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), 8000);

  let res, txt;
  try {
    res = await fetch(cfg.API_URL, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        "User-Agent": "Mozilla/5.0",
        Origin: "https://web.sunwin.bike",
      },
      body: JSON.stringify(body),
      signal: controller.signal,
    });
    txt = await res.text();
  } finally {
    clearTimeout(timer);
  }

  let json;
  try {
    json = JSON.parse(txt);
  } catch {
    throw new Error("login: bad json " + txt.slice(0, 120));
  }

  const d = json && json.data;
  if (!d || !d.wsToken) {
    throw new Error("login fail: " + JSON.stringify(json).slice(0, 160));
  }

  const s = S();
  s.token = d.wsToken;
  s.tokenAt = Date.now();
  s.infoObj = d.info ?? "";
  s.signature = d.signature ?? "";
  return d;
}

/* --------------------------- classify & ingest ---------------------------- */
const isBao = (d1, d2, d3) => d1 === d2 && d2 === d3;
const totalOf = (d1, d2, d3) => d1 + d2 + d3;
const resultOf = (d1, d2, d3) => {
  const t = totalOf(d1, d2, d3);
  if (isBao(d1, d2, d3)) return "BÃO";
  return t >= 12 ? "TÀI" : "XỈU";
};

function shape(r) {
  const d1 = Number(r.d1);
  const d2 = Number(r.d2);
  const d3 = Number(r.d3);
  const sid = Number(r.sid);
  const total = totalOf(d1, d2, d3);
  const res = resultOf(d1, d2, d3);
  return {
    phien: sid,
    xuc_xac: [d1, d2, d3],
    tong: total,
    ket_qua: res,
    tai_xiu: res === "BÃO" ? (total >= 12 ? "TÀI" : "XỈU") : res,
    chan_le: total % 2 === 0 ? "CHẴN" : "LẺ",
    bao: res === "BÃO",
  };
}

function histArr() {
  return [...S().hist.values()].sort((a, b) => a.sid - b.sid);
}

function evaluateRound(s, sid, d1, d2, d3) {
  const shaped = shape({ sid, d1, d2, d3 });
  const actualTX = shaped.tai_xiu;
  if (
    s.pendingPred &&
    Number(s.pendingPred.phien) === Number(sid) &&
    !s.checkedSids.has(Number(sid))
  ) {
    s.checkedSids.add(Number(sid));
    const dung = s.pendingPred.du_doan === actualTX;
    s.logsDungSai.push({
      phien: Number(sid),
      du_doan: s.pendingPred.du_doan,
      ket_qua: actualTX,
      dung,
      trang_thai: dung ? "✅" : "❌",
    });
    if (s.logsDungSai.length > 500) s.logsDungSai.shift();
  }
  if (s.pendingPred && Number(s.pendingPred.phien) === Number(sid)) {
    s.pendingPred = null;
  }
}

function ingest(o, cfg = CFG) {
  if (!o || typeof o !== "object") return;
  const s = S();
  s.frames++;
  s.lastMsg = Date.now();

  if (Array.isArray(o.htr)) {
    for (const r of o.htr) {
      if (!r || typeof r !== "object") continue;
      const sid = Number(r.sid);
      const d1 = Number(r.d1);
      const d2 = Number(r.d2);
      const d3 = Number(r.d3);
      if (!sid || !d1 || !d2 || !d3) continue;
      if (!s.hist.has(sid)) {
        s.hist.set(sid, { sid, d1, d2, d3 });
        evaluateRound(s, sid, d1, d2, d3);
      }
    }
    if (s.hist.size > cfg.KEEP) {
      const keys = [...s.hist.keys()].sort((a, b) => a - b);
      for (const k of keys.slice(0, s.hist.size - cfg.KEEP)) s.hist.delete(k);
    }
  }

  if (o.cmd === 1004 && o.d1 && o.d2 && o.d3) {
    const sid = Number(o.sid || s.sid);
    const d1 = Number(o.d1);
    const d2 = Number(o.d2);
    const d3 = Number(o.d3);
    if (sid && d1 && d2 && d3 && !s.hist.has(sid)) {
      s.hist.set(sid, { sid, d1, d2, d3 });
      evaluateRound(s, sid, d1, d2, d3);
    }
  }

  if (o.sid != null) s.sid = Number(o.sid);
  if (o.rmT != null) {
    s.rmT = Number(o.rmT);
    s.rmTAt = Date.now();
  }
  if (o.gS != null) s.gS = o.gS;
  if (o.gi) s.bets = o.gi;

  const p = predictCompact(cfg);
  if (p && p.phien_tiep_theo) {
    s.pendingPred = {
      phien: p.phien_tiep_theo,
      du_doan: p.du_doan,
    };
  }
}

/* --------------------------- predict (giữ nguyên thuật toán) --------------------------- */
function predict(cfg = CFG) {
  const arr = histArr();
  if (arr.length < 3) return null;
  const s = S();

  const seq = arr.map((r) => shape(r).tai_xiu);
  const last = seq[seq.length - 1];

  let streak = 1;
  for (let i = seq.length - 2; i >= 0 && seq[i] === last; i--) streak++;

  const win = seq.slice(-30);
  let cau = `${streak} tay ${last}`;
  let patternType = "bam";

  let alt = 0;
  for (let i = win.length - 1; i > 0; i--) {
    if (win[i] !== win[i - 1]) alt++;
    else break;
  }

  if (streak >= 3) {
    patternType = "bet";
    cau = `bệt ${last} ${streak} tay`;
  } else if (alt >= 5) {
    patternType = "1-1";
    cau = `cầu 1-1 (so le ${alt} nhịp)`;
  } else if (streak === 2) {
    patternType = "2-2";
    cau = `cầu 2-2 · ${last} 2 tay`;
  } else {
    patternType = "bam";
    cau = `${streak} tay ${last}`;
  }

  const du_doan = streak >= 3 ? (last === "TÀI" ? "XỈU" : "TÀI") : last;

  const freq = seq.slice(-100).filter((x) => x === last).length / Math.min(100, seq.length);
  let conf = 51 + Math.min(streak, 6) * 1.8;
  conf += Math.abs(freq - 0.5) * 12;
  if (patternType === "1-1") conf += 3;
  conf = Math.min(66, Math.max(50, conf));

  return {
    owner: cfg.OWNER,
    game: cfg.GAME,
    ok: true,
    phien_tiep_theo: arr[arr.length - 1].sid + 1,
    du_doan,
    do_tin_cay: Math.round(conf),
    cau_,
    phien_hien_tai: s.sid || arr[arr.length - 1].sid + 1,
  };
}

function predictCompact(cfg = CFG) {
  return predict(cfg);
}

/* ---------------------------- socket sync an toàn cho Worker ---------------------------- */
async function syncSocketSnapshot(cfg) {
  const s = S();

  if (!s.token || Date.now() - s.tokenAt > 9 * 60 * 1000) {
    await loginToken(cfg);
  }

  if (typeof WebSocket === "undefined") {
    throw new Error("WebSocket not available in runtime");
  }

  const wsUrl = `${cfg.WS_URL}?token=${encodeURIComponent(s.token)}`;
  const ws = new WebSocket(wsUrl);

  await new Promise((resolve) => {
    let done = false;
    let pollIv = null;

    const finish = () => {
      if (done) return;
      done = true;
      s.connected = false;
      clearTimeout(hardTimer);
      clearInterval(pollIv);
      try {
        ws.close();
      } catch {}
      resolve();
    };

    const hardTimer = setTimeout(finish, 5500);

    ws.addEventListener("open", () => {
      s.connected = true;
      try {
        const infoField =
          typeof s.infoObj === "string" ? s.infoObj : JSON.stringify(s.infoObj || {});
        ws.send(
          JSON.stringify([
            1,
            "MiniGame",
            cfg.USER,
            cfg.PASS,
            { info: infoField, signature: s.signature || "", pid: cfg.PLATFORM_ID },
          ])
        );
        ws.send(JSON.stringify([6, "MiniGame", "taixiuPlugin", { cmd: 1005 }]));
        s.polls++;
      } catch (e) {
        setErr("ws send: " + (e?.message || e));
      }

      pollIv = setInterval(() => {
        try {
          if (ws.readyState === 1) {
            ws.send(JSON.stringify([6, "MiniGame", "taixiuPlugin", { cmd: 1005 }]));
            s.polls++;
          }
        } catch {}
      }, 1500);
    });

    ws.addEventListener("message", (ev) => {
      try {
        const raw = typeof ev.data === "string" ? ev.data : String(ev.data || "");
        const j = JSON.parse(raw);
        if (Array.isArray(j) && j[1] && typeof j[1] === "object") {
          ingest(j[1], cfg);
          if (Array.isArray(j[1].htr) && j[1].htr.length > 0) {
            setTimeout(finish, 350);
          }
        }
      } catch {}
    });

    ws.addEventListener("error", (ev) => {
      setErr("ws error: " + (ev?.message || "connection failed"));
      finish();
    });

    ws.addEventListener("close", () => {
      finish();
    });
  });
}

function remainSec(s) {
  if (!s.rmT || !s.rmTAt) return Math.max(0, Math.round((s.rmT || 0) / 1000));
  const left = s.rmT - (Date.now() - s.rmTAt);
  return Math.max(0, Math.round(left / 1000));
}

const json = (obj, status = 200) =>
  new Response(JSON.stringify(obj, null, 2), { status, headers: CORS });

function normalizeRoute(rawPathname) {
  let decoded = rawPathname || "/";
  try {
    decoded = decodeURIComponent(decoded);
  } catch {}
  return decoded.replace(/\s+/g, "").replace(/\/+$/, "").toLowerCase() || "/";
}

export default {
  async fetch(request, env) {
    try {
      const url = new URL(request.url);
      const pathname = normalizeRoute(url.pathname);

      if (request.method === "OPTIONS") {
        return new Response(null, { status: 204, headers: CORS });
      }

      const cfg = {
        ...CFG,
        USER: (env && env.TX_USER) || url.searchParams.get("user") || CFG.USER,
        PASS: (env && env.TX_PASS) || url.searchParams.get("pass") || CFG.PASS,
        BRAND: (env && env.TX_BRAND) || CFG.BRAND,
        PLATFORM_ID: Number((env && env.TX_PID) || CFG.PLATFORM_ID),
        KEEP: Math.max(100, Number((env && env.TX_KEEP) || CFG.KEEP)),
        OWNER: (env && env.TX_OWNER) || CFG.OWNER,
        GAME: (env && env.TX_GAME) || CFG.GAME,
      };
      cfgGlobal = cfg;

      const qt = url.searchParams.get("token");
      if (qt) {
        const s = S();
        s.token = qt;
        s.tokenAt = Date.now();
      }

      if (pathname === "/") {
        return json({
          owner: cfg.OWNER,
          game: cfg.GAME,
          ok: true,
          endpoints: ["/predict", "/history", "/thongkedungsai"],
        });
      }

      const isPredictRoute = ["/predict", "/dudoan", "/ba"].includes(pathname);
      const isHistoryRoute = ["/history", "/lichsu"].includes(pathname);
      const isStatsRoute = ["/thongkedungsai", "/thongke"].includes(pathname);

      const s = S();

      if (isPredictRoute || isHistoryRoute || isStatsRoute) {
        try {
          await syncSocketSnapshot(cfg);
        } catch (err) {
          setErr(err);
        }
      }

      if (isPredictRoute) {
        const p = predictCompact(cfg);
        if (!p) {
          return json(
            {
              owner: cfg.OWNER,
              game: cfg.GAME,
              ok: false,
              error: s.lastErr || "chưa đủ dữ liệu, thử lại sau 2-3s",
            },
            503
          );
        }
        return json(p);
      }

      if (isHistoryRoute) {
        const limit = Math.min(2000, Math.max(1, Number(url.searchParams.get("limit") || 50)));
        const arr = histArr().slice(-limit).map(shape);
        return json({
          owner: cfg.OWNER,
          game: cfg.GAME,
          ok: true,
          realtime: true,
          cap_nhat_luc: new Date().toISOString(),
          phien_hien_tai: s.sid,
          giay_con_lai: remainSec(s),
          tong_ky: arr.length,
          history: arr,
          last_err: s.lastErr,
        });
      }

      if (isStatsRoute) {
        const list = s.logsDungSai.map((item, idx) => ({
          "#": idx + 1,
          phien: item.phien,
          du_doan: item.du_doan,
          ket_qua: item.ket_qua,
          trang_thai: item.trang_thai,
        }));
        const win = s.logsDungSai.filter((x) => x.dung).length;
        const loss = s.logsDungSai.filter((x) => !x.dung).length;

        return json({
          owner: cfg.OWNER,
          game: cfg.GAME,
          ok: true,
          win,
          loss,
          data: list,
          last_err: s.lastErr,
        });
      }

      return json(
        {
          owner: cfg.OWNER,
          game: cfg.GAME,
          ok: false,
          error: "not found",
        },
        404
      );
    } catch (err) {
      return json(
        {
          owner: CFG.OWNER,
          game: CFG.GAME,
          ok: false,
          error: String(err?.message || err || "internal error"),
        },
        500
      );
    }
  },
};
