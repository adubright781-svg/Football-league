"use strict";
/* eFootball League Hub server — zero dependencies (Node 18+).
   - Email sign-up with a 6-digit verification code (sent through Resend)
   - Sign-in alert email on every login
   - Shared league state (matches, chat, notifications) pushed live to everyone via Server-Sent Events */
const http = require("http"), fs = require("fs"), path = require("path"), crypto = require("crypto");

const PORT = process.env.PORT || 3000;
const DATA_DIR = process.env.DATA_DIR || path.join(__dirname, "data");
const RESEND_KEY = process.env.RESEND_API_KEY || "";
const FROM = process.env.FROM_EMAIL || "";
const SITE = process.env.SITE_NAME || "eFootball League Hub";
let SECRET = process.env.SESSION_SECRET || "";
if (!SECRET) { SECRET = crypto.randomBytes(32).toString("hex"); console.warn("[warn] SESSION_SECRET not set: everyone is signed out whenever the server restarts."); }
if (!RESEND_KEY || !FROM) console.warn("[warn] RESEND_API_KEY / FROM_EMAIL not set: emails are printed to this console instead of being sent.");

/* ---------- storage (JSON file) ---------- */
fs.mkdirSync(DATA_DIR, { recursive: true });
const DB_FILE = path.join(DATA_DIR, "db.json");
const uid = () => crypto.randomBytes(6).toString("hex");
const START_COINS = 1000, MIN_STAKE = 10, MAX_STAKE = 500;
const LEAGUE_SIZE = 15, UCL_SPOTS = 5, COPA_SPOTS = 5, RELEGATED = 3;
let db = { users: [], state: { players: [], div: {}, season: 1, cups: {}, history: [], bets: [], matches: [], chat: [], notifs: [] } };
try { db = Object.assign(db, JSON.parse(fs.readFileSync(DB_FILE, "utf8"))); } catch (e) {}
if (!Array.isArray(db.users)) db.users = [];
if (!db.state || typeof db.state !== "object") db.state = { players: [], div: {}, season: 1, cups: {}, history: [], bets: [], matches: [], chat: [], notifs: [] };
function normalise() {
  const st = db.state; st.players = st.players || []; st.matches = st.matches || []; st.chat = st.chat || []; st.notifs = st.notifs || [];
  st.bets = st.bets || []; st.div = st.div || {}; st.stream = st.stream || ""; if (typeof st.banner !== "string") st.banner = "🔥 Welcome to the eFootball League! Play your matches, win the table and climb the leagues."; st.season = st.season || 1; st.cups = st.cups || {}; st.history = st.history || [];
  st.matches.forEach(m => { m.comp = m.comp || "FR"; m.season = m.season || 1; });
  const cnt = {}; st.players.forEach(p => { if (st.div[p]) cnt[st.div[p]] = (cnt[st.div[p]] || 0) + 1; });
  st.players.forEach(p => { if (!st.div[p]) { let d = 1; while ((cnt[d] || 0) >= LEAGUE_SIZE) d++; st.div[p] = d; cnt[d] = (cnt[d] || 0) + 1; } });
}
normalise();
/* optional shared store: set REDIS_URL (e.g. a Render Key Value instance) so data survives restarts without a disk */
const REDIS_URL = process.env.REDIS_URL || "";
function redisCmd(args) {
  return new Promise((resolve, reject) => {
    const u = new URL(REDIS_URL), net = require("net"), tls = require("tls");
    const sock = (u.protocol === "rediss:" ? tls : net).connect({ host: u.hostname, port: +u.port || 6379, servername: u.hostname });
    const enc = a => Buffer.concat([Buffer.from("*" + a.length + "\r\n")].concat(a.map(x => { const b = Buffer.from(String(x)); return Buffer.concat([Buffer.from("$" + b.length + "\r\n"), b, Buffer.from("\r\n")]); })));
    const cmds = []; if (u.password) cmds.push(u.username ? ["AUTH", decodeURIComponent(u.username), decodeURIComponent(u.password)] : ["AUTH", decodeURIComponent(u.password)]);
    cmds.push(args); let buf = Buffer.alloc(0), got = 0, last = null, done = false;
    const finish = (err, v) => { if (done) return; done = true; clearTimeout(t); sock.destroy(); err ? reject(err) : resolve(v); };
    const t = setTimeout(() => finish(new Error("redis timeout")), 10000);
    // parse one reply from buf; returns [value, rest] or null if incomplete
    function parse(b) {
      const i = b.indexOf("\r\n"); if (i < 0) return null;
      const t0 = String.fromCharCode(b[0]), line = b.slice(1, i).toString();
      if (t0 === "+" || t0 === ":") return [line, b.slice(i + 2)];
      if (t0 === "-") return [new Error(line), b.slice(i + 2)];
      if (t0 === "$") { const n = +line; if (n < 0) return [null, b.slice(i + 2)]; if (b.length < i + 2 + n + 2) return null; return [b.slice(i + 2, i + 2 + n).toString("utf8"), b.slice(i + 2 + n + 2)]; }
      return [new Error("bad redis reply"), b.slice(i + 2)];
    }
    sock.on("error", e => finish(e));
    sock.on("connect", () => { for (const c of cmds) sock.write(enc(c)); });
    sock.on("data", d => {
      buf = Buffer.concat([buf, d]);
      for (;;) { const r = parse(buf); if (!r) break; buf = r[1]; got++; last = r[0]; if (last instanceof Error) return finish(last); if (got === cmds.length) return finish(null, last); }
    });
  });
}
let saveT = null, remoteBusy = false, remoteDirty = false;
async function pushRemote() {
  if (!REDIS_URL) return;
  if (remoteBusy) { remoteDirty = true; return; }
  remoteBusy = true;
  try { await redisCmd(["SET", "efl:db", JSON.stringify(db)]); } catch (e) { console.error("remote save failed", e.message); }
  remoteBusy = false; if (remoteDirty) { remoteDirty = false; pushRemote(); }
}
async function loadRemote() {
  if (!REDIS_URL) return;
  try {
    const v = await redisCmd(["GET", "efl:db"]);
    if (v) { const j = JSON.parse(v); if (j && typeof j === "object") { db.users = Array.isArray(j.users) ? j.users : []; db.resetToken = j.resetToken || ""; if (j.state && typeof j.state === "object") { Object.keys(db.state).forEach(k => delete db.state[k]); Object.assign(db.state, j.state); } normalise(); console.log("Loaded data from shared store: " + db.users.length + " users"); } }
    else console.log("Shared store is empty, starting fresh.");
  } catch (e) { console.error("remote load failed", e.message); }
}
function save() {
  clearTimeout(saveT);
  saveT = setTimeout(() => { try { fs.writeFileSync(DB_FILE + ".tmp", JSON.stringify(db)); fs.renameSync(DB_FILE + ".tmp", DB_FILE); } catch (e) { console.error("save failed", e.message); } pushRemote(); }, 200);
}

/* ---------- installable app (PWA) assets ---------- */
const ICONS = {'i192': 'iVBORw0KGgoAAAANSUhEUgAAAMAAAADACAYAAABS3GwHAAAGh0lEQVR42u3dQW7cOBCFYTXRO2fjwLnB7H2HHGSukDvlIDmE17lBAK+y71n1wDDcbnWLkqpY3w9kExuGRL7HVyQl6vDw9HiaAvHPr38njMvv7z9DXc9hTwMQO/Y2xeYGIHpEMsNmBiB8RDTC6gYgfEQ2wmoGIHxkMEJ3AxA+MhmhET8y0VtjXRKA8JE1DRrxo3IaNOJHZRM04kdlEzTiR2UTNOJHZRM04kdlEzTiR2UTNOJHZRM04kdlEzTNhMo0oz8qp0AjflQ2gRIISiCjP6qmgASABDD6o2oKSABIAKM/qqaABIAEMPqjagpIAEgAoLQBlD+oWgZJAEgAoCpHTTCFPr1MecoApU8w/uhvMkU/Ds8vP06aIff3rhhCAoQV/d8/rxd/9uXb16u/9/Z35lwTMzDAbqL/TOz38tHf/MwUzMAAmwl/DcHfY4pLhjhfPyMwQHrRz72mj8wgFSb7AEvE//fP6///onPtWqN9qFoCBBd+Zs7X/z4VlEYMMLTwGUEJdJf4s5Q5S8sjZVHhBLgk/Ep8lAhV06AR/+tUFWlQyADvO3b0cmdJWVTJBEejPs5tUrEkasSPyiVRU/KgcknUqogfy9JgVBM04kdlEzTiR2UTNOJHZRM04kdlEzTiR2UTtNHXsaGNhzXA2xGI+PcxQfYUaI4kQeW+aOp+VJ4PNDUpKrd9U/ej8nygqTVRuY+a+EXlvmhKH1QuhRyMhcnJcEZ/FE2BZlKFyn3XTLZQuY/MAWAOoPZH1bmA06F34KMz/M//x+gSYOjR/9o3v+Z8E0wKmAOkFP5ccY9iAgmAuwV9i2EwmAFGWvtfKuJRTBC1T4/ZRJRlPtBTuF++fS153wyQ1AxriCDyKlHmlDo8v/w4ZVn9udTQkUSxhRii3O/c/nj7e9GOWz9mXVp726gRUmHLUXDPkijDIFRiI+zSlw/3MMMeJcCWJdFn95d9j+Y40obL1maIUPuulQYjiz7sHKDn7u/aHRht4rf2PfXsj0jzgGOFB7J6J0PEVY97S6IqI33ph+HmmGFOZ2dY7ptbEo02mWWAlVeSMq11XzIB0TPAzStJ08CPYHj0OtCzQHs+/nz+MmIFQex1r1Efj/ZCzA3zBe/pSgAveLsHBgAYAGAAZZBrZwCAAQAGUAa5ZgYAGABgAGWQa2UAgAEABlAGuUYGABjgA96+KO1Q2GnoA4IjvRQvASABMEaNrf5nAIABgJQGyDIRjlhqRC5/Ip8OLQEgAQAGQNqSw+rPQAawITbZAJMAAAMANQ2QoQyKdF0Z2ihi+TNNzgZNOxE1P1IChRlx91iFmfsJWSQ1QNQyKLLQorZT1PJHAnQQ2J5r8Nm/ZMMAySfDETagIm6CZRn9JUCyut98oLgB9urYjILSVoMYIGKEehw6b9+lTIA95wKRS59opVCm2t8coMhmk/nAIAaIsCLkYKyxRv/UCbC2CTKVPnuXQplTJpUBthpZRiwbtrqnTKN/ygRYuxSKttsbfZc4a+kzzCR47ZHNVyLHTsqUBng/0vTqiMx1/9bzgfd/J+PonzoBejd4peXC3veaVfzpS6A15wMjnbTQ+16y1/3DboTda4IRS5+1SqHRkjK9AZbOByrvlC5tq+yj/zAJ0HNSPPIhU0vubUTxD1UC3WOCCqVPj1JoVPEPNwe4xQQeEruvnUYS/5BPg84xwSi7vWvvEo8u/mEfh761HKp4uOy1e64g/mmapsPzy4/TqJ38+/tPJyt3WAkaVfzDvxAzcsdpQwmwOA2cq385BaoMHq3ySGYlqLb4y70TzATEX7YEUhIRvlMhZqTByIlw6f4qLxaUTYA5y6WjJMIlU1slY4ChjUD4SqAua97n0iFDeXTtWolfAnTbSY6SDNeMSfQMsPojFVsaYm4SET4D7GaGXqa4tewiegYIawbP6wQ0wMPT40kD5jKE/urXX74TvLIwl5qC2CcfyvY4MSb7AAADAP0NEGU1A9h6wUICQAIA5Q2gDELF/RoJAAkgBVB1t14CQAJIAVR9VksCQAJIAVR9UlcCQAJIAVR9T6NleOMJWOslJSUQlEBSAFVfUW2ZXv4Ger+f3bKdgAD01GrLeAwI0EujLetZOEAPbbbMB0IBSzXZsp+KBizRYhvhaEAQ/27vBDMBMh9FeXh4ejw5BQ1Vz2BtI56WDOLfJQGkAbKdvL2aARgBGaqK1Q3ACIhcTm9mAEZAxHnk5gZgBkRaPNnVAExB7HvzH51gzw6ay+3dAAAAAElFTkSuQmCC', 'i512': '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', 'm512': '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', 'a180': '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'};
const MANIFEST = JSON.stringify({ name: "eFootball League Hub", short_name: "League Hub", description: "Live scores, league table and chat for your eFootball league.", start_url: "/", scope: "/", display: "standalone", orientation: "portrait", background_color: "#0b1411", theme_color: "#0b1411",
  icons: [{ src: "/icon-192.png", sizes: "192x192", type: "image/png", purpose: "any" }, { src: "/icon-512.png", sizes: "512x512", type: "image/png", purpose: "any" }, { src: "/icon-maskable.png", sizes: "512x512", type: "image/png", purpose: "maskable" }] });
const SW = "self.addEventListener('install',e=>self.skipWaiting());self.addEventListener('activate',e=>e.waitUntil(self.clients.claim()));self.addEventListener('fetch',e=>{});";
const ASSETS = {
  "/manifest.webmanifest": ["application/manifest+json", MANIFEST],
  "/sw.js": ["application/javascript", SW],
  "/icon-192.png": ["image/png", Buffer.from(ICONS.i192, "base64")],
  "/icon-512.png": ["image/png", Buffer.from(ICONS.i512, "base64")],
  "/icon-maskable.png": ["image/png", Buffer.from(ICONS.m512, "base64")],
  "/apple-touch-icon.png": ["image/png", Buffer.from(ICONS.a180, "base64")]
};

/* ---------- helpers ---------- */
const DISPOSABLE = ["mailinator.com","10minutemail.com","guerrillamail.com","tempmail.com","temp-mail.org","yopmail.com","trashmail.com","throwawaymail.com","getnada.com","sharklasers.com","maildrop.cc","dispostable.com"];
const TYPOS = {"gmial.com":"gmail.com","gamil.com":"gmail.com","gmail.con":"gmail.com","gmail.co":"gmail.com","gmai.com":"gmail.com","yahooo.com":"yahoo.com","yaho.com":"yahoo.com","yahoo.con":"yahoo.com","hotmial.com":"hotmail.com","hotmail.con":"hotmail.com","outlok.com":"outlook.com","outlook.con":"outlook.com","icloud.con":"icloud.com"};
function checkEmail(v) {
  const e = String(v || "").trim().toLowerCase();
  const m = /^([a-z0-9][a-z0-9._%+-]{0,63})@((?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z]{2,24})$/.exec(e);
  if (!m || e.includes("..") || m[1].endsWith(".")) return { ok: false, msg: "That email address doesn't look valid." };
  if (TYPOS[m[2]]) return { ok: false, msg: "Did you mean " + m[1] + "@" + TYPOS[m[2]] + "?" };
  if (DISPOSABLE.includes(m[2])) return { ok: false, msg: "Disposable email addresses aren't allowed." };
  return { ok: true, email: e };
}
const esc = s => String(s).replace(/[&<>"']/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const sign = v => crypto.createHmac("sha256", SECRET).update(v).digest("base64url");
function makeToken(id) { const p = id + "." + (Date.now() + 30 * 864e5); return p + "." + sign(p); }
function readToken(t) {
  const x = String(t || "").split("."); if (x.length !== 3) return null;
  const a = Buffer.from(sign(x[0] + "." + x[1])), b = Buffer.from(x[2]);
  if (a.length !== b.length || !crypto.timingSafeEqual(a, b) || +x[1] < Date.now()) return null;
  return x[0];
}
const scrypt = (pw, salt) => new Promise((res, rej) => crypto.scrypt(pw, salt, 64, (e, k) => e ? rej(e) : res(k.toString("hex"))));
const codeHash = (code, id) => crypto.createHash("sha256").update(code + ":" + id + ":" + SECRET).digest("hex");

const hits = new Map();
function limited(ip, key, max, winMs) {
  const k = key + "|" + ip, now = Date.now(), a = (hits.get(k) || []).filter(t => now - t < winMs);
  a.push(now); hits.set(k, a); return a.length > max;
}
const fails = new Map();
const failCount = (key, win) => { const now = Date.now(), a = (fails.get(key) || []).filter(t => now - t < win); fails.set(key, a); return a.length; };
const addFail = key => { const a = fails.get(key) || []; a.push(Date.now()); fails.set(key, a); };
setInterval(() => { const now = Date.now(); for (const [k, a] of hits) if (!a.some(t => now - t < 3600e3)) hits.delete(k); for (const [k, a] of fails) if (!a.some(t => now - t < 3600e3)) fails.delete(k); }, 600e3).unref();

async function sendMail(to, subject, text, html) {
  if (!RESEND_KEY || !FROM) { console.log("\n[email:dev] to=" + to + "\nsubject: " + subject + "\n" + text + "\n"); return true; }
  try {
    const r = await fetch("https://api.resend.com/emails", {
      method: "POST", headers: { Authorization: "Bearer " + RESEND_KEY, "Content-Type": "application/json" },
      body: JSON.stringify({ from: FROM, to: [to], subject, text, html })
    });
    if (!r.ok) { console.error("Resend error", r.status, (await r.text().catch(() => "")).slice(0, 300)); return false; }
    return true;
  } catch (e) { console.error("Resend request failed:", e.message); return false; }
}
const wrap = body => '<div style="font-family:system-ui,sans-serif;max-width:480px;margin:auto;padding:24px;background:#0b1411;color:#eaf4ee;border-radius:16px">' +
  '<h2 style="margin:0 0 12px;color:#2fd26f">⚽ ' + esc(SITE) + "</h2>" + body + "</div>";
function sendCode(u) {
  const code = String(crypto.randomInt(0, 1000000)).padStart(6, "0");
  u.code = { h: codeHash(code, u.id), exp: Date.now() + 10 * 60e3, tries: 0 }; save();
  return sendMail(u.email, "Your " + SITE + " verification code: " + code,
    "Hi " + u.name + ",\n\nYour verification code is " + code + ". It expires in 10 minutes.\n\nIf you didn't sign up, ignore this email.",
    wrap("<p>Hi " + esc(u.name) + ",</p><p>Your verification code is</p><p style=\"font-size:34px;font-weight:800;letter-spacing:6px;color:#ffd23f\">" + code +
      "</p><p style=\"color:#8fa89a\">It expires in 10 minutes. If you didn't sign up, ignore this email.</p>"));
}
function sendSigninAlert(u, req) {
  const when = new Date().toUTCString(), ua = String(req.headers["user-agent"] || "unknown device").slice(0, 90);
  return sendMail(u.email, "New sign-in to " + SITE,
    "Hi " + u.name + ",\n\nYou signed in to " + SITE + " on " + when + ".\nDevice: " + ua + "\n\nIf this wasn't you, reply to this email right away.",
    wrap("<p>Hi " + esc(u.name) + ",</p><p>You signed in on <b>" + esc(when) + "</b>.</p><p style=\"color:#8fa89a\">Device: " + esc(ua) +
      "</p><p>If this wasn't you, reply to this email right away.</p>"));
}

/* ---------- league state ---------- */
const clean = (v, n) => String(v == null ? "" : v).replace(/[\u0000-\u001f]/g, " ").slice(0, n);
const num = (v, lo, hi, d = 0) => { v = Number(v); return Number.isFinite(v) ? Math.min(hi, Math.max(lo, v)) : d; };
function newMatch(home, away, comp, season) { return { id: uid(), home, away, comp, season, ko: 0, hs: 0, as: 0, status: "upcoming", min: 0, real: 0, clock: null, events: [], stream: "" }; }
const members = d => db.state.players.filter(p => db.state.div[p] === d);
function assignDiv(name) { for (let d = 1; ; d++) if (members(d).length < LEAGUE_SIZE) { db.state.div[name] = d; return d; } }
function adminName() { const u = db.users.filter(x => x.verified).sort((a, b) => a.created - b.created)[0]; return u ? u.name : ""; }
function roundRobin() {
  const st = db.state;
  [...new Set(st.players.map(p => st.div[p]))].forEach(d => {
    const list = members(d), comp = "L" + d;
    if (list.length < LEAGUE_SIZE) return; // a league only starts once it has all its players
    for (let i = 0; i < list.length; i++) for (let j = i + 1; j < list.length; j++)
      if (!st.matches.some(x => x.comp === comp && x.season === st.season && ((x.home === list[i] && x.away === list[j]) || (x.home === list[j] && x.away === list[i])))) st.matches.push(newMatch(list[i], list[j], comp, st.season));
  });
  scheduleMatches(Date.now() + 30 * 60000);
}
/* kick-off times: weekday evenings, weekend mornings, one match per slot (one live stream). Uses the server's TZ setting. */
const WEEKDAY_SLOTS = ["18:00", "18:30", "19:00", "19:30", "20:00", "20:30", "21:00", "21:30"], WEEKEND_SLOTS = ["08:00", "08:30", "09:00", "09:30", "10:00", "10:30", "11:00", "11:30"];
function slotsOn(day) {
  const dow = day.getDay(), list = dow === 0 || dow === 6 ? WEEKEND_SLOTS : WEEKDAY_SLOTS;
  return list.map(t => { const p = t.split(":"); return new Date(day.getFullYear(), day.getMonth(), day.getDate(), +p[0], +p[1]).getTime(); });
}
function nextFreeSlot(from, taken) {
  const day = new Date(from); day.setHours(0, 0, 0, 0);
  for (let i = 0; i < 500; i++) { for (const t of slotsOn(day)) if (t > from && !taken.has(t)) return t; day.setDate(day.getDate() + 1); }
  return 0;
}
function scheduleMatches(from) {
  const st = db.state, taken = new Set(st.matches.filter(m => m.ko && m.status !== "done").map(m => m.ko));
  const rank = c => /^L\d+$/.test(c) ? +c.slice(1) : c === "UCL" ? 100 : c === "COPA" ? 101 : 102;
  st.matches.filter(m => m.season === st.season && m.status === "upcoming" && !m.ko).sort((a, b) => rank(a.comp) - rank(b.comp))
    .forEach(m => { const t = nextFreeSlot(from, taken); if (t) { m.ko = t; taken.add(t); } });
}
function cleanMatch(m) {
  if (!m || typeof m !== "object") return null;
  const status = ["upcoming", "live", "done"].includes(m.status) ? m.status : "upcoming";
  const c = m.clock && typeof m.clock === "object" ? { base: num(m.clock.base, 0, 90), since: num(m.clock.since, 0, 9e15), speed: num(m.clock.speed, 0.1, 60, 9), running: !!m.clock.running } : null;
  return {
    id: clean(m.id, 16) || uid(), home: clean(m.home, 24), away: clean(m.away, 24), comp: /^(L\d{1,2}|UCL|COPA|FR)$/.test(m.comp) ? m.comp : "FR", season: Math.round(num(m.season, 1, 999, 1)), ko: Math.round(num(m.ko, 0, 4102444800000, 0)), hs: num(m.hs, 0, 99), as: num(m.as, 0, 99), status,
    min: num(m.min, 0, 90), real: num(m.real, 0, 1e9), speed: num(m.speed, 0.1, 60, 9), clock: status === "live" ? c : null,
    stream: /^https:\/\//i.test(m.stream || "") ? clean(m.stream, 300) : "",
    events: (Array.isArray(m.events) ? m.events : []).slice(0, 80).map(e => e && ({ id: clean(e.id, 16) || uid(), min: num(e.min, 0, 120), side: e.side === "a" ? "a" : "h", scorer: clean(e.scorer, 30), team: clean(e.team, 24) })).filter(Boolean)
  };
}
function publicState() { return Object.assign({}, db.state, { online: clients.size, admin: adminName() }); }
const clients = new Set();
function pushState() { const d = "data: " + JSON.stringify(publicState()) + "\n\n"; for (const r of clients) { try { r.write(d); } catch (e) { clients.delete(r); } } }
function addPlayer(name) {
  if (!db.state.players.some(p => p.toLowerCase() === name.toLowerCase())) { assignDiv(name); db.state.players.push(name); roundRobin(); }
  db.state.notifs.unshift({ id: uid(), t: Date.now(), text: "👋 " + name + " joined League " + db.state.div[name] });
  db.state.notifs = db.state.notifs.slice(0, 60); save(); pushState();
}
/* ---------- demo betting with play coins (no real money) ---------- */
function teamForm(st, p) {
  let P = 0, Pts = 0;
  st.matches.forEach(x => { if (x.status !== "done" || x.season !== st.season || (x.home !== p && x.away !== p)) return; P++; const gf = x.home === p ? x.hs : x.as, ga = x.home === p ? x.as : x.hs; Pts += gf > ga ? 3 : gf === ga ? 1 : 0; });
  return (Pts + 1.5) / (P + 1);
}
function oddsFor(st, m) {
  const ra = teamForm(st, m.home), rb = teamForm(st, m.away), pd = 0.22;
  const pa = (1 - pd) * ra / (ra + rb), pb = (1 - pd) * rb / (ra + rb);
  const f = p => Math.min(15, Math.max(1.15, Math.round(0.9 / p * 100) / 100));
  return { H: f(pa), D: f(pd), A: f(pb) };
}
function balanceOf(name) {
  let b = START_COINS;
  db.state.bets.forEach(x => { if (x.user !== name) return; if (x.kind === "refill") b += x.amount; else { b -= x.stake; if (x.settled && x.won) b += x.payout; } });
  return b;
}
function placeBet(user, matchId, pick, stake, now) {
  const st = db.state, m = st.matches.find(x => x.id === matchId);
  if (!m || m.status !== "upcoming" || (m.ko && now >= m.ko)) return { ok: false, error: "Betting is closed for that match." };
  if (m.home === user || m.away === user) return { ok: false, error: "You can't bet on your own match." };
  if (!["H", "D", "A"].includes(pick)) return { ok: false, error: "Pick home, draw or away." };
  if (!Number.isInteger(stake) || stake < MIN_STAKE || stake > MAX_STAKE) return { ok: false, error: "Stake must be a whole number from " + MIN_STAKE + " to " + MAX_STAKE + " coins." };
  if (stake > balanceOf(user)) return { ok: false, error: "Not enough coins." };
  if (st.bets.some(x => x.user === user && x.matchId === matchId && x.kind !== "refill")) return { ok: false, error: "You already bet on this match." };
  st.bets.push({ id: uid(), t: now, user, matchId, home: m.home, away: m.away, pick, stake, odds: oddsFor(st, m)[pick], settled: false, won: false, payout: 0 });
  st.bets = st.bets.slice(-1500); return { ok: true };
}
function refill(user, now) {
  if (balanceOf(user) >= MIN_STAKE || db.state.bets.some(x => x.user === user && x.kind !== "refill" && !x.settled)) return { ok: false, error: "You can refill when you have under " + MIN_STAKE + " coins and no open bets." };
  db.state.bets.push({ id: uid(), t: now, user, kind: "refill", amount: 100 }); return { ok: true };
}
function settleMatch(m) {
  const st = db.state, res = m.hs > m.as ? "H" : m.hs < m.as ? "A" : "D"; let n = 0;
  st.bets.forEach(x => {
    if (x.matchId !== m.id || x.settled || x.kind === "refill") return;
    x.settled = true; x.won = x.pick === res; x.payout = x.won ? Math.floor(x.stake * x.odds) : 0;
    if (x.won && n++ < 3) st.notifs.unshift({ id: uid(), t: Date.now(), text: "💰 " + x.user + " won " + x.payout + " coins on " + m.home + " v " + m.away });
  });
  st.notifs = st.notifs.slice(0, 60);
}
function cleanHist(x) {
  const ch = {}; if (x && x.champions && typeof x.champions === "object") Object.keys(x.champions).slice(0, 60).forEach(k => { if (/^L\d{1,2}$/.test(k)) ch[k] = clean(x.champions[k], 24); });
  return { season: Math.round(num(x && x.season, 1, 999, 1)), champions: ch, ucl: clean(x && x.ucl, 24), copa: clean(x && x.copa, 24) };
}
function mergeFromClient(me, isAdmin, s) {
  const st = db.state;
  if (isAdmin) {
    (Array.isArray(s.players) ? s.players : []).slice(0, 400).forEach(p => { p = clean(p, 24).trim(); if (p.length >= 2 && !st.players.some(x => x.toLowerCase() === p.toLowerCase())) { assignDiv(p); st.players.push(p); } });
    if (s.div && typeof s.div === "object") Object.keys(s.div).forEach(k => { if (st.players.includes(k)) { const d = Math.floor(Number(s.div[k])); if (d >= 1 && d <= 50) st.div[k] = d; } });
    if (typeof s.banner === "string") st.banner = clean(s.banner, 140).trim();
    if (typeof s.stream === "string") st.stream = /^https:\/\//i.test(s.stream) ? clean(s.stream, 300) : "";
    if (Number.isInteger(s.season) && s.season >= 1 && s.season <= 999) st.season = s.season;
    if (s.cups && typeof s.cups === "object") { const c = {}; ["UCL", "COPA"].forEach(k => { if (Array.isArray(s.cups[k])) c[k] = s.cups[k].filter(n => st.players.includes(n)).slice(0, 400); }); st.cups = c; }
    if (Array.isArray(s.history)) st.history = s.history.slice(0, 20).map(cleanHist);
  }
  if (Array.isArray(s.matches)) {
    const byId = new Map(st.matches.map(m => [m.id, m]));
    s.matches.slice(0, 800).map(cleanMatch).filter(m => m && m.home && m.away).forEach(m => {
      const cur = byId.get(m.id);
      if (cur) { if (!isAdmin) { m.home = cur.home; m.away = cur.away; m.comp = cur.comp; m.season = cur.season; m.ko = cur.ko; } const was = cur.status; Object.assign(cur, m); if (was !== "done" && cur.status === "done") settleMatch(cur); }
      else if (isAdmin && st.players.includes(m.home) && st.players.includes(m.away) && !st.matches.some(x => x.comp === m.comp && x.season === m.season && ((x.home === m.home && x.away === m.away) || (x.home === m.away && x.away === m.home)))) { st.matches.push(m); byId.set(m.id, m); }
    });
    st.matches = st.matches.slice(-800);
  }
  const seen = new Set(st.chat.map(m => m.id));
  (Array.isArray(s.chat) ? s.chat : []).slice(-30).forEach(m => {
    if (m && typeof m.id === "string" && !seen.has(m.id) && m.user === me && typeof m.text === "string" && m.text.trim())
      { st.chat.push({ id: clean(m.id, 16), user: me, text: clean(m.text, 280), t: Date.now() }); seen.add(m.id); }
  });
  st.chat = st.chat.slice(-150);
  const nseen = new Set(st.notifs.map(n => n.id)); let added = 0;
  (Array.isArray(s.notifs) ? s.notifs : []).slice(0, 10).forEach(n => {
    if (added < 6 && n && typeof n.id === "string" && !nseen.has(n.id) && typeof n.text === "string") { st.notifs.unshift({ id: clean(n.id, 16), t: Date.now(), text: clean(n.text, 200) }); nseen.add(n.id); added++; }
  });
  st.notifs = st.notifs.slice(0, 60);
  save(); pushState();
}

/* ---------- http ---------- */
function readBody(req, max = 300e3) {
  return new Promise((res, rej) => {
    let n = 0; const ch = [];
    req.on("data", c => { n += c.length; if (n > max) { rej(new Error("too large")); req.destroy(); } else ch.push(c); });
    req.on("end", () => { try { res(JSON.parse(Buffer.concat(ch).toString() || "{}")); } catch (e) { rej(new Error("bad json")); } });
    req.on("error", rej);
  });
}
const cookieOf = (req, k) => { const m = new RegExp("(?:^|; )" + k + "=([^;]*)").exec(req.headers.cookie || ""); try { return m ? decodeURIComponent(m[1]) : ""; } catch (e) { return ""; } };
const isHttps = req => req.headers["x-forwarded-proto"] === "https" || process.env.NODE_ENV === "production";
function setCookie(req, res, val, maxAge) { res.setHeader("Set-Cookie", "efl=" + encodeURIComponent(val) + "; Path=/; HttpOnly; SameSite=Lax; Max-Age=" + maxAge + (isHttps(req) ? "; Secure" : "")); }
const userOf = req => { const id = readToken(cookieOf(req, "efl")); return id ? db.users.find(u => u.id === id && u.verified) : null; };
function json(res, code, obj) { res.writeHead(code, { "Content-Type": "application/json", "Cache-Control": "no-store" }); res.end(JSON.stringify(obj)); }
const ipOf = req => String(req.headers["x-forwarded-for"] || req.socket.remoteAddress || "").split(",")[0].trim();

const HEADERS = {
  "X-Content-Type-Options": "nosniff", "Referrer-Policy": "no-referrer", "X-Frame-Options": "DENY",
  "Content-Security-Policy": "default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'"
};

async function api(req, res, url) {
  const ip = ipOf(req), p = url.pathname, me = userOf(req);
  if (req.method === "GET" && p === "/api/me") return json(res, 200, { me: me ? me.name : null });
  if (req.method === "GET" && p === "/api/state") return json(res, 200, publicState());
  if (req.method === "GET" && p === "/api/events") {
    res.writeHead(200, { "Content-Type": "text/event-stream", "Cache-Control": "no-cache, no-transform", Connection: "keep-alive", "X-Accel-Buffering": "no" });
    res.write("retry: 3000\n\n"); clients.add(res); pushState();
    const hb = setInterval(() => { try { res.write(": hb\n\n"); } catch (e) {} }, 25e3);
    req.on("close", () => { clearInterval(hb); clients.delete(res); pushState(); });
    return;
  }
  if (req.method !== "POST") return json(res, 404, { error: "Not found" });
  let b; try { b = await readBody(req); } catch (e) { return json(res, 400, { error: "Bad request" }); }

  if (p === "/api/state") {
    if (!me) return json(res, 401, { error: "Sign in first" });
    if (limited(ip, "state", 240, 60e3)) return json(res, 429, { error: "Slow down" });
    mergeFromClient(me.name, me.name === adminName(), b.s || {}); return json(res, 200, { ok: true });
  }
  if (p === "/api/bet" || p === "/api/refill") {
    if (!me) return json(res, 401, { error: "Sign in first" });
    if (limited(ip, "bet", 60, 60e3)) return json(res, 429, { error: "Slow down" });
    const r = p === "/api/bet" ? placeBet(me.name, String(b.matchId || ""), String(b.pick || ""), Number(b.stake), Date.now()) : refill(me.name, Date.now());
    if (!r.ok) return json(res, 400, { error: r.error });
    save(); pushState(); return json(res, 200, { ok: true, state: publicState() });
  }
  if (p === "/api/logout") { setCookie(req, res, "", 0); return json(res, 200, { ok: true }); }

  const tooMany = (acct) => failCount("ip:" + ip, 10 * 60e3) >= 40 || failCount("acct:" + acct, 15 * 60e3) >= 10;
  if (p === "/api/signup" && limited(ip, "signup", 60, 10 * 60e3)) return json(res, 429, { error: "Too many sign-ups from this network. Try again in a few minutes." });

  if (p === "/api/signup") {
    const name = clean(b.name, 24).trim(), ck = checkEmail(b.email), pw = String(b.password || "");
    if (!/^[A-Za-z0-9][A-Za-z0-9 _.-]{1,23}$/.test(name)) return json(res, 400, { error: "Gamer name: 2–24 letters, numbers, spaces, . _ -" });
    if (!ck.ok) return json(res, 400, { error: ck.msg });
    if (pw.length < 8 || pw.length > 100) return json(res, 400, { error: "Password needs 8+ characters." });
    if (limited("x", "code:" + ck.email, 6, 3600e3)) return json(res, 429, { error: "Too many codes requested for this email. Try again later." });
    let u = db.users.find(x => x.email === ck.email);
    if (u && u.verified) return json(res, 409, { error: "That email is already registered. Try signing in." });
    if (db.users.some(x => x !== u && x.name.toLowerCase() === name.toLowerCase())) return json(res, 409, { error: "That gamer name is taken." });
    if (!u) { u = { id: uid(), created: Date.now(), verified: false }; db.users.push(u); }
    u.name = name; u.email = ck.email; u.salt = crypto.randomBytes(16).toString("hex"); u.hash = await scrypt(pw, u.salt);
    if (process.env.OPEN_SIGNUP === "1") {
      u.verified = true; u.code = null; save(); addPlayer(u.name);
      setCookie(req, res, makeToken(u.id), 30 * 86400);
      return json(res, 200, { ok: true, me: u.name });
    }
    if (!(await sendCode(u))) return json(res, 502, { error: "We couldn't send the verification email. Check that the address is right and try again." });
    return json(res, 200, { ok: true, needsVerify: true, email: u.email });
  }
  if (p === "/api/resend") {
    const u = db.users.find(x => x.email === String(b.email || "").trim().toLowerCase() && !x.verified);
    if (u && !limited(ip, "resend" + u.id, 3, 10 * 60e3)) await sendCode(u);
    return json(res, 200, { ok: true });
  }
  if (p === "/api/verify") {
    const em = String(b.email || "").trim().toLowerCase(), u = db.users.find(x => x.email === em);
    if (tooMany(em)) return json(res, 429, { error: "Too many wrong codes. Try again in a few minutes." });
    const bad = () => { addFail("ip:" + ip); addFail("acct:" + em); return json(res, 400, { error: "That code is wrong or has expired." }); };
    if (!u || !u.code) return bad();
    if (u.code.exp < Date.now() || u.code.tries >= 5) { u.code = null; save(); return bad(); }
    u.code.tries++;
    const a = Buffer.from(codeHash(String(b.code || "").trim(), u.id)), c = Buffer.from(u.code.h);
    if (a.length !== c.length || !crypto.timingSafeEqual(a, c)) { save(); return bad(); }
    u.code = null; const first = !u.verified; u.verified = true; save();
    if (first) addPlayer(u.name);
    setCookie(req, res, makeToken(u.id), 30 * 86400);
    sendSigninAlert(u, req);
    return json(res, 200, { ok: true, me: u.name });
  }
  if (p === "/api/login") {
    const id = String(b.id || "").trim().toLowerCase().slice(0, 80), pw = String(b.password || "").slice(0, 100);
    if (tooMany(id)) return json(res, 429, { error: "Too many wrong attempts. Try again in a few minutes." });
    const u = db.users.find(x => x.email === id || x.name.toLowerCase() === id);
    const h = await scrypt(pw, u ? u.salt : "0000000000000000"); // same work whether or not the user exists
    const ok = u && u.hash.length === h.length && crypto.timingSafeEqual(Buffer.from(u.hash), Buffer.from(h));
    if (!ok) { addFail("ip:" + ip); addFail("acct:" + id); return json(res, 401, { error: "Wrong email/name or password." }); }
    if (!u.verified) { sendCode(u); return json(res, 403, { needsVerify: true, email: u.email, error: "Please verify your email first. We sent a new code." }); }
    setCookie(req, res, makeToken(u.id), 30 * 86400);
    if (process.env.OPEN_SIGNUP !== "1") sendSigninAlert(u, req);
    return json(res, 200, { ok: true, me: u.name });
  }
  return json(res, 404, { error: "Not found" });
}

const INDEX = [path.join(__dirname, "public", "index.html"), path.join(__dirname, "index.html")].find(f => fs.existsSync(f)) || path.join(__dirname, "index.html");
const server = http.createServer((req, res) => {
  for (const k in HEADERS) res.setHeader(k, HEADERS[k]);
  let url; try { url = new URL(req.url, "http://x"); } catch (e) { res.writeHead(400); return res.end(); }
  if (url.pathname === "/health") return json(res, 200, { ok: true });
  if (url.pathname.startsWith("/api/")) return api(req, res, url).catch(e => { console.error(e); if (!res.headersSent) json(res, 500, { error: "Server error" }); });
  if (req.method !== "GET" && req.method !== "HEAD") { res.writeHead(405); return res.end(); }
  if (ASSETS[url.pathname]) { const a = ASSETS[url.pathname]; res.writeHead(200, { "Content-Type": a[0], "Cache-Control": url.pathname === "/sw.js" ? "no-cache" : "public, max-age=86400" }); return res.end(a[1]); }
  fs.readFile(INDEX, (e, d) => { if (e) { res.writeHead(500); return res.end("Missing public/index.html"); } res.writeHead(200, { "Content-Type": "text/html; charset=utf-8", "Cache-Control": "no-cache" }); res.end(d); });
});
process.on("uncaughtException", e => console.error("uncaught:", e && e.stack || e));
process.on("unhandledRejection", e => console.error("unhandled:", e && e.stack || e));
function flush() { try { fs.writeFileSync(DB_FILE + ".tmp", JSON.stringify(db)); fs.renameSync(DB_FILE + ".tmp", DB_FILE); } catch (e) {} pushRemote(); }
if (require.main === module) { process.on("SIGTERM", () => { flush(); process.exit(0); }); process.on("SIGINT", () => { flush(); process.exit(0); }); }
server.on("error", e => { console.error("Server failed to start:", e.message); process.exit(1); });
/* a league that hasn't reached its full number of players hasn't started: clear any matches (and bets on them) created before that rule */
/* one-time reset: set RESET_TOKEN to any new value to clear matches, bets, chat and activity (accounts and league places are kept) */
function resetOnce() {
  const tok = process.env.RESET_TOKEN || ""; if (!tok || db.resetToken === tok) return;
  const st = db.state; st.matches = []; st.bets = []; st.notifs = []; st.chat = []; st.cups = {}; st.history = []; st.season = 1;
  db.resetToken = tok; console.log("Reset done (" + tok + "): matches, bets, chat and activity cleared"); save();
}
function dropUnstartedLeagues() {
  const st = db.state, bad = new Set();
  st.players.forEach(p => { const d = st.div[p]; if (d && members(d).length < LEAGUE_SIZE) bad.add("L" + d); });
  const gone = new Set(st.matches.filter(m => /^L\d+$/.test(m.comp) && bad.has(m.comp) && m.season === st.season).map(m => m.id));
  if (!gone.size) return;
  st.matches = st.matches.filter(m => !gone.has(m.id));
  st.bets = (st.bets || []).filter(b => b.kind === "refill" || !gone.has(b.matchId));
  console.log("Cleared " + gone.size + " matches from leagues that have not started yet");
  save();
}
if (require.main === module) loadRemote().then(() => { resetOnce(); dropUnstartedLeagues(); return server.listen(PORT, () => { scheduleMatches(Date.now() + 30 * 60000); save(); console.log(SITE + " running on port " + PORT); }); });
module.exports = { server, db, oddsFor };
