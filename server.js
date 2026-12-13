const http = require("http");
const fs = require("fs");
const path = require("path");
const { WebSocketServer } = require("ws");
const geoip = require("geoip-country");

const PORT = process.env.PORT || 3000;
const BAD_WORDS = ["كلمة1", "كلمة2"]; // عدّل هذي القائمة وحط الكلمات اللي تبي تمنعها
const MAX_LEN = 500;
const BAN_AFTER_REPORTS = 3;
const BAN_MS = 60 * 60 * 1000;

const page = fs.readFileSync(path.join(__dirname, "public", "index.html"));
const server = http.createServer((req, res) => {
  res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
  res.end(page);
});

const wss = new WebSocketServer({ server });
let waiting = null;
const reports = new Map(); // ip -> {count, until}

const send = (ws, obj) => ws.readyState === 1 && ws.send(JSON.stringify(obj));
const clean = (t) => {
  let s = String(t).slice(0, MAX_LEN).trim();
  for (const w of BAD_WORDS) if (w) s = s.split(w).join("***");
  return s;
};
const broadcastOnline = () => {
  for (const c of wss.clients) send(c, { t: "online", n: wss.clients.size });
};
const unpair = (ws, notify = true) => {
  if (waiting === ws) waiting = null;
  const p = ws.partner;
  ws.partner = null;
  if (p) {
    p.partner = null;
    if (notify) send(p, { t: "left" });
  }
};
const find = (ws) => {
  unpair(ws);
  if (waiting && waiting !== ws && waiting.readyState === 1) {
    const other = waiting;
    waiting = null;
    ws.partner = other;
    other.partner = ws;
    send(ws, { t: "matched", country: other.country });
    send(other, { t: "matched", country: ws.country });
  } else {
    waiting = ws;
    send(ws, { t: "waiting" });
  }
};

wss.on("connection", (ws, req) => {
  ws.ip = (req.headers["x-forwarded-for"] || req.socket.remoteAddress || "").split(",")[0].trim();
  const cleanIp = ws.ip.replace(/^::ffff:/, "");
  const geo = geoip.lookup(cleanIp);
  ws.country = geo && geo.country ? geo.country : null;
  ws.partner = null;
  ws.alive = true;
  ws.last = 0;
  ws.on("pong", () => (ws.alive = true));

  const r = reports.get(ws.ip);
  if (r && r.until > Date.now()) {
    send(ws, { t: "banned" });
    return ws.close();
  }
  broadcastOnline();

  ws.on("message", (raw) => {
    let m;
    try { m = JSON.parse(raw); } catch { return; }
    if (m.t === "find") return find(ws);
    if (m.t === "skip") { unpair(ws); return find(ws); }
    if (!ws.partner) return;
    if (m.t === "typing") return send(ws.partner, { t: "typing" });
    if (m.t === "msg") {
      const now = Date.now();
      if (now - ws.last < 400) return; // منع السبام
      ws.last = now;
      const text = clean(m.text || "");
      if (text) send(ws.partner, { t: "msg", text });
    }
    if (m.t === "report") {
      const bad = ws.partner;
      const rec = reports.get(bad.ip) || { count: 0, until: 0 };
      rec.count++;
      if (rec.count >= BAN_AFTER_REPORTS) { rec.until = Date.now() + BAN_MS; rec.count = 0; }
      reports.set(bad.ip, rec);
      send(ws, { t: "reported" });
      unpair(ws);
    }
  });

  ws.on("close", () => { unpair(ws); broadcastOnline(); });
});

setInterval(() => {
  for (const c of wss.clients) {
    if (!c.alive) { c.terminate(); continue; }
    c.alive = false;
    c.ping();
  }
}, 30000);

server.listen(PORT, () => console.log("Running on " + PORT));
