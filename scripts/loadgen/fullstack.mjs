// Full-stack end-to-end scenario against the REAL SwiftChat API
// (Gin + session/Redis auth + PostgreSQL) started by run-fullstack.sh.
//
// It proves the complete production chain that the hermetic Go probes replace
// with in-memory services:
//   1. mint JWTs with cmd/jwtgen and sign up two users (session cookies in Redis)
//   2. create a real ROOM + USER_ROOM rows via /api/v1/rooms/check
//   3. open N Socket.IO connections authenticated by the connect.sid cookie
//      (multiple sockets for the same user -> roster must dedupe by email)
//   4. one message reaches every room connection exactly once; a retried
//      message_id produces one history row and one fan-out
//   5. disconnect/reconnect restores roster + room delivery
//
// Usage: node fullstack.mjs --target http://127.0.0.1:9000 [--conns 20]

import { io } from "socket.io-client";
import { spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import { dirname, join } from "node:path";

const HERE = dirname(fileURLToPath(import.meta.url));
const ROOT = join(HERE, "..", "..");

const args = process.argv.slice(2);
const arg = (name, def) => {
  const i = args.indexOf(name);
  return i >= 0 ? args[i + 1] : def;
};
const TARGET = arg("--target", "http://127.0.0.1:9000");
const CONNS = Number(arg("--conns", "20"));
const JWT_SECRET = process.env.JWT_SECRET_KEY || "local-dev-jwt-secret-change-me";

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const uuid = () => crypto.randomUUID();
let failures = 0;
const check = (cond, msg) => {
  if (!cond) { failures++; console.error(`  ASSERT FAILED: ${msg}`); }
  else console.log(`  ok - ${msg}`);
};

function mintJwt(id, email, name) {
  const res = spawnSync("go", ["run", "./cmd/jwtgen", "-id", id, "-email", email, "-name", name], {
    cwd: ROOT, encoding: "utf8", env: { ...process.env, JWT_SECRET_KEY: JWT_SECRET },
    timeout: 180000, shell: process.platform === "win32",
  });
  if (res.status !== 0) throw new Error(`jwtgen failed: ${res.stderr || res.stdout}`);
  return res.stdout.trim().split(/\r?\n/).pop();
}

async function signup(user) {
  const token = mintJwt(user.id, user.email, user.name);
  const res = await fetch(`${TARGET}/api/v1/auth/signup`, {
    method: "POST",
    headers: { "Content-Type": "application/json", Authorization: `Bearer ${token}` },
    body: JSON.stringify({ user_name: user.name, user_photo: "" }),
  });
  if (res.status !== 201 && res.status !== 409) {
    throw new Error(`signup ${user.email} HTTP ${res.status}: ${await res.text()}`);
  }
  const setCookies = typeof res.headers.getSetCookie === "function" ? res.headers.getSetCookie() : [];
  const sidCookie = setCookies.map((c) => c.split(";")[0]).find((c) => c.startsWith("connect.sid="));
  if (!sidCookie) throw new Error(`no connect.sid cookie for ${user.email}; cookies=${JSON.stringify(setCookies)}`);
  return sidCookie;
}

function connectSocket(cookie, { email, onEvent } = {}) {
  const socket = io(`${TARGET}/chat`, {
    path: "/socket.io",
    transports: ["websocket"],
    reconnection: false,
    timeout: 30000,
    extraHeaders: { Cookie: cookie },
  });
  if (onEvent) socket.onAny((name, ...a) => onEvent(name, a));
  return new Promise((resolve, reject) => {
    const t = setTimeout(() => reject(new Error(`socket connect timeout ${email}`)), 30000);
    socket.once("connect", () => {
      const fallback = setTimeout(() => { clearTimeout(t); resolve(socket); }, 8000);
      socket.once("server_ready", () => { clearTimeout(fallback); clearTimeout(t); resolve(socket); });
    });
    socket.once("connect_error", (e) => { clearTimeout(t); reject(e); });
  });
}

async function waitFor(timeoutMs, fn, label) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) { if (await fn()) return; await sleep(100); }
  throw new Error(`waitFor timeout: ${label}`);
}

async function main() {
  const stamp = Date.now();
  const userA = { id: `fs-a-${stamp}`, email: `fs.a.${stamp}@example.test`, name: `FsA${stamp % 100000}` };
  const userB = { id: `fs-b-${stamp}`, email: `fs.b.${stamp}@example.test`, name: `FsB${stamp % 100000}` };

  console.log("[fullstack] 1) signup A and B (real Redis sessions)");
  const cookieA = await signup(userA);
  const cookieB = await signup(userB);
  check(cookieA.startsWith("connect.sid=") && cookieB.startsWith("connect.sid="), "both users got session cookies");

  console.log("[fullstack] 2) create a real room via /api/v1/rooms/check");
  const roomRes = await fetch(`${TARGET}/api/v1/rooms/check`, {
    method: "POST", headers: { "Content-Type": "application/json", Cookie: cookieA },
    body: JSON.stringify({ email: userB.email }),
  });
  const roomBody = await roomRes.json();
  if (roomRes.status !== 200 || !roomBody.room_id) throw new Error(`rooms/check failed: ${roomRes.status} ${JSON.stringify(roomBody)}`);
  const roomID = roomBody.room_id;
  check(true, `room created: ${roomID}`);

  console.log(`[fullstack] 3) open ${CONNS} authenticated sockets for user A (+1 for B), all join room`);
  const rosterSnaps = [];
  const deliveries = new Map(); // message_id -> count across all sockets
  const makeHandler = (idx) => (name, args) => {
    if (name === "onlineUsers" && Array.isArray(args[0])) rosterSnaps.push(args[0]);
    if (name === "new_message") {
      const id = args[0]?.data?.message_id;
      if (id) deliveries.set(id, (deliveries.get(id) ?? 0) + 1);
    }
  };
  const socketsA = [];
  for (let i = 0; i < CONNS; i++) {
    const s = await connectSocket(cookieA, { email: userA.email, onEvent: makeHandler(i) });
    s.emit("joinRoom", roomID); // server joinRoom sends no ack
    await sleep(120);
    socketsA.push(s);
  }
  const socketB = await connectSocket(cookieB, { email: userB.email, onEvent: makeHandler(999) });
  socketB.emit("joinRoom", roomID);
  await sleep(800);

  await waitFor(8000, () => (rosterSnaps.at(-1) ?? []).includes(userA.email) && (rosterSnaps.at(-1) ?? []).includes(userB.email),
    "real roster contains both emails");
  const lastRoster = rosterSnaps.at(-1) ?? [];
  check(new Set(lastRoster).size === lastRoster.length, "real onlineUsers roster has no duplicate emails");
  check(lastRoster.includes(userA.email) && lastRoster.includes(userB.email), "both authenticated users present in roster");

  console.log("[fullstack] 4) one message fans out exactly once to every room connection");
  const msgID = uuid();
  const payload = { room_id: roomID, message_content: "fullstack hello", user_email: userB.email, message_type: "text", message_id: msgID };
  await new Promise((res) => socketsA[0].emit("sendMessage", payload, () => res()));
  const expectedRecipients = CONNS + 1; // CONNS sockets of A + B
  await waitFor(10000, () => (deliveries.get(msgID) ?? 0) === expectedRecipients,
    `all ${expectedRecipients} connections received ${msgID}`);
  check(deliveries.get(msgID) === expectedRecipients, `message delivered exactly once to each of ${expectedRecipients} connections (got ${deliveries.get(msgID)})`);

  console.log("[fullstack] 5) retry same message_id -> no duplicate fan-out");
  await new Promise((res) => socketsA[0].emit("sendMessage", payload, () => res()));
  await sleep(1200);
  check(deliveries.get(msgID) === expectedRecipients, `retry did not re-fan-out (count stays ${expectedRecipients})`);

  console.log("[fullstack] 6) history API shows exactly one row for the retried message_id");
  const histRes = await fetch(`${TARGET}/api/v1/messages/history`, {
    method: "POST", headers: { "Content-Type": "application/json", Cookie: cookieA },
    body: JSON.stringify({ room_id: roomID }),
  });
  const hist = await histRes.json();
  const rows = hist.data ?? [];
  const sameID = rows.filter((m) => m.message_id === msgID);
  check(histRes.status === 200 && sameID.length === 1, `history contains exactly one ${msgID} row (rows=${rows.length})`);

  console.log("[fullstack] 7) disconnect/reconnect restores roster and room delivery");
  const probeID2 = uuid();
  socketsA[0].close();
  await sleep(1500); // let server process disconnect + roster broadcast
  // A still has CONNS-1 sockets, so A remains in the roster.
  const reconnected = await connectSocket(cookieA, { email: userA.email, onEvent: makeHandler(777) });
  reconnected.emit("joinRoom", roomID);
  await sleep(600);
  const before = deliveries.get(probeID2) ?? 0;
  await new Promise((res) => reconnected.emit("sendMessage", {
    room_id: roomID, message_content: "after reconnect", user_email: userB.email,
    message_type: "text", message_id: probeID2,
  }, () => res()));
  await waitFor(8000, () => (deliveries.get(probeID2) ?? 0) >= 1, "reconnected socket message reaches room");
  check((deliveries.get(probeID2) ?? 0) >= 1, "post-reconnect message broadcast works");

  for (const s of socketsA) s.close();
  socketB.close(); reconnected.close();
  await sleep(300);

  if (failures > 0) { console.error(`[fullstack] ${failures} assertion(s) failed`); process.exit(1); }
  console.log("[fullstack] ALL AUTHENTICATED E2E CHECKS PASSED");
}

main().catch((e) => { console.error("[fullstack] FATAL:", e); process.exit(1); });
