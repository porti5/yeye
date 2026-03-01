// ============================================================
// relay.js  —  Cloud WebSocket relay (Railway / Fly.io / etc.)
//
// Production upgrades over the local version:
//   - PORT read from process.env.PORT (Railway assigns this)
//   - Secret key auth — any connection without the right secret
//     is rejected immediately, keeping the endpoint private
//   - Heartbeat ping every 30s to keep connections alive through
//     Railway's idle timeout and Roblox executor TCP keepalive
//   - HTTP health-check endpoint on the same port so Railway's
//     health monitor sees the process as alive
// ============================================================

const { WebSocketServer } = require("ws");
const http = require("http");

const SECRET = process.env.RELAY_SECRET || "changeme";
const PORT   = parseInt(process.env.PORT || "8765", 10);

// ── State (declared early so health endpoint can read it) ────
const senders   = new Set();
const receivers = new Set();
const hitQueue  = [];
let   activeJob      = null;
let   activeReceiver = null;

// ── HTTP server (health check + WS upgrade on same port) ─────
const server = http.createServer((req, res) => {
    if (req.method === "GET" && req.url === "/") {
        const status = {
            ok        : true,
            uptime    : Math.floor(process.uptime()),
            queue     : hitQueue.length,
            activeJob : activeJob ? activeJob.jobId : null,
            senders   : senders.size,
            receivers : receivers.size,
        };
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify(status));
    } else {
        res.writeHead(404);
        res.end();
    }
});

const wss = new WebSocketServer({ server });

// ── Helpers ──────────────────────────────────────────────────
function send(ws, obj) {
    if (ws && ws.readyState === 1) ws.send(JSON.stringify(obj));
}

function log(tag, msg) {
    const ts = new Date().toISOString().slice(11, 23);
    console.log(`[${ts}] [${tag}] ${msg}`);
}

function dispatchNext() {
    if (activeJob) return;
    if (hitQueue.length === 0) return;
    let target = null;
    for (const r of receivers) {
        if (r.readyState === 1) { target = r; break; }
    }
    if (!target) {
        log("RELAY", `Queue has ${hitQueue.length} hit(s) — waiting for receiver`);
        return;
    }
    activeJob      = hitQueue.shift();
    activeReceiver = target;
    log("DISPATCH", `Job ${activeJob.jobId} → receiver (${hitQueue.length} remaining)`);
    send(target, { type: "hit", ...activeJob });
}

// ── Heartbeat — ping every 30s ───────────────────────────────
// Prevents Railway from killing idle connections and lets us
// detect dead sockets quickly.
setInterval(() => {
    for (const ws of [...senders, ...receivers]) {
        if (!ws.isAlive) {
            ws.terminate();
            senders.delete(ws);
            receivers.delete(ws);
            continue;
        }
        ws.isAlive = false;
        ws.ping();
    }
}, 30_000);

// ── Connection handler ────────────────────────────────────────
wss.on("connection", (ws, req) => {
    const ip = req.socket.remoteAddress;
    ws.isAlive = true;
    ws.on("pong", () => { ws.isAlive = true; });

    log("CONNECT", `New connection from ${ip}`);

    // Require registration within 5s
    const authTimeout = setTimeout(() => {
        if (!ws.role) {
            log("AUTH", `No registration within 5s from ${ip} — closing`);
            ws.close(4001, "auth timeout");
        }
    }, 5000);

    ws.on("message", (raw) => {
        let msg;
        try { msg = JSON.parse(raw.toString()); }
        catch { return; }

        // ── Auth + Registration ───────────────────────────────
        if (msg.type === "register") {
            if (msg.secret !== SECRET) {
                log("AUTH", `Wrong secret from ${ip} — closing`);
                ws.close(4003, "invalid secret");
                return;
            }
            clearTimeout(authTimeout);
            ws.role = msg.role;

            if (msg.role === "sender") {
                senders.add(ws);
                log("SENDER", `Registered from ${ip} (${senders.size} total)`);
                send(ws, { type: "registered", role: "sender" });
            }
            if (msg.role === "receiver") {
                receivers.add(ws);
                log("RECEIVER", `Registered from ${ip} (${receivers.size} total)`);
                send(ws, { type: "registered", role: "receiver" });
                dispatchNext();
            }
            return;
        }

        if (!ws.role) { ws.close(4001, "not registered"); return; }

        // ── Hit ───────────────────────────────────────────────
        if (msg.type === "hit" && ws.role === "sender") {
            const hit = {
                jobId      : msg.jobId,
                placeId    : msg.placeId,
                victimName : msg.victimName,
                queuedAt   : Date.now(),
            };
            hitQueue.push(hit);
            const pos = hitQueue.length;
            log("HIT", `Queued ${hit.jobId} (${hit.victimName}) pos ${pos}`);
            send(ws, { type: "hit_ack", jobId: hit.jobId, queuePosition: pos });
            dispatchNext();
            return;
        }

        // ── Claimed ───────────────────────────────────────────
        if (msg.type === "claimed" && ws.role === "receiver") {
            log("CLAIMED", `Job ${msg.jobId} complete`);
            if (activeJob && activeJob.jobId === msg.jobId) {
                activeJob = null; activeReceiver = null;
            } else {
                log("WARN", `claimed ${msg.jobId} != active ${activeJob?.jobId}`);
            }
            for (const s of senders) send(s, { type: "claimed_ack", jobId: msg.jobId });
            dispatchNext();
            return;
        }

        // ── Skip ──────────────────────────────────────────────
        if (msg.type === "skip" && ws.role === "receiver") {
            log("SKIP", `Job ${msg.jobId} skipped — requeueing`);
            if (activeJob && activeJob.jobId === msg.jobId) {
                hitQueue.push(activeJob);
                activeJob = null; activeReceiver = null;
            }
            dispatchNext();
            return;
        }
    });

    ws.on("close", () => {
        senders.delete(ws);
        receivers.delete(ws);
        log("DISCONNECT", `${ws.role || "unregistered"} from ${ip}`);
        if (ws === activeReceiver && activeJob) {
            log("RECOVERY", `Receiver dropped — pushing ${activeJob.jobId} back to front`);
            hitQueue.unshift(activeJob);
            activeJob = null; activeReceiver = null;
            dispatchNext();
        }
    });

    ws.on("error", (err) => log("ERROR", `${ws.role || "?"}: ${err.message}`));
});

server.listen(PORT, () => {
    log("RELAY", `Running on port ${PORT}`);
    log("RELAY", `Secret: ${SECRET === "changeme" ? "⚠️  DEFAULT — set RELAY_SECRET in env!" : "✅ set"}`);
});
