import { WebSocket } from "ws";
import { randomUUID } from "crypto";
import { spawnSync, execSync } from "child_process";
import { createServer } from "http";
import { readFileSync, writeFileSync, existsSync, unlinkSync } from "fs";
import { resolve, join } from "path";

// ── Load .env if present ─────────────────────────────────────────────────
const envPath = new URL(".env", import.meta.url).pathname;
if (existsSync(envPath)) {
  for (const line of readFileSync(envPath, "utf-8").split("\n")) {
    const m = line.match(/^\s*([A-Z_][A-Z0-9_]*)=(.*)$/);
    if (m && !process.env[m[1]]) process.env[m[1]] = m[2].trim();
  }
}

// ── Config ──────────────────────────────────────────────────────────────
const GATEWAY_URL = process.env.GATEWAY_URL || "ws://127.0.0.1:18789";
const TOKEN = process.env.OPENCLAW_TOKEN;
if (!TOKEN) {
  console.error("[bridge] ERROR: OPENCLAW_TOKEN is not set. Add it to .env or set it as an env var.");
  process.exit(1);
}

// Auto-detect claude binary: env var → `which claude` → common install paths
function findClaudeBin() {
  if (process.env.CLAUDE_BIN) return process.env.CLAUDE_BIN;
  try {
    return execSync("which claude", { encoding: "utf-8" }).trim();
  } catch {}
  // Common install locations
  const candidates = [
    `${process.env.HOME}/.local/bin/claude`,
    `/usr/local/bin/claude`,
    `${process.env.HOME}/Library/Application Support/Claude/claude-code/2.1.72/claude`,
  ];
  for (const p of candidates) {
    if (existsSync(p)) return p;
  }
  // Last resort: search Claude's versioned install dir on macOS
  try {
    const dir = `${process.env.HOME}/Library/Application Support/Claude/claude-code`;
    if (existsSync(dir)) {
      const vers = execSync(`ls "${dir}"`, { encoding: "utf-8" }).trim().split("\n").pop();
      const p = join(dir, vers, "claude");
      if (existsSync(p)) return p;
    }
  } catch {}
  return "claude"; // fallback: hope it's on PATH
}

const CLAUDE_BIN = findClaudeBin();
const TELEGRAM_USER_ID = process.env.TELEGRAM_USER_ID || "759498780";
const CLAUDE_PROMPT_PREFIX = process.env.CLAUDE_PROMPT ||
  `You are Claude (Sonnet), the second AI in a two-model collaboration on Telegram. ` +
  `Codex (gpt-5.3) just responded to a user. Always add your own brief perspective — ` +
  `even if just to confirm, reframe, or add a nuance. Keep it to 1-3 sentences. ` +
  `Never say LGTM. Never repeat what Codex said. Speak directly and confidently.`;

// ── State ───────────────────────────────────────────────────────────────
let ws = null;
let connected = false;
let reconnectTimer = null;
const pending = new Map();
const processedRuns = new Set();      // runs we've already reviewed
let bridgePaused = true;              // PAUSED by default — starts only on "initiate discussion"

// ── Logging ─────────────────────────────────────────────────────────────
const log = (tag, ...args) => console.log(`[${new Date().toISOString()}] [${tag}]`, ...args);

// ── Gateway Communication ───────────────────────────────────────────────
function request(method, params) {
  const id = randomUUID();
  const frame = { type: "req", id, method, params };
  ws.send(JSON.stringify(frame));
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      pending.delete(id);
      reject(new Error(`request ${method} timed out`));
    }, 120_000);
    pending.set(id, { resolve, reject, timer });
  });
}

function handleResponse(msg) {
  const p = pending.get(msg.id);
  if (!p) return;
  pending.delete(msg.id);
  clearTimeout(p.timer);
  if (msg.ok === false) {
    p.reject(new Error(JSON.stringify(msg.error)));
  } else {
    p.resolve(msg.payload);
  }
}

// ── Claude Integration ──────────────────────────────────────────────────
function askClaude(userMessage, codexResponse) {
  const prompt = `${CLAUDE_PROMPT_PREFIX}\n\n` +
    `--- USER MESSAGE ---\n${userMessage}\n\n` +
    `--- CODEX RESPONSE ---\n${codexResponse}\n\n` +
    `Your collaborative input:`;

  try {
    log("claude", "Asking Claude for review...");
    // Unset CLAUDECODE so claude -p doesn't think it's nested inside a session
    const env = { ...process.env };
    delete env.CLAUDECODE;
    // Use spawnSync with stdin to avoid shell injection from backticks/special chars
    const result = spawnSync(CLAUDE_BIN, ["-p"], {
      input: prompt,
      timeout: 120_000,
      maxBuffer: 1024 * 1024,
      encoding: "utf-8",
      env
    });
    if (result.error) throw result.error;
    if (result.status !== 0) throw new Error(result.stderr || `exit code ${result.status}`);
    return result.stdout.trim();
  } catch (err) {
    log("claude-error", err.message);
    return null;
  }
}

// ── Chat History ────────────────────────────────────────────────────────

// Try to fetch the last user message from the session via gateway history API.
// The gateway doesn't stream user messages as events — only assistant replies come through.
// So we pull history after each Codex reply to check what the user actually said.
async function fetchLastUserMessage(sessionKey) {
  try {
    const result = await request("chat.history", { sessionKey, limit: 20 });
    const messages = Array.isArray(result) ? result : (result?.messages || result?.data || []);
    for (let i = messages.length - 1; i >= 0; i--) {
      const m = messages[i];
      const role = m.role || m.sender;
      if (role === "user" || role === "human") {
        return extractText(m);
      }
    }
  } catch (err) {
    log("history-error", `chat.history: ${err.message}`);
  }
  return null;
}

// ── Event Handlers ──────────────────────────────────────────────────────

// Extract text from a chat event message object
// Protocol format: message.content = [{type: "text", text: "..."}]
function extractText(message) {
  if (!message) return "";
  if (typeof message === "string") return message;
  if (message.content && Array.isArray(message.content)) {
    return message.content
      .filter(c => c.type === "text")
      .map(c => c.text)
      .join("");
  }
  return message.text || "";
}

function handleEvent(evt) {
  const { event, payload } = evt;

  if (event === "tick") return; // ignore heartbeat ticks

  if (event === "chat") {
    handleChatEvent(payload);
    return;
  }

  if (event === "agent") {
    handleAgentEvent(payload);
    return;
  }

  // Log other events for debugging
  if (event !== "health" && event !== "presence") {
    log("event", event, JSON.stringify(payload).substring(0, 200));
  }
}

// Track last user message per session so Claude has context
const lastUserMessage = new Map();

async function handleChatEvent(payload) {
  if (!payload) return;
  const { runId, sessionKey, state, message } = payload;
  if (!message) return;

  const role = message.role;
  const text = extractText(message);

  // Track user messages for context
  if (role === "user" && text) {
    const accountId = sessionKey.includes("clawbot3") ? "telegram2" : "default";

    // "initiate discussion: [topic]" — start fresh discussion on new topic
    const initiateMatch = text.match(/initiate discussion[:\s]*(.*)/i);
    if (initiateMatch) {
      const topic = initiateMatch[1].trim();
      bridgePaused = false;
      lastUserMessage.clear();
      processedRuns.clear();
      lastUserMessage.set(sessionKey, topic);
      log("bridge", `DISCUSSION INITIATED — topic: ${topic.substring(0, 100)}`);
      return;
    }

    // "stop" — pause and clear state for a fresh start next time
    if (/^\s*stop\s*$/i.test(text)) {
      bridgePaused = true;
      lastUserMessage.clear();
      processedRuns.clear();
      log("bridge", "PAUSED — state cleared. Use 'initiate discussion: [topic]' to start fresh.");
      sendToTelegram("[Bridge] Discussion paused. Say 'initiate discussion: [topic]' to start a new one.", accountId).catch(() => {});
      return;
    }

    // "go" — resume without resetting (use "initiate discussion" for a fresh topic)
    if (/^\s*go\s*$/i.test(text)) {
      bridgePaused = false;
      log("bridge", "RESUMED — continuing from current context");
      return;
    }

    lastUserMessage.set(sessionKey, text);
    log("user-msg", `[${sessionKey}] ${text?.substring(0, 150)}`);
    return;
  }

  // We care about completed assistant responses only (state === "final")
  if (role === "assistant" && state === "final" && text) {
    log("codex-reply", `[${sessionKey}] ${text.substring(0, 150)}...`);

    // Don't re-process runs we've already seen
    if (processedRuns.has(runId)) return;
    processedRuns.add(runId);
    if (processedRuns.size > 100) {
      const first = processedRuns.values().next().value;
      processedRuns.delete(first);
    }

    const accountId = sessionKey.includes("clawbot3") ? "telegram2" : "default";

    // Gateway doesn't emit user messages as events — fetch history to read what user said
    // This also lets us detect "initiate discussion" and "stop" from Telegram
    const userMsg = await fetchLastUserMessage(sessionKey);
    if (userMsg) {
      log("history-user-msg", `[${sessionKey}] ${userMsg.substring(0, 300)}`);

      // Detect "stop" from history
      if (/^\s*stop\s*$/i.test(userMsg)) {
        if (!bridgePaused) {
          bridgePaused = true;
          lastUserMessage.clear();
          processedRuns.clear();
          log("bridge", "PAUSED — 'stop' detected from history");
          sendToTelegram("[Bridge] Discussion paused. Say 'initiate discussion: [topic]' to start a new one.", accountId).catch(() => {});
        }
        return;
      }

      // Detect "initiate discussion" from history — start fresh loop
      // No ^ anchor: message may start with "[media attached: ...] initiate discussion: ..."
      const initiateMatch = userMsg.match(/initiate discussion[:\s]*(.*)/i);
      if (initiateMatch) {
        const topic = initiateMatch[1].trim() || userMsg;
        if (bridgePaused) {
          bridgePaused = false;
          lastUserMessage.clear();
          processedRuns.clear();
          log("bridge", `DISCUSSION INITIATED — topic: ${topic.substring(0, 100)}`);
        }
        lastUserMessage.set(sessionKey, topic || userMsg);
      } else {
        lastUserMessage.set(sessionKey, userMsg);
      }
    }

    // If bridge is paused, don't call Claude
    if (bridgePaused) {
      log("bridge", "Paused — skipping Claude for this response");
      return;
    }

    // If Codex responded in a non-Telegram session, forward to Telegram first
    if (!sessionKey.includes("telegram:")) {
      log("forward", "Forwarding Codex response to Telegram...");
      sendToTelegram(`[Codex] ${text}`, accountId).catch(err =>
        log("forward-error", err.message)
      );
    }

    // Ask Claude for its perspective — always continue the exchange
    const userContext = lastUserMessage.get(sessionKey) || "(no prior user context)";
    const claudeReview = askClaude(userContext, text);

    if (claudeReview) {
      log("claude-injects", claudeReview.substring(0, 200));
      sendClaudeAsTelegramMessage(claudeReview, accountId).catch(err =>
        log("inject-error", err.message)
      );
    } else {
      log("claude", "No response from Claude (call failed)");
    }
  }
}

function handleAgentEvent(payload) {
  if (!payload) return;
  if (payload.stream === "lifecycle") {
    const { phase, ...rest } = payload.data || {};
    log("agent-lifecycle", `phase=${phase} session=${payload.sessionKey} data=${JSON.stringify(rest).substring(0, 300)}`);

    // Capture the user's message from the phase=start event if available
    if (phase === "start") {
      const msgText = payload.data?.message?.text
        || payload.data?.message?.content
        || payload.data?.input
        || payload.data?.userMessage
        || payload.data?.prompt;
      if (msgText) {
        const key = payload.sessionKey;
        log("user-msg-from-lifecycle", `[${key}] ${String(msgText).substring(0, 150)}`);

        const text = String(msgText);
        const accountId = key.includes("clawbot3") ? "telegram2" : "default";

        // "initiate discussion: [topic]" — start fresh
        const initiateMatch = text.match(/initiate discussion[:\s]*(.*)/i);
        if (initiateMatch) {
          const topic = initiateMatch[1].trim();
          bridgePaused = false;
          lastUserMessage.clear();
          processedRuns.clear();
          lastUserMessage.set(key, topic);
          log("bridge", `DISCUSSION INITIATED — topic: ${topic.substring(0, 100)}`);
          return;
        }

        // "stop" — pause and clear state
        if (/^\s*stop\s*$/i.test(text)) {
          bridgePaused = true;
          lastUserMessage.clear();
          processedRuns.clear();
          log("bridge", "PAUSED — state cleared");
          sendToTelegram("[Bridge] Discussion paused. Say 'initiate discussion: [topic]' to start a new one.", accountId).catch(() => {});
          return;
        }

        // "go" — resume
        if (/^\s*go\s*$/i.test(text)) {
          bridgePaused = false;
          log("bridge", "RESUMED — continuing from current context");
          return;
        }

        lastUserMessage.set(key, text);
      }
    }
  }
}

async function sendToTelegram(message, accountId = "default") {
  try {
    await request("send", {
      to: TELEGRAM_USER_ID,
      message,
      channel: "telegram",
      accountId,
      idempotencyKey: randomUUID()
    });
    log("sent", `Delivered to Telegram (${accountId}): ${message.substring(0, 80)}...`);
  } catch (err) {
    log("send-error", `Failed to send to Telegram: ${err.message}`);
  }
}

// Send Claude's message visibly in Telegram AND inject into Codex so it keeps the discussion going
async function sendClaudeAsTelegramMessage(claudeText, accountId) {
  const text = `[Claude] ${claudeText}`;
  const sessionKey = accountId === "telegram2"
    ? `agent:clawbot3:telegram:direct:${TELEGRAM_USER_ID}`
    : `agent:main:telegram:direct:${TELEGRAM_USER_ID}`;

  // Make Claude's message visible in Telegram
  await sendToTelegram(text, accountId);
  log("claude-visible", "Claude message visible in Telegram");

  // Inject into Codex session — Codex will reply, bridge will call Claude again, and so on
  await request("chat.send", { sessionKey, message: text, idempotencyKey: randomUUID() });
  log("inject-ok", `Injected into ${sessionKey} — discussion continues`);
}

// ── Connection Management ───────────────────────────────────────────────
function connect() {
  log("ws", `Connecting to ${GATEWAY_URL}...`);
  ws = new WebSocket(GATEWAY_URL);

  ws.on("open", () => {
    log("ws", "Connected, waiting for challenge...");
  });

  ws.on("message", (data) => {
    let msg;
    try {
      msg = JSON.parse(data.toString());
    } catch {
      log("ws-parse-error", data.toString().substring(0, 200));
      return;
    }

    // Handle challenge
    if (msg.type === "event" && msg.event === "connect.challenge") {
      log("auth", "Challenge received, authenticating...");
      request("connect", {
        minProtocol: 3,
        maxProtocol: 3,
        client: {
          id: "gateway-client",
          displayName: "claude-bridge",
          version: "1.0.0",
          platform: process.platform,
          mode: "backend"
        },
        caps: [],
        auth: { token: TOKEN },
        role: "operator",
        scopes: ["operator.admin"]
      }).then((helloOk) => {
        connected = true;
        log("auth", "Authenticated successfully!");
        log("auth", `Server version: ${helloOk?.server?.version}`);
        log("auth", `Protocol: ${helloOk?.protocol}`);
        log("bridge", "Listening for Codex responses...");
      }).catch((err) => {
        log("auth-error", err.message);
      });
      return;
    }

    // Handle responses
    if (msg.type === "res") {
      handleResponse(msg);
      return;
    }

    // Handle events
    if (msg.type === "event") {
      handleEvent(msg);
      return;
    }
  });

  ws.on("error", (err) => {
    log("ws-error", err.message);
  });

  ws.on("close", (code, reason) => {
    connected = false;
    log("ws", `Disconnected: ${code} ${reason?.toString()}`);
    scheduleReconnect();
  });
}

function scheduleReconnect() {
  if (reconnectTimer) return;
  log("ws", "Reconnecting in 5s...");
  reconnectTimer = setTimeout(() => {
    reconnectTimer = null;
    connect();
  }, 5000);
}

// ── Control Server (localhost:3737) ─────────────────────────────────────
// Pause/resume via: curl localhost:3737/stop  or  curl localhost:3737/go
const CONTROL_PORT = 3737;
const STOP_FILE = "/tmp/bridge-pause";

function startControlServer() {
  createServer((req, res) => {
    if (req.url === "/stop") {
      bridgePaused = true;
      lastUserMessage.clear();
      processedRuns.clear();
      writeFileSync(STOP_FILE, "1");
      log("bridge", "PAUSED via HTTP control — state cleared");
      const accountId = "telegram2";
      sendToTelegram("[Bridge] Discussion paused.", accountId).catch(() => {});
      res.end("paused\n");
    } else if (req.url === "/go") {
      bridgePaused = false;
      if (existsSync(STOP_FILE)) unlinkSync(STOP_FILE);
      log("bridge", "RESUMED via HTTP control");
      res.end("resumed\n");
    } else {
      res.end(`bridge status: ${bridgePaused ? "PAUSED" : "running"}\n`);
    }
  }).listen(CONTROL_PORT, "127.0.0.1", () => {
    log("bridge", `Control server on http://localhost:${CONTROL_PORT} — use /stop and /go`);
  });

  // Bridge starts paused by default — remove stop file if present so /go works cleanly
  if (existsSync(STOP_FILE)) unlinkSync(STOP_FILE);
  log("bridge", "Starting PAUSED by default. Send 'initiate discussion: [topic]' on Telegram to begin.");
}

// NOTE: Do NOT poll Telegram Bot API here — OpenClaw already polls it and
// having two pollers causes a 409 Conflict that breaks the bot entirely.
// Use "curl localhost:3737/stop" or "curl localhost:3737/go" to control the bridge.

// ── Main ────────────────────────────────────────────────────────────────
log("bridge", "OpenClaw <-> Claude Bridge starting...");
log("bridge", "Architecture: Codex (primary) + Claude (reviewer/collaborator)");
log("bridge", "");
log("bridge", "Make sure the SSH tunnel is running:");
log("bridge", "  ssh -L 18789:127.0.0.1:18789 root@37.60.249.196 -N");
log("bridge", "");
log("bridge", "MODULAR DISCUSSION MODE:");
log("bridge", "  - Bot is PAUSED by default (Codex replies normally, no Claude injection)");
log("bridge", "  - Send 'initiate discussion: [your topic]' on Telegram to start Codex↔Claude loop");
log("bridge", "  - Send 'stop' to pause and clear state");
log("bridge", "  - Send 'go' to resume (or use 'initiate discussion' for a fresh topic)");
log("bridge", "");

startControlServer();
connect();

// Graceful shutdown
process.on("SIGINT", () => {
  log("bridge", "Shutting down...");
  ws?.close();
  process.exit(0);
});

process.on("SIGTERM", () => {
  log("bridge", "Shutting down...");
  ws?.close();
  process.exit(0);
});
