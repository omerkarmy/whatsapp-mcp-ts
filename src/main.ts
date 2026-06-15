import { pino } from "pino";
import { createServer } from "node:net";
import { createServer as createHttpServer } from "node:http";
import { existsSync, statSync, renameSync } from "node:fs";
import { initializeDatabase } from "./database.ts";
import { startWhatsAppConnection, sendWhatsAppMessage, type WhatsAppSocket } from "./whatsapp.ts";
import { startMcpServer } from "./mcp.ts";

// Redirect console.* to stderr so Baileys' internal logging (libsignal)
// doesn't corrupt the MCP stdio channel on stdout
const stderrWrite = (...args: any[]) => { process.stderr.write(args.join(' ') + '\n'); };
console.log = stderrWrite;
console.info = stderrWrite;
console.debug = stderrWrite;

const dataDir = process.env.WHATSAPP_MCP_DATA_DIR || '.';
const LOCK_PORT = 19542; // Arbitrary port used as a mutex
const SEND_PORT = 19543; // loopback-only HTTP send endpoint (primary/daemon only)
const LOG_ROTATE_THRESHOLD_BYTES = 100 * 1024 * 1024; // 100 MB

function rotateIfTooBig(path: string) {
  if (!existsSync(path)) return;
  try {
    const size = statSync(path).size;
    if (size < LOG_ROTATE_THRESHOLD_BYTES) return;
    const ts = new Date().toISOString().replace(/[:.]/g, "-");
    renameSync(path, `${path}.${ts}`);
  } catch {
    // best-effort; never fail startup over log rotation
  }
}

// Log rotation runs ONLY in the primary, AFTER lock acquisition.
// Previously this ran on every process startup including secondaries, which
// renamed the active log file out from under the primary's open fd.

const waLogger = pino(
  {
    level: process.env.LOG_LEVEL || "info",
    timestamp: pino.stdTimeFunctions.isoTime,
  },
  pino.destination(`${dataDir}/wa-logs.txt`)
);

const mcpLogger = pino(
  {
    level: process.env.LOG_LEVEL || "info",
    timestamp: pino.stdTimeFunctions.isoTime,
  },
  pino.destination(`${dataDir}/mcp-logs.txt`)
);

function tryAcquireLock(): Promise<boolean> {
  return new Promise((resolve) => {
    const server = createServer();
    server.once("error", () => {
      // Port already in use = another instance is primary
      resolve(false);
    });
    server.listen(LOCK_PORT, "127.0.0.1", () => {
      // We got the port = we are primary
      // Keep server open as long as process lives (auto-released on exit/crash)
      resolve(true);
    });
  });
}

// Only the detached launchd daemon competes for the lock and connects. Retry
// briefly to ride out a launchctl reload overlap (the old daemon still flushing
// and exiting), then fall back to read-only rather than flap. Session children
// never call this at all -- they are unconditionally read-only secondaries.
async function acquireConnectorLock(): Promise<boolean> {
  const attempts = 5;
  for (let i = 0; i < attempts; i++) {
    if (await tryAcquireLock()) return true;
    if (i < attempts - 1) {
      mcpLogger.warn(
        { attempt: i + 1 },
        "Connection lock :19542 busy; retrying in 2s..."
      );
      await new Promise((r) => setTimeout(r, 2000));
    }
  }
  return false;
}

// The daemon is the only process holding the WhatsApp socket, but it has no MCP
// client attached (stdin=/dev/null), so send_message MCP calls land in session
// children that have no socket. Expose a tiny loopback-only HTTP send endpoint in
// the daemon so the send_message tool (in any session) can proxy a send THROUGH
// this single connection -- no second WhatsApp client, no concurrency/ban risk.
// Bound to 127.0.0.1 only; never externally reachable. (2026-06-15, Shraga)
function startSendServer(sock: WhatsAppSocket) {
  const server = createHttpServer((req, res) => {
    const reply = (code: number, obj: unknown) => {
      res.writeHead(code, { "Content-Type": "application/json" });
      res.end(JSON.stringify(obj));
    };
    if (req.method !== "POST" || req.url !== "/send") {
      reply(404, { ok: false, error: "POST /send only" });
      return;
    }
    let body = "";
    req.on("data", (c) => {
      body += c;
      if (body.length > 1_000_000) req.destroy(); // guard against runaway bodies
    });
    req.on("end", async () => {
      try {
        const { to, text } = JSON.parse(body || "{}");
        if (!to || !text) {
          reply(400, { ok: false, error: "missing 'to' or 'text'" });
          return;
        }
        const result = await sendWhatsAppMessage(waLogger, sock, to, text);
        if (result && result.key?.id) {
          reply(200, { ok: true, id: result.key.id });
        } else {
          reply(502, { ok: false, error: "send failed (see wa-logs.txt)" });
        }
      } catch (e: any) {
        reply(500, { ok: false, error: String(e?.message ?? e) });
      }
    });
  });
  server.on("error", (e) => mcpLogger.error({ err: e }, "Send endpoint error"));
  server.listen(SEND_PORT, "127.0.0.1", () => {
    mcpLogger.info(`Send endpoint listening on 127.0.0.1:${SEND_PORT}`);
  });
  return server;
}

async function main() {
  mcpLogger.info("Starting WhatsApp MCP Server...");

  let whatsappSocket: WhatsAppSocket | null = null;

  // Only the detached launchd daemon (BRIDGE_DETACHED=1) opens the WhatsApp
  // connection. Every session-spawned instance (Claude Code / Desktop MCP stdio
  // child) is ALWAYS a read-only secondary that answers queries from the shared
  // SQLite DB and never touches WhatsApp.
  //
  // Why (2026-06-15, Shraga): previously *every* instance raced for the
  // port-19542 lock and "won the lock" == "connect to WhatsApp". So whenever the
  // daemon briefly died (KeepAlive gap) or during a launchctl reload, a
  // short-lived session child could grab the lock and open a FRESH WhatsApp
  // connection -- each one a new linked-device sync = a "sync complete" phone
  // notification, and under the resulting multi-socket contention Baileys'
  // executeInitQueries timed out (statusCode 408) and forced reconnects, which
  // bounced the primary role between processes and produced all-day notification
  // spam. Gating the connection on BRIDGE_DETACHED makes the daemon the single,
  // stable connector and removes the role-bounce churn at the source. Session
  // children no longer bind the lock at all, so they can never block the daemon
  // from (re)claiming it either.
  const isConnector = process.env.BRIDGE_DETACHED === "1";
  const isPrimary = isConnector ? await acquireConnectorLock() : false;

  if (isConnector && !isPrimary) {
    mcpLogger.warn(
      "Detached connector could not acquire lock :19542 (another connector holds it). Running read-only; launchd KeepAlive will retry on next restart."
    );
  }

  try {
    mcpLogger.info("Initializing database...");
    initializeDatabase();
    mcpLogger.info("Database initialized successfully.");

    if (isPrimary) {
      // Rotate the primary's own logs only after we hold the lock,
      // so secondaries never rename a file the primary has open.
      rotateIfTooBig(`${dataDir}/wa-logs.txt`);
      rotateIfTooBig(`${dataDir}/mcp-logs.txt`);

      mcpLogger.info("Designated connector: connecting to WhatsApp...");
      whatsappSocket = await startWhatsAppConnection(waLogger);
      mcpLogger.info("WhatsApp connection process initiated.");

      // Expose the loopback send endpoint so the send_message MCP tool (which
      // runs in socket-less session children) routes sends through this one
      // connection. Primary/daemon only.
      startSendServer(whatsappSocket);
    } else {
      mcpLogger.info(
        `${isConnector ? "Connector (lock busy)" : "Session instance"}: skipping WhatsApp connection. MCP queries read from the shared SQLite DB.`
      );
    }
  } catch (error: any) {
    mcpLogger.fatal(
      { err: error },
      "Failed during initialization or WhatsApp connection attempt"
    );
    process.exit(1);
  }

  try {
    mcpLogger.info("Starting MCP server...");
    await startMcpServer(whatsappSocket, mcpLogger, waLogger);
    mcpLogger.info("MCP Server started and listening.");
  } catch (error: any) {
    mcpLogger.fatal({ err: error }, "Failed to start MCP server");
    process.exit(1);
  }

  mcpLogger.info(`Application setup complete. Running as ${isPrimary ? 'PRIMARY' : 'SECONDARY'}...`);
}

async function shutdown(signal: string) {
  mcpLogger.info(`Received ${signal}. Shutting down gracefully...`);

  waLogger.flush();
  mcpLogger.flush();

  process.exit(0);
}

process.on("SIGINT", () => shutdown("SIGINT"));
process.on("SIGTERM", () => shutdown("SIGTERM"));

// Handle EPIPE gracefully on stdout writes (transient pipe blips).
// Real parent-disconnect is detected via stdin EOF + ppid watchdog below.
process.on("uncaughtException", (err: any) => {
  if (err.code === "EPIPE") {
    mcpLogger.warn("EPIPE on stdout (Claude closed pipe). Ignoring.");
    return;
  }
  mcpLogger.fatal({ err }, "Uncaught exception");
  process.exit(1);
});

// When running as a detached daemon (launchd, nohup), the parent-coupled
// shutdown logic does not apply. Set BRIDGE_DETACHED=1 to skip the stdin
// watcher and the parent-orphan watchdog. The MCP transport still works via
// stdio if a controller pipes to it, but the bridge no longer self-terminates
// just because the parent went away.
if (process.env.BRIDGE_DETACHED !== "1") {
  // Cooperative shutdown: stdin EOF means the MCP client closed its write side.
  process.stdin.on("end", () => {
    mcpLogger.info("stdin EOF (parent closed). Shutting down.");
    shutdown("stdin-end");
  });

  // Safety net for when stdin EOF does not arrive (parent crash / kill -9 of the
  // spawning session). On macOS an orphan is reparented to launchd (ppid 1), but
  // we exit on ANY ppid change: for a session child the parent is the spawning
  // Claude process, so a changed ppid can only mean that process is gone == the
  // session ended. Exiting on any change (not just reparent-to-1) is the backstop
  // that stops read-only secondaries from piling up across days. Only armed for
  // session children -- the daemon sets BRIDGE_DETACHED and skips this whole
  // block. (broadened 2026-06-15, Shraga)
  const initialPpid = process.ppid;
  const parentWatchdog = setInterval(() => {
    if (process.ppid !== initialPpid) {
      mcpLogger.info(
        `Parent gone (ppid ${initialPpid} -> ${process.ppid}). Shutting down.`
      );
      shutdown("parent-orphaned");
    }
  }, 30000);
  parentWatchdog.unref();
}

main().catch((error) => {
  mcpLogger.fatal({ err: error }, "Unhandled error during application startup");
  waLogger.flush();
  mcpLogger.flush();
  process.exit(1);
});
