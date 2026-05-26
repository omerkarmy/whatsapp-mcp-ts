import { pino } from "pino";
import { createServer } from "node:net";
import { existsSync, statSync, renameSync } from "node:fs";
import { initializeDatabase } from "./database.ts";
import { startWhatsAppConnection, type WhatsAppSocket } from "./whatsapp.ts";
import { startMcpServer } from "./mcp.ts";

// Redirect console.* to stderr so Baileys' internal logging (libsignal)
// doesn't corrupt the MCP stdio channel on stdout
const stderrWrite = (...args: any[]) => { process.stderr.write(args.join(' ') + '\n'); };
console.log = stderrWrite;
console.info = stderrWrite;
console.debug = stderrWrite;

const dataDir = process.env.WHATSAPP_MCP_DATA_DIR || '.';
const LOCK_PORT = 19542; // Arbitrary port used as a mutex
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

async function main() {
  mcpLogger.info("Starting WhatsApp MCP Server...");

  let whatsappSocket: WhatsAppSocket | null = null;
  const isPrimary = await tryAcquireLock();

  try {
    mcpLogger.info("Initializing database...");
    initializeDatabase();
    mcpLogger.info("Database initialized successfully.");

    if (isPrimary) {
      // Rotate the primary's own logs only after we hold the lock,
      // so secondaries never rename a file the primary has open.
      rotateIfTooBig(`${dataDir}/wa-logs.txt`);
      rotateIfTooBig(`${dataDir}/mcp-logs.txt`);

      mcpLogger.info("Primary instance: connecting to WhatsApp...");
      whatsappSocket = await startWhatsAppConnection(waLogger);
      mcpLogger.info("WhatsApp connection process initiated.");
    } else {
      mcpLogger.info("Secondary instance: skipping WhatsApp connection (another instance is connected). MCP queries will read from shared database.");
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

  // Safety net: if our parent dies without closing stdin (crash/kill -9),
  // we get reparented to launchd (ppid=1). Poll every 30s and exit.
  const initialPpid = process.ppid;
  const parentWatchdog = setInterval(() => {
    if (process.ppid !== initialPpid && process.ppid <= 1) {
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
