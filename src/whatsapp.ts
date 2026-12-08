import {
  makeWASocket,
  useMultiFileAuthState,
  fetchLatestBaileysVersion,
  fetchLatestWaWebVersion,
  makeCacheableSignalKeyStore,
  DisconnectReason,
  type WAMessage,
  type proto,
  isJidGroup,
  jidNormalizedUser,
  normalizeMessageContent,
} from "@whiskeysockets/baileys";

// Side-channel keys that ride alongside real content. Strip before type-detection.
const SIDE_CHANNEL_KEYS = new Set([
  "senderKeyDistributionMessage",
  "messageContextInfo",
]);

// Event payloads that legitimately carry no storable text: encryption key
// distribution, message-context side-channels, and app-state/protocol syncs.
// These are normal WhatsApp protocol traffic, NOT lost messages, so they must
// not inflate the bridge-health "drop rate" (which read 100% in quiet hours and
// looked like data loss). Only a content-bearing message we genuinely fail to
// parse counts as a real drop. (2026-06-15, Shraga)
const NON_CONTENT_MESSAGE_KEYS = new Set([
  "senderKeyDistributionMessage",
  "messageContextInfo",
  "protocolMessage", // REVOKE is captured as content above; the rest are app-state/ephemeral
  "reactionMessage", // captured as content above; listed defensively
  "pollUpdateMessage", // captured as content above; listed defensively
]);

// True when a message has no content-bearing payload by design, so skipping it
// is expected rather than a parse failure (used only for health accounting).
function isExpectedNonContent(msg: WAMessage): boolean {
  if (!msg.message) return true; // receipts, status, delivery notifications
  const contentKeys = Object.keys(msg.message).filter(
    (k) => !NON_CONTENT_MESSAGE_KEYS.has(k)
  );
  return contentKeys.length === 0;
}
import P from "pino";
import path from "node:path";
import open from "open";

import {
  initializeDatabase,
  storeMessage,
  storeChat,
  storeContact,
  recordBridgeHealth,
  type Message as DbMessage,
} from "./database.ts";

const AUTH_DIR = path.join(import.meta.dirname, "..", "auth_info");

export type WhatsAppSocket = ReturnType<typeof makeWASocket>;

function parseMessageForDb(msg: WAMessage): DbMessage | null {
  if (!msg.message || !msg.key || !msg.key.remoteJid) {
    return null;
  }

  // Unwrap envelopes: ephemeralMessage, viewOnceMessage(V2/Extension),
  // documentWithCaptionMessage, editedMessage. Baileys ships this helper;
  // accessing msg.message directly misses the inner content.
  const inner = normalizeMessageContent(msg.message) ?? msg.message;

  let content: string | null = null;

  if (inner.conversation) {
    content = inner.conversation;
  } else if (inner.extendedTextMessage?.text) {
    content = inner.extendedTextMessage.text;
  } else if (inner.imageMessage) {
    const cap = inner.imageMessage.caption;
    content = cap ? `[Image] ${cap}` : `[Image]`;
  } else if (inner.videoMessage) {
    const cap = inner.videoMessage.caption;
    content = cap ? `[Video] ${cap}` : `[Video]`;
  } else if (inner.documentMessage) {
    const m = inner.documentMessage;
    const label = m.caption || m.fileName || "";
    content = label ? `[Document] ${label}` : `[Document]`;
  } else if (inner.audioMessage) {
    content = `[Audio]`;
  } else if (inner.stickerMessage) {
    content = `[Sticker]`;
  } else if (inner.locationMessage?.address) {
    content = `[Location] ${inner.locationMessage.address}`;
  } else if (inner.contactMessage?.displayName) {
    content = `[Contact] ${inner.contactMessage.displayName}`;
  } else if (inner.contactsArrayMessage?.contacts?.length) {
    const names = inner.contactsArrayMessage.contacts
      .map((c) => c.displayName)
      .filter((n): n is string => !!n)
      .join(", ");
    content = `[Contacts] ${names || inner.contactsArrayMessage.contacts.length + " entries"}`;
  } else if (inner.pollCreationMessage?.name) {
    content = `[Poll] ${inner.pollCreationMessage.name}`;
  } else if (inner.pollUpdateMessage) {
    content = `[Poll Vote]`;
  } else if (inner.reactionMessage) {
    const emoji = inner.reactionMessage.text || "";
    const targetId = inner.reactionMessage.key?.id || "?";
    content = emoji ? `[Reaction: ${emoji}] on ${targetId}` : `[Reaction Removed] on ${targetId}`;
  } else if (inner.encReactionMessage) {
    content = `[Encrypted Reaction]`;
  } else if (inner.pinInChatMessage) {
    const targetId = inner.pinInChatMessage.key?.id || "?";
    const pinType = inner.pinInChatMessage.type;
    content = pinType === 2 ? `[Unpinned] ${targetId}` : `[Pinned] ${targetId}`;
  } else if (inner.protocolMessage) {
    // Revokes, ephemeral toggles, app-state syncs. Surface revokes as tombstones;
    // others are noisy but we log content-bearing protocol types for telemetry.
    const ptype = inner.protocolMessage.type;
    if (ptype === 0 /* REVOKE */) {
      const targetId = inner.protocolMessage.key?.id || "?";
      content = `[Deleted by sender] ${targetId}`;
    }
  } else if (inner.buttonsResponseMessage) {
    const sel = inner.buttonsResponseMessage.selectedDisplayText
      || inner.buttonsResponseMessage.selectedButtonId
      || "?";
    content = `[Button Response] ${sel}`;
  } else if (inner.listResponseMessage?.title) {
    content = `[List Response] ${inner.listResponseMessage.title}`;
  } else if (inner.templateButtonReplyMessage?.selectedDisplayText) {
    content = `[Template Reply] ${inner.templateButtonReplyMessage.selectedDisplayText}`;
  } else if (inner.buttonsMessage?.contentText) {
    content = `[Buttons] ${inner.buttonsMessage.contentText}`;
  } else if (inner.templateMessage?.hydratedTemplate?.hydratedContentText) {
    content = `[Template] ${inner.templateMessage.hydratedTemplate.hydratedContentText}`;
  } else if (inner.groupInviteMessage?.groupName) {
    content = `[Group Invite] ${inner.groupInviteMessage.groupName}`;
  } else {
    // Last resort: pick first content-bearing key (skip side-channels).
    // This catches future Baileys envelopes we have not enumerated.
    const contentKeys = Object.keys(inner).filter(
      (k) => !SIDE_CHANNEL_KEYS.has(k)
    );
    if (contentKeys.length > 0) {
      content = `[${contentKeys[0]}]`;
    }
  }

  if (!content) {
    return null;
  }

  // Use WhatsApp's original message timestamp (seconds since epoch)
  let timestampSeconds: number;

  if (msg.messageTimestamp != null) {
    // Handles number, bigint, and Long-like objects
    timestampSeconds = Number(msg.messageTimestamp);
  } else {
    // Fallback only if WA didn't give us a timestamp at all
    timestampSeconds = Date.now() / 1000;
  }

  const timestamp = new Date(timestampSeconds * 1000);

  let senderJid: string | null | undefined = msg.key.participant;
  if (!msg.key.fromMe && !senderJid && !isJidGroup(msg.key.remoteJid)) {
    senderJid = msg.key.remoteJid;
  }
  if (msg.key.fromMe && !isJidGroup(msg.key.remoteJid)) {
    senderJid = null;
  }

  return {
    id: msg.key.id!,
    chat_jid: msg.key.remoteJid,
    sender: senderJid ? jidNormalizedUser(senderJid) : null,
    content: content,
    timestamp: timestamp,
    is_from_me: msg.key.fromMe ?? false,
  };
}

// Reconnect attempt counter. Reset on successful 'connection: open'.
let reconnectAttempts = 0;

// ---------------------------------------------------------------------------
// Power gate (2026-07-09, Shraga). Root cause of the phone "sync" notification
// flood + the 2026-07-08 session corruption: on battery, macOS sleep/DarkWake
// cycles kill the socket every 1-2 min; each reconnect = a fresh linked-device
// sync = a push notification on Omer's phone, and reconnects mid-DarkWake get
// killed mid-handshake, which eventually desynced the Signal session state
// (13h of MessageCounterError, zero stored messages).
// Gate v2 (2026-07-11): reconnect only after 180s of proven continuous wake,
// REGARDLESS of power source. v1 waved through anything on AC, but the 07-10
// desync happened during sleep/wake churn ON AC (lid closed): every cycle
// reconnected mid-handshake until the Signal session corrupted again. Sleep
// stability is the real precondition, not the power source. Timer-drift
// detector: DarkWakes last 45-60s so they never accumulate 180s of unbroken
// ticks; a real working session does.
// WhatsApp queues offline messages, so the backlog lands on the next connect.
// Cost: a fresh daemon start waits up to 3 min before its first connect.
// ---------------------------------------------------------------------------
// Gate v3 (2026-10-25, Shraga): node timers on macOS run on mach_absolute_time,
// which stops in sleep, so the wall-clock gap between two 30s ticks is 30s plus
// the sleep in between. The old 90s threshold therefore missed any sleep under
// 60s, and lid-closed battery churn (45s DarkWakes, 45-75s sleeps) summed into
// fake "3 min of wake": false opens at 2026-10-23 07:00:37Z and 2026-10-25
// 05:40:20Z, 7 reconnect attempts mid-DarkWake, the class the gate exists to stop.
// Now: any gap over 45s (a sleep over 15s) resets the clock, and wakeStable()
// itself refuses while the drift tick has not run since a gap, because the gate
// check is a separate interval that can fire first after a wake. Replayed over
// the real pmset timeline: both false opens held, the legit opens unchanged.
const SLEEP_GAP_MS = 45_000;
let powerLastTick = Date.now();
let powerAwakeSince = Date.now();
setInterval(() => {
  const now = Date.now();
  if (now - powerLastTick > SLEEP_GAP_MS) powerAwakeSince = now; // gap => we slept
  powerLastTick = now;
}, 30_000).unref();

function wakeStable(): boolean {
  const now = Date.now();
  if (now - powerLastTick > SLEEP_GAP_MS) return false; // just woke, tick not run yet
  return now - powerAwakeSince > 180_000;
}

function waitForSuitablePower(logger: P.Logger): Promise<void> {
  if (wakeStable()) return Promise.resolve();
  logger.info(
    "Wake gate: no proven sustained wake yet. Suspending WhatsApp (re)connect until 3 min of unbroken wake."
  );
  return new Promise((resolve) => {
    const timer = setInterval(() => {
      if (wakeStable()) {
        clearInterval(timer);
        logger.info("Wake gate: 3 min sustained wake. Resuming connection.");
        resolve();
      }
    }, 30_000);
  });
}

export async function startWhatsAppConnection(
  logger: P.Logger
): Promise<WhatsAppSocket> {
  // Power gate covers the initial connect too: a launchd (re)start that lands
  // mid-sleep-cycle on battery idles here instead of churning. On a fresh
  // process, sustained-wake is zero, so battery starts wait for AC or 3 min
  // of proven wake.
  await waitForSuitablePower(logger);

  initializeDatabase();

  const { state, saveCreds } = await useMultiFileAuthState(AUTH_DIR);
  // Take the client version from WhatsApp Web itself (sw.js). The Baileys-repo
  // list went stale and the server answered every login with <failure
  // reason=405> from 2026-12-01 00:14Z. The repo list stays as the fallback.
  let { version, isLatest } = await fetchLatestWaWebVersion({});
  let versionSource = "web.whatsapp.com";
  // Diagnostic override: WA_VERSION_PIN=<client_revision> pins one build.
  const pin = Number(process.env.WA_VERSION_PIN || "");
  if (pin > 0) {
    version = [2, 3000, pin];
    isLatest = false;
    versionSource = "WA_VERSION_PIN";
  } else if (!isLatest) {
    ({ version, isLatest } = await fetchLatestBaileysVersion());
    versionSource = "baileys repo (web fetch failed)";
  }
  logger.info(
    `Using WA v${version.join(".")}, isLatest: ${isLatest}, source: ${versionSource}`
  );

  const sock = makeWASocket({
    version,
    logger,
    auth: {
      creds: state.creds,
      keys: makeCacheableSignalKeyStore(state.keys, logger),
    },
    generateHighQualityLinkPreview: true,
    // Ack-and-skip Meta AI (@bot) stanzas. Baileys 6.17.16 has no decode branch
    // for @bot, so it threw "Unknown message type" without acking; the server then
    // re-sent it at the head of the offline queue on every reconnect and nothing
    // behind it was delivered (deaf 2026-11-10 08:23Z to 22:39Z). shouldIgnoreJid
    // makes handleMessage ack before decode. We never read Meta AI chats.
    shouldIgnoreJid: (jid) => typeof jid === "string" && jid.endsWith("@bot"),
  });

  // WhatsApp now delivers status (story) updates as <status from=status@broadcast>
  // stanzas, not <message>. Baileys 6.17.16 has no CB:status handler, so they
  // were never acked: the server held the offline queue behind them (offline
  // batch never completed, events stayed buffered, nothing stored from
  // 2026-12-08 07:38Z) and closed the stream every ~50 min with the missing
  // <ack class=status>. Ack and skip; no reader uses stories.
  sock.ws.on("CB:status", async (node: any) => {
    const a = node?.attrs || {};
    if (!a.id || !a.from) return;
    const attrs: Record<string, string> = { id: a.id, to: a.from, class: "status" };
    if (a.type) attrs.type = a.type;
    if (a.participant) attrs.participant = a.participant;
    try {
      await sock.sendNode({ tag: "ack", attrs });
    } catch (err) {
      logger.warn({ err, id: a.id }, "failed to ack status stanza");
    }
  });

  sock.ev.process(async (events) => {
    if (events["connection.update"]) {
      const update = events["connection.update"];
      const { connection, lastDisconnect, qr } = update;

      if (qr) {
        logger.info(
          { qrCodeData: qr },
          "QR Code Received. Copy the qrCodeData string and use a QR code generator (e.g., online website) to display and scan it with your WhatsApp app."
        );
        // Only open QR in browser if WHATSAPP_SHOW_QR env var is set
        if (process.env.WHATSAPP_SHOW_QR === "true") {
          await open(`https://quickchart.io/qr?text=${encodeURIComponent(qr)}`);
        }
      }

      if (connection === "close") {
        const statusCode = (lastDisconnect?.error as any)?.output?.statusCode;
        // Log the raw code and the server's failure attrs: an unmapped code
        // (e.g. a <failure reason=...> node) otherwise shows only "Unknown".
        logger.warn(
          {
            statusCode,
            data: (lastDisconnect?.error as any)?.data,
            message: (lastDisconnect?.error as any)?.message,
          },
          `Connection closed. Reason: ${
            DisconnectReason[statusCode as number] || "Unknown"
          }`,
          lastDisconnect?.error
        );
        if (statusCode !== DisconnectReason.loggedOut) {
          recordBridgeHealth({ reconnects: 1 });
          // Exponential backoff, capped at 60s. Without this, tight reconnect
          // loops produced 48k+ disconnects/hr on 2026-05-25.
          reconnectAttempts += 1;
          const backoffMs = Math.min(1000 * 2 ** reconnectAttempts, 60000);
          logger.info(
            { attempt: reconnectAttempts, backoffMs },
            "Reconnecting after backoff..."
          );
          setTimeout(async () => {
            await waitForSuitablePower(logger);
            startWhatsAppConnection(logger);
          }, backoffMs);
        } else {
          logger.error(
            "Connection closed: Logged Out. Please delete auth_info and restart."
          );
          process.exit(1);
        }
      } else if (connection === "open") {
        reconnectAttempts = 0;
        logger.info(`Connection opened. WA user: ${sock.user?.name}`);
      }
    }

    if (events["creds.update"]) {
      await saveCreds();
      logger.info("Credentials saved.");
    }

    if (events["messaging-history.set"]) {
      const { chats, contacts, messages, isLatest, progress, syncType } =
        events["messaging-history.set"];
      if (contacts.length > 0) {
        logger.info(`Storing ${contacts.length} contacts from history sync.`);
        contacts.forEach((c) =>
          storeContact({
            jid: c.id,
            name: c.name ?? null,
            notify: c.notify ?? null,
            phoneNumber: (c as any).phoneNumber ?? null,
          })
        );
        logger.info(`Stored ${contacts.length} contacts from history sync.`);
      }

      logger.info(`Storing ${chats.length} chats from history sync.`);
      chats.forEach((chat) =>
        storeChat({
          jid: chat.id,
          name: chat.name,
          last_message_time: chat.conversationTimestamp
            ? new Date(Number(chat.conversationTimestamp) * 1000)
            : undefined,
        })
      );

      let storedCount = 0;
      let skippedCount = 0;
      messages.forEach((msg) => {
        const parsed = parseMessageForDb(msg);
        if (parsed) {
          storeMessage(parsed);
          storedCount++;
        } else {
          skippedCount++;
          const msgTypes = msg.message ? Object.keys(msg.message) : ['no-message'];
          logger.warn(
            { msgId: msg.key?.id, chatId: msg.key?.remoteJid, messageTypes: msgTypes },
            "Skipped storing history-sync message (parsing failed or unsupported type)"
          );
        }
      });
      logger.info(
        { stored: storedCount, skipped: skippedCount },
        `History sync: stored ${storedCount}, skipped ${skippedCount}`
      );
    }

    if (events["messages.upsert"]) {
      const { messages, type } = events["messages.upsert"];
      logger.info(
        { type, count: messages.length },
        "Received messages.upsert event"
      );

      if (type === "notify" || type === "append" || type === "prepend") {
        recordBridgeHealth({ events: messages.length });
        for (const msg of messages) {
          // Capture sender's WhatsApp display name into contacts table so
          // @lid JIDs resolve to readable names in list_chats / search_contacts.
          if (!msg.key.fromMe && msg.pushName) {
            const senderJid =
              msg.key.participant || msg.key.remoteJid || null;
            if (senderJid) {
              storeContact({
                jid: jidNormalizedUser(senderJid),
                notify: msg.pushName,
              });
            }
          }

          const parsed = parseMessageForDb(msg);
          if (parsed) {
            logger.info(
              {
                msgId: parsed.id,
                chatId: parsed.chat_jid,
                fromMe: parsed.is_from_me,
                sender: parsed.sender,
              },
              `Storing message: ${parsed.content.substring(0, 50)}...`
            );
            storeMessage(parsed);
            recordBridgeHealth({ stored: 1 });
          } else {
            const msgTypes = msg.message ? Object.keys(msg.message) : ['no-message'];
            if (isExpectedNonContent(msg)) {
              // Expected protocol noise (receipts, key distribution, app-state).
              // Not a drop; log at debug only and do NOT count toward health.
              logger.debug(
                { msgId: msg.key?.id, chatId: msg.key?.remoteJid, messageTypes: msgTypes },
                "Skipped non-content envelope (expected; not counted as a drop)"
              );
            } else {
              // A real, content-bearing message we failed to parse: this IS a
              // drop worth surfacing in the health gauge.
              recordBridgeHealth({ skipped: 1 });
              logger.warn(
                { msgId: msg.key?.id, chatId: msg.key?.remoteJid, messageTypes: msgTypes },
                "Skipped storing message (unrecognized content type -- real drop)"
              );
            }
          }
        }
      }
    }

    if (events["contacts.upsert"]) {
      const contacts = events["contacts.upsert"];
      logger.info({ count: contacts.length }, "Received contacts.upsert event");
      for (const c of contacts) {
        if (!c.id) continue;
        storeContact({
          jid: c.id,
          name: c.name ?? null,
          notify: c.notify ?? null,
          phoneNumber: (c as any).phoneNumber ?? null,
        });
      }
    }

    if (events["contacts.update"]) {
      const contacts = events["contacts.update"];
      logger.info({ count: contacts.length }, "Received contacts.update event");
      for (const c of contacts) {
        if (!c.id) continue;
        storeContact({
          jid: c.id,
          name: c.name ?? null,
          notify: c.notify ?? null,
          phoneNumber: (c as any).phoneNumber ?? null,
        });
      }
    }

    if (events["chats.update"]) {
      logger.info(
        { count: events["chats.update"].length },
        "Received chats.update event"
      );
      for (const chatUpdate of events["chats.update"]) {
        storeChat({
          jid: chatUpdate.id!,
          name: chatUpdate.name,
          last_message_time: chatUpdate.conversationTimestamp
            ? new Date(Number(chatUpdate.conversationTimestamp) * 1000)
            : undefined,
        });
      }
    }
  });

  return sock;
}

export async function sendWhatsAppMessage(
  logger: P.Logger,
  sock: WhatsAppSocket | null,
  recipientJid: string,
  text: string
): Promise<proto.WebMessageInfo | void> {
  if (!sock || !sock.user) {
    logger.error(
      "Cannot send message: WhatsApp socket not connected or initialized."
    );
    return;
  }
  if (!recipientJid) {
    logger.error("Cannot send message: Recipient JID is missing.");
    return;
  }
  if (!text) {
    logger.error("Cannot send message: Message text is empty.");
    return;
  }

  try {
    logger.info(
      `Sending message to ${recipientJid}: ${text.substring(0, 50)}...`
    );
    const normalizedJid = jidNormalizedUser(recipientJid);
    const result = await sock.sendMessage(normalizedJid, { text: text });
    logger.info({ msgId: result?.key.id }, "Message sent successfully");
    return result;
  } catch (error) {
    logger.error({ err: error, recipientJid }, "Failed to send message");
    return;
  }
}
