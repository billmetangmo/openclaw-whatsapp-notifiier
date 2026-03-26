import { Boom } from "@hapi/boom";
import makeWASocket, {
  Browsers,
  DisconnectReason,
  WASocket,
  fetchLatestWaWebVersion,
  useMultiFileAuthState,
} from "@whiskeysockets/baileys";
import qrcode from "qrcode-terminal";

const SSE_URL = process.env.SSE_URL ?? "https://ntfy.mongulu.cm/wa/sse";
const AUTH_DIR = process.env.WA_AUTH_DIR ?? "./auth_info_baileys";
const MAX_BACKOFF_MS = 30_000;
const TARGET_JID = resolveTargetJid(process.env.WA_TARGET_NUMBER);
const PAIRING_NUMBER = process.env.WA_PAIRING_NUMBER?.replace(/[^\d]/g, "");

let socket: WASocket | null = null;
let socketPromise: Promise<WASocket> | null = null;
let loggedOut = false;

// Keeps message delivery ordered even if incoming SSE bursts.
let sendQueue = Promise.resolve();

const wait = (ms: number) =>
  new Promise<void>((resolve) => {
    setTimeout(resolve, ms);
  });

function resolveTargetJid(input: string | undefined): string {
  if (!input || !input.trim()) {
    throw new Error(
      "Missing WA_TARGET_NUMBER. Example: WA_TARGET_NUMBER=237612345678 or WA_TARGET_NUMBER=237612345678@s.whatsapp.net"
    );
  }

  const value = input.trim();
  if (value.endsWith("@s.whatsapp.net")) {
    return value;
  }

  const digits = value.replace(/[^\d]/g, "");
  if (!digits) {
    throw new Error("WA_TARGET_NUMBER is invalid. It must contain digits.");
  }

  return `${digits}@s.whatsapp.net`;
}

function formatForwardMessage(raw: string): string {
  try {
    const parsed = JSON.parse(raw) as Record<string, unknown>;
    const fields = [parsed.message, parsed.text, parsed.body, parsed.title];

    for (const field of fields) {
      if (typeof field === "string" && field.trim()) {
        return field;
      }
    }

    return JSON.stringify(parsed);
  } catch {
    return raw;
  }
}

function shouldSkipEvent(raw: string): boolean {
  const trimmed = raw.trim();
  if (!trimmed) {
    return true;
  }

  const lower = trimmed.toLowerCase();
  if (lower === "keepalive" || lower === "heartbeat" || lower === "ping") {
    return true;
  }

  try {
    const parsed = JSON.parse(trimmed) as Record<string, unknown>;
    const event = typeof parsed.event === "string" ? parsed.event.toLowerCase() : "";
    const hasMessageContent =
      typeof parsed.message === "string" ||
      typeof parsed.text === "string" ||
      typeof parsed.body === "string" ||
      typeof parsed.title === "string";

    if (!hasMessageContent && (event === "keepalive" || event === "heartbeat" || event === "open")) {
      return true;
    }
  } catch {
    // Not JSON, continue with raw checks only.
  }

  return false;
}

async function initSocket(): Promise<WASocket> {
  if (loggedOut) {
    throw new Error("WhatsApp session is logged out. Delete auth folder and re-authenticate.");
  }

  const { state, saveCreds } = await useMultiFileAuthState(AUTH_DIR);
  const { version } = await fetchLatestWaWebVersion();
  console.log(`Using WA Web version: ${version.join(".")}`);

  const nextSocket = makeWASocket({
    auth: state,
    version,
    browser: Browsers.macOS("Desktop"),
    printQRInTerminal: true,
  });

  nextSocket.ev.on("creds.update", saveCreds);

  return await new Promise<WASocket>((resolve, reject) => {
    let opened = false;
    let pairingCodeRequested = false;

    nextSocket.ev.on("connection.update", (update) => {
      if (update.qr) {
        console.log("Scan this QR with WhatsApp > Linked devices:");
        qrcode.generate(update.qr, { small: true });
        console.log(`QR raw token: ${update.qr}`);
        console.log(
          `QR URL: https://api.qrserver.com/v1/create-qr-code/?size=300x300&data=${encodeURIComponent(update.qr)}`
        );
      }

      const isRegistered = Boolean(nextSocket.authState.creds.registered);
      if (!isRegistered && PAIRING_NUMBER && !pairingCodeRequested) {
        pairingCodeRequested = true;
        void nextSocket
          .requestPairingCode(PAIRING_NUMBER)
          .then((code) => {
            console.log(`Pairing code for ${PAIRING_NUMBER}: ${code}`);
          })
          .catch((error) => {
            pairingCodeRequested = false;
            console.error("Failed to request pairing code:", error);
          });
      }

      if (update.connection === "open") {
        opened = true;
        console.log("WhatsApp connected.");
        resolve(nextSocket);
        return;
      }

      if (update.connection === "close") {
        const statusCode = (update.lastDisconnect?.error as Boom | undefined)?.output?.statusCode;
        const canReconnect = statusCode !== DisconnectReason.loggedOut;

        socket = null;
        if (!canReconnect) {
          loggedOut = true;
        }

        const reason = `WhatsApp connection closed (status: ${statusCode ?? "unknown"})`;
        if (!opened) {
          reject(new Error(reason));
          return;
        }

        console.error(reason);
        if (canReconnect) {
          void ensureSocket();
        } else {
          console.error("Session logged out. Remove auth folder and scan QR again.");
        }
      }
    });
  });
}

async function ensureSocket(): Promise<WASocket> {
  if (socket) {
    return socket;
  }

  if (!socketPromise) {
    socketPromise = initSocket()
      .then((readySocket) => {
        socket = readySocket;
        return readySocket;
      })
      .finally(() => {
        socketPromise = null;
      });
  }

  return await socketPromise;
}

async function sendToWhatsApp(text: string): Promise<void> {
  const message = text.trim();
  if (!message) {
    return;
  }

  let attempt = 0;
  while (attempt < 3) {
    try {
      attempt += 1;
      const activeSocket = await ensureSocket();
      await activeSocket.sendMessage(TARGET_JID, { text: message });
      return;
    } catch (error) {
      socket = null;
      if (attempt >= 3) {
        throw error;
      }
      await wait(1_000 * attempt);
    }
  }
}

function enqueueForward(rawData: string): void {
  console.log("[SSE] received:", rawData);

  if (shouldSkipEvent(rawData)) {
    console.log("[SSE] skipped (keepalive/heartbeat).");
    return;
  }

  const outgoing = formatForwardMessage(rawData);
  console.log("[SSE] forwarding to WhatsApp:", outgoing);

  sendQueue = sendQueue
    .then(() => sendToWhatsApp(outgoing))
    .catch((error: unknown) => {
      console.error("Failed to forward message to WhatsApp:", error);
    });
}

async function streamOnce(onMessage: (data: string) => void) {
  const response = await fetch(SSE_URL, {
    headers: {
      Accept: "text/event-stream",
      "Cache-Control": "no-cache",
    },
  });

  if (!response.ok) {
    const details = (await response.text()).slice(0, 300).trim();
    const suffix = details ? ` - ${details}` : "";
    throw new Error(`SSE request failed with status ${response.status}${suffix}`);
  }

  if (!response.body) {
    throw new Error("SSE response did not include a readable body");
  }

  const decoder = new TextDecoder();
  let buffer = "";

  for await (const chunk of response.body) {
    buffer += decoder.decode(chunk, { stream: true });

    let separatorIndex = buffer.search(/\r?\n\r?\n/);
    while (separatorIndex !== -1) {
      const rawEvent = buffer.slice(0, separatorIndex);
      const separator = buffer.slice(separatorIndex).match(/^\r?\n\r?\n/)?.[0] ?? "\n\n";
      buffer = buffer.slice(separatorIndex + separator.length);

      const data = rawEvent
        .split(/\r?\n/)
        .filter((line) => line.startsWith("data:"))
        .map((line) => line.slice(5).trimStart())
        .join("\n");

      if (data) {
        onMessage(data);
      }

      separatorIndex = buffer.search(/\r?\n\r?\n/);
    }
  }
}

async function runSSEForever(onMessage: (data: string) => void): Promise<void> {
  let backoffMs = 1_000;
  while (true) {
    try {
      await streamOnce(onMessage);
      backoffMs = 1_000;
    } catch (error) {
      console.error("Failed to read WhatsApp notification stream:", error);
      console.error(`Reconnecting to SSE in ${Math.round(backoffMs / 1000)}s...`);
      await wait(backoffMs);
      backoffMs = Math.min(backoffMs * 2, MAX_BACKOFF_MS);
    }
  }
}

async function ensureSocketForever(): Promise<void> {
  let backoffMs = 1_000;
  while (!loggedOut) {
    try {
      await ensureSocket();
      return;
    } catch (error) {
      console.error("Failed to initialize WhatsApp socket:", error);
      console.error(`Retrying WhatsApp connection in ${Math.round(backoffMs / 1000)}s...`);
      await wait(backoffMs);
      backoffMs = Math.min(backoffMs * 2, MAX_BACKOFF_MS);
    }
  }
}

async function main() {
  console.log(`Forward target: ${TARGET_JID}`);
  void ensureSocketForever();
  await runSSEForever(enqueueForward);
}

void main().catch((error: unknown) => {
  console.error("Fatal error:", error);
  process.exitCode = 1;
});
