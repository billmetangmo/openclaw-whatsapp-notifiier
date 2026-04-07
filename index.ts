const SSE_URL = process.env.SSE_URL?.trim();
if (!SSE_URL) {
  throw new Error("SSE_URL env var is required.");
}
const MAX_BACKOFF_MS = 30_000;

const OPENCLAW_BASE_URL =
  process.env.OPENCLAW_BASE_URL?.replace(/\/$/, "") ?? "http://127.0.0.1:18789";
const OPENCLAW_TOOLS_INVOKE_URL = `${OPENCLAW_BASE_URL}/tools/invoke`;
const OPENCLAW_CHANNEL = process.env.OPENCLAW_CHANNEL ?? "whatsapp";
const OPENCLAW_ACCOUNT = process.env.OPENCLAW_ACCOUNT;
const OPENCLAW_API_TOKEN = process.env.OPENCLAW_API_TOKEN;

const DEFAULT_TARGET = process.env.WA_TARGET_NUMBER
  ? resolveWhatsAppTarget(process.env.WA_TARGET_NUMBER)
  : null;

// Keeps message delivery ordered even if incoming SSE bursts.
let sendQueue = Promise.resolve();

const wait = (ms: number) =>
  new Promise<void>((resolve) => {
    setTimeout(resolve, ms);
  });

function resolveWhatsAppTarget(input: string | undefined): string {
  if (!input || !input.trim()) {
    throw new Error("Target number is missing.");
  }

  const value = input.trim();

  // Group/JID style targets are accepted as-is.
  if (value.includes("@")) {
    return value;
  }

  const digits = value.replace(/[^\d]/g, "");
  if (!digits) {
    throw new Error("WA_TARGET_NUMBER is invalid. It must contain digits.");
  }

  if (value.startsWith("+")) {
    return `+${digits}`;
  }

  return `+${digits}`;
}

function resolveTargetFromTitle(title: unknown): string | null {
  if (typeof title !== "string" || !title.trim()) {
    return null;
  }

  try {
    return resolveWhatsAppTarget(title);
  } catch {
    return null;
  }
}

function formatForwardMessage(raw: string): string {
  try {
    const parsed = JSON.parse(raw) as Record<string, unknown>;
    const fields = [parsed.message, parsed.text, parsed.body];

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

function resolveEventTarget(raw: string): string | null {
  try {
    const parsed = JSON.parse(raw) as Record<string, unknown>;
    const titleTarget = resolveTargetFromTitle(parsed.title);
    if (titleTarget) {
      return titleTarget;
    }
  } catch {
    // Not JSON, fall back to default target if configured.
  }

  return DEFAULT_TARGET;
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

async function sendViaOpenClaw(target: string, text: string): Promise<void> {
  const message = text.trim();
  if (!message) {
    return;
  }

  const headers: Record<string, string> = {
    "Content-Type": "application/json",
  };

  if (OPENCLAW_API_TOKEN) {
    headers.Authorization = `Bearer ${OPENCLAW_API_TOKEN}`;
  }

  const args: Record<string, unknown> = {
    action: "send",
    channel: OPENCLAW_CHANNEL,
    target,
    message,
  };

  if (OPENCLAW_ACCOUNT) {
    args.account = OPENCLAW_ACCOUNT;
  }

  const response = await fetch(OPENCLAW_TOOLS_INVOKE_URL, {
    method: "POST",
    headers,
    body: JSON.stringify({
      tool: "message",
      action: "send",
      args,
    }),
  });

  if (response.ok) {
    return;
  }

  const details = (await response.text()).slice(0, 1_000).trim();
  const suffix = details ? ` - ${details}` : "";
  throw new Error(`OpenClaw send failed with status ${response.status}${suffix}`);
}

async function sendToWhatsApp(target: string, text: string): Promise<void> {
  let attempt = 0;
  while (attempt < 3) {
    try {
      attempt += 1;
      await sendViaOpenClaw(target, text);
      return;
    } catch (error) {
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
  const target = resolveEventTarget(rawData);
  if (!target) {
    console.warn("[SSE] skipped: no target number found in ntfy title and no WA_TARGET_NUMBER fallback configured.");
    return;
  }

  console.log("[SSE] forwarding via OpenClaw:", { target, channel: OPENCLAW_CHANNEL, outgoing });

  sendQueue = sendQueue
    .then(() => sendToWhatsApp(target, outgoing))
    .catch((error: unknown) => {
      console.error("Failed to forward message via OpenClaw:", error);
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

async function main() {
  console.log(
    `Forward target mode: dynamic from ntfy title${DEFAULT_TARGET ? ` (fallback: ${DEFAULT_TARGET})` : ""}`
  );
  console.log(`OpenClaw endpoint: ${OPENCLAW_TOOLS_INVOKE_URL} (channel: ${OPENCLAW_CHANNEL})`);
  await runSSEForever(enqueueForward);
}

void main().catch((error: unknown) => {
  console.error("Fatal error:", error);
  process.exitCode = 1;
});
