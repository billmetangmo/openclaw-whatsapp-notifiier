const SSE_URL = "https://ntfy.mongulu.cm/wa/sse";
const MAX_BACKOFF_MS = 30_000;

const wait = (ms: number) =>
  new Promise<void>((resolve) => {
    setTimeout(resolve, ms);
  });

async function streamOnce() {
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
        console.log(data);
      }

      separatorIndex = buffer.search(/\r?\n\r?\n/);
    }
  }
}

async function runForever() {
  let backoffMs = 1_000;
  while (true) {
    try {
      await streamOnce();
      backoffMs = 1_000;
    } catch (error) {
      console.error("Failed to read WhatsApp notification stream:", error);
      console.error(`Reconnecting in ${Math.round(backoffMs / 1000)}s...`);
      await wait(backoffMs);
      backoffMs = Math.min(backoffMs * 2, MAX_BACKOFF_MS);
    }
  }
}

void runForever();
