export interface InferenceEvent {
  event: string;
  data: string;
}

/** Decode a provider's SSE frames, including its final unterminated frame. */
export async function* inferenceEvents(body: ReadableStream<Uint8Array>): AsyncGenerator<InferenceEvent> {
  const reader = body.getReader();
  const decoder = new TextDecoder();
  const endings = /\r\n?|\n/g;
  let skipLF = false;
  let tail = "";
  let event = "";
  const data: string[] = [];
  try {
    for (;;) {
      const { done, value } = await reader.read();
      // Scan each fragment once. At EOF finish the last line and dispatch it.
      const text = done ? decoder.decode() + "\n\n" : decoder.decode(value, { stream: true });
      let start = !done && skipLF && text.startsWith("\n") ? 1 : 0;
      if (text) skipLF = text.endsWith("\r");
      endings.lastIndex = start;
      for (let match; (match = endings.exec(text));) {
        const line = tail + text.slice(start, match.index);
        tail = "";
        start = endings.lastIndex;
        if (line === "data" || line.startsWith("data:")) {
          data.push(line.slice(line[5] === " " ? 6 : 5));
        } else if (line.startsWith("event:")) {
          event = line.slice(6).trim();
        } else if (!line && (event || data.length)) {
          const payload = data.join("\n");
          if (payload.trim() === "[DONE]") return;
          yield { event, data: payload };
          event = "";
          data.length = 0;
        }
      }
      if (done) return;
      tail += text.slice(start);
    }
  } finally {
    void reader.cancel().catch(() => undefined);
    reader.releaseLock();
  }
}
