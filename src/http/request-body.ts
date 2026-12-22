import type { IncomingMessage } from "node:http";
import { ApiError, badRequest } from "../core/errors.js";
import { parseJsonWithNumberTokens } from "../core/json-number-tokens.js";

const bufferedRequestBodies = new WeakMap<IncomingMessage, Buffer>();

export async function readBody(request: IncomingMessage, maxBytes: number): Promise<Buffer> {
  const buffered = bufferedRequestBodies.get(request);
  if (buffered) return buffered;
  const chunks: Buffer[] = [];
  let length = 0;
  for await (const chunk of request) {
    const buffer = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk as Uint8Array | string);
    length += buffer.length;
    if (length > maxBytes) throw new ApiError(413, "content_too_large_exception", `request body exceeds ${maxBytes} bytes`);
    chunks.push(buffer);
  }
  const body = Buffer.concat(chunks);
  bufferedRequestBodies.set(request, body);
  return body;
}

export async function readJson(request: IncomingMessage, maxBytes: number): Promise<unknown> {
  const body = await readBody(request, maxBytes);
  if (body.length === 0) return {};
  try {
    return parseJsonWithNumberTokens(body.toString("utf8"));
  } catch {
    throw badRequest("request body must contain valid JSON");
  }
}
