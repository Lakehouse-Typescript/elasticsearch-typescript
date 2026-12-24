import type { IncomingMessage } from "node:http";
import { promisify } from "node:util";
import { gunzip, inflate, inflateRaw } from "node:zlib";
import { ApiError, badRequest } from "../core/errors.js";
import { parseJsonWithNumberTokens } from "../core/json-number-tokens.js";

const bufferedRequestBodies = new WeakMap<IncomingMessage, Buffer>();

const gunzipBody = promisify(gunzip);
const inflateBody = promisify(inflate);
const inflateRawBody = promisify(inflateRaw);

/** `deflate` means a zlib stream, but some clients send raw deflate data without the zlib header. */
function hasZlibHeader(body: Buffer): boolean {
  return body.length >= 2 && (body[0]! & 0x0f) === 8 && body.readUInt16BE(0) % 31 === 0;
}

/** Decodes a `Content-Encoding` request body. The size limit applies to the decoded bytes as well. */
async function decodeBody(body: Buffer, encodingHeader: string | undefined, maxBytes: number): Promise<Buffer> {
  const encoding = (encodingHeader ?? "identity").trim().toLowerCase();
  if (body.length === 0 || encoding === "" || encoding === "identity") return body;
  const options = { maxOutputLength: maxBytes };
  try {
    if (encoding === "gzip" || encoding === "x-gzip") return await gunzipBody(body, options);
    if (encoding === "deflate") return await (hasZlibHeader(body) ? inflateBody : inflateRawBody)(body, options);
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ERR_BUFFER_TOO_LARGE") {
      throw new ApiError(413, "content_too_large_exception", `decompressed request body exceeds ${maxBytes} bytes`);
    }
    throw badRequest(`request body is not valid [${encoding}] data`);
  }
  throw new ApiError(415, "unsupported_media_type_exception", `Content-Encoding [${encoding}] is not supported`);
}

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
  const body = await decodeBody(Buffer.concat(chunks), request.headers["content-encoding"], maxBytes);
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
