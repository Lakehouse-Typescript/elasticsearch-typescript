import { lookup as resolveHost } from "node:dns/promises";
import { request as httpRequest, type RequestOptions as HttpRequestOptions } from "node:http";
import { isIP } from "node:net";
import { request as httpsRequest } from "node:https";
import { Readable } from "node:stream";
import { badRequest } from "./errors.js";

interface ResolvedAddress {
  address: string;
  family: 4 | 6;
}

function ipv4IsPublic(address: string): boolean {
  const octets = address.split(".").map(Number);
  if (octets.length !== 4 || octets.some((octet) => !Number.isInteger(octet) || octet < 0 || octet > 255)) return false;
  const [first, second, third] = octets as [number, number, number, number];
  return first !== 0 && first !== 10 && first !== 127 && first < 224
    && !(first === 100 && second >= 64 && second <= 127)
    && !(first === 169 && second === 254)
    && !(first === 172 && second >= 16 && second <= 31)
    && !(first === 192 && second === 0 && third === 0)
    && !(first === 192 && second === 0 && third === 2)
    && !(first === 192 && second === 88 && third === 99)
    && !(first === 192 && second === 168)
    && !(first === 198 && (second === 18 || second === 19))
    && !(first === 198 && second === 51 && third === 100)
    && !(first === 203 && second === 0 && third === 113);
}

function ipv6Words(address: string): number[] | undefined {
  const normalized = address.toLowerCase().split("%")[0]!;
  const embeddedIpv4 = /(?:^|:)(\d+\.\d+\.\d+\.\d+)$/.exec(normalized)?.[1];
  let input = normalized;
  if (embeddedIpv4) {
    const octets = embeddedIpv4.split(".").map(Number);
    if (octets.length !== 4 || octets.some((octet) => !Number.isInteger(octet) || octet < 0 || octet > 255)) return undefined;
    const hex = `${((octets[0]! << 8) | octets[1]!).toString(16)}:${((octets[2]! << 8) | octets[3]!).toString(16)}`;
    input = `${normalized.slice(0, normalized.length - embeddedIpv4.length)}${hex}`;
  }
  const split = input.split("::");
  if (split.length > 2) return undefined;
  const left = split[0] ? split[0].split(":") : [];
  const right = split.length === 2 && split[1] ? split[1].split(":") : [];
  const missing = 8 - left.length - right.length;
  if (missing < 0 || (split.length === 1 && missing !== 0)) return undefined;
  const groups = [...left, ...Array.from({ length: missing }, () => "0"), ...right];
  const words = groups.map((group) => Number.parseInt(group || "0", 16));
  return words.length === 8 && words.every((word) => Number.isInteger(word) && word >= 0 && word <= 0xffff)
    ? words
    : undefined;
}

function addressIsPublic(address: string): boolean {
  const family = isIP(address);
  if (family === 4) return ipv4IsPublic(address);
  if (family !== 6) return false;
  const words = ipv6Words(address);
  if (!words) return false;
  if (words.slice(0, 5).every((word) => word === 0) && words[5] === 0xffff) {
    const mapped = `${words[6]! >> 8}.${words[6]! & 255}.${words[7]! >> 8}.${words[7]! & 255}`;
    return ipv4IsPublic(mapped);
  }
  const globalUnicast = (words[0]! & 0xe000) === 0x2000;
  const documentation = words[0] === 0x2001 && words[1] === 0x0db8;
  const special2001 = words[0] === 0x2001 && words[1]! <= 0x01ff;
  const transition = words[0] === 0x2002;
  const nat64 = words[0] === 0x0064 && words[1] === 0xff9b;
  const documentationV2 = words[0] === 0x3fff;
  return globalUnicast && !documentation && !special2001 && !transition && !nat64 && !documentationV2;
}

async function resolvePublicAddress(hostname: string): Promise<ResolvedAddress> {
  const host = hostname.replace(/^\[|\]$/g, "");
  const directFamily = isIP(host);
  const addresses = directFamily === 0
    ? await resolveHost(host, { all: true, verbatim: true })
    : [{ address: host, family: directFamily }];
  if (addresses.length === 0 || addresses.some(({ address }) => !addressIsPublic(address))) {
    throw badRequest("outbound HTTP requests must target a public IP address");
  }
  const selected = addresses[0]!;
  return { address: selected.address, family: selected.family as 4 | 6 };
}

export async function safeHttpRequest(
  url: URL,
  options: {
    method?: string;
    headers?: HeadersInit;
    body?: string | Uint8Array;
    signal?: AbortSignal;
  } = {},
): Promise<Response> {
  if (url.protocol !== "http:" && url.protocol !== "https:") {
    throw badRequest("outbound HTTP requests must use HTTP or HTTPS");
  }
  if (url.username || url.password) throw badRequest("outbound HTTP request URLs cannot contain credentials");
  const address = await resolvePublicAddress(url.hostname);
  const headers = Object.fromEntries(new Headers(options.headers).entries());
  const pinnedLookup: NonNullable<HttpRequestOptions["lookup"]> = (_hostname, lookupOptions, callback) => {
    if (typeof lookupOptions === "object" && lookupOptions.all) {
      callback(null, [address]);
    } else {
      callback(null, address.address, address.family);
    }
  };
  const requestOptions: HttpRequestOptions = {
    method: options.method ?? "GET",
    headers,
    lookup: pinnedLookup,
    ...(options.signal ? { signal: options.signal } : {}),
  };
  const request = (url.protocol === "https:" ? httpsRequest : httpRequest)(url, requestOptions);
  return await new Promise<Response>((resolve, reject) => {
    request.once("error", reject);
    request.once("response", (incoming) => {
      const status = incoming.statusCode ?? 502;
      const responseHeaders = new Headers();
      for (const [name, value] of Object.entries(incoming.headers)) {
        if (typeof value === "string") responseHeaders.set(name, value);
        else if (Array.isArray(value)) responseHeaders.set(name, value.join(", "));
      }
      const body = status === 204 || status === 205 || status === 304
        ? null
        : Readable.toWeb(incoming) as unknown as ReadableStream<Uint8Array>;
      if (body === null) incoming.resume();
      resolve(new Response(body, { status, headers: responseHeaders }));
    });
    if (options.body !== undefined) request.end(options.body);
    else request.end();
  });
}
