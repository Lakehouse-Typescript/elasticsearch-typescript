import { isIP } from "node:net";

export interface IpAddress {
  version: 4 | 6;
  bits: 32 | 128;
  value: bigint;
}

export function parseIpAddress(address: string): IpAddress | undefined {
  const version = isIP(address);
  if (version === 4) {
    const value = address.split(".").reduce((result, part) => (result << 8n) | BigInt(Number(part)), 0n);
    return { version: 4, bits: 32, value };
  }
  if (version !== 6) return undefined;

  let normalized = address.toLowerCase().split("%", 1)[0]!;
  if (normalized.includes(".")) {
    const lastColon = normalized.lastIndexOf(":");
    const ipv4 = parseIpAddress(normalized.slice(lastColon + 1));
    if (!ipv4 || ipv4.version !== 4) return undefined;
    normalized = normalized.slice(0, lastColon + 1)
      + ((ipv4.value >> 16n) & 0xffffn).toString(16) + ":"
      + (ipv4.value & 0xffffn).toString(16);
  }

  const halves = normalized.split("::");
  if (halves.length > 2) return undefined;
  const left = halves[0] ? halves[0]!.split(":") : [];
  const right = halves.length === 2 && halves[1] ? halves[1]!.split(":") : [];
  const missing = 8 - left.length - right.length;
  if ((halves.length === 1 && missing !== 0) || missing < 0) return undefined;
  const groups = [...left, ...Array(missing).fill("0"), ...right];
  const value = groups.reduce((result, group) => (result << 16n) | BigInt(parseInt(group, 16)), 0n);
  return { version: 6, bits: 128, value };
}

export function ipAddressBytes(address: IpAddress): Buffer {
  const bytes = Buffer.alloc(address.bits / 8);
  let value = address.value;
  for (let index = bytes.length - 1; index >= 0; index -= 1) {
    bytes[index] = Number(value & 0xffn);
    value >>= 8n;
  }
  return bytes;
}
