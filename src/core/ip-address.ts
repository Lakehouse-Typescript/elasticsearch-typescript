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

export function ipAddressValue(address: IpAddress): bigint {
  return address.version === 4 ? (0xffffn << 32n) | address.value : address.value;
}

export function formatIpAddressValue(value: bigint): string {
  const ipv4Base = 0xffffn << 32n;
  if (value >= ipv4Base && value <= ipv4Base + 0xffffffffn) {
    return [24n, 16n, 8n, 0n].map((shift) => String((value >> shift) & 255n)).join(".");
  }
  const groups = Array.from({ length: 8 }, (_, index) => ((value >> BigInt((7 - index) * 16)) & 0xffffn).toString(16));
  return new URL(`http://[${groups.join(":")}]/`).hostname.slice(1, -1);
}

export function parseIpCidr(value: string): { lower: bigint; upper: bigint } | undefined {
  const match = /^(.+)\/(\d+)$/u.exec(value);
  if (!match) return undefined;
  const address = parseIpAddress(match[1]!);
  const prefix = Number(match[2]);
  if (!address || !Number.isInteger(prefix) || prefix < 0 || prefix > address.bits) return undefined;
  const hostBits = BigInt(address.bits - prefix);
  const lower = (address.value >> hostBits) << hostBits;
  const upper = lower + (1n << hostBits) - 1n;
  return {
    lower: ipAddressValue({ ...address, value: lower }),
    upper: ipAddressValue({ ...address, value: upper }),
  };
}
