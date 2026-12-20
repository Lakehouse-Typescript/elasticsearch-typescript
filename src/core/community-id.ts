import { createHash } from "node:crypto";
import { ipAddressBytes, parseIpAddress, type IpAddress } from "./ip-address.js";

type CommunityTransportKind = "icmp" | "igmp" | "tcp" | "udp" | "gre" | "icmpv6" | "unknown" | "sctp";

interface CommunityTransport {
  number: number;
  kind: CommunityTransportKind;
}

const transportNames = new Map<string, CommunityTransport>([
  ["icmp", { number: 1, kind: "icmp" }],
  ["igmp", { number: 2, kind: "igmp" }],
  ["tcp", { number: 6, kind: "tcp" }],
  ["udp", { number: 17, kind: "udp" }],
  ["gre", { number: 47, kind: "gre" }],
  ["ipv6-icmp", { number: 58, kind: "icmpv6" }],
  ["icmpv6", { number: 58, kind: "icmpv6" }],
  ["eigrp", { number: 88, kind: "unknown" }],
  ["ospf", { number: 89, kind: "unknown" }],
  ["pim", { number: 103, kind: "unknown" }],
  ["sctp", { number: 132, kind: "sctp" }],
]);

const transportNumbers = new Map([...transportNames.values()].map((transport) => [transport.number, transport]));

const icmpV4CodeEquivalents = new Map<number, number>([
  [0, 8], [8, 0], [9, 10], [10, 9], [13, 14], [14, 13], [15, 16], [16, 15], [17, 18], [18, 17],
]);

const icmpV6CodeEquivalents = new Map<number, number>([
  [128, 129], [129, 128], [130, 131], [133, 134], [134, 133], [135, 136], [136, 135],
  [139, 140], [140, 139], [144, 145], [145, 144],
]);

function integerFromNumber(value: number): number {
  if (Number.isNaN(value)) return 0;
  if (value >= 0x7fff_ffff) return 0x7fff_ffff;
  if (value <= -0x8000_0000) return -0x8000_0000;
  return Math.trunc(value);
}

function integerFromString(value: string, fieldName: string): number {
  if (!/^[+-]?\d+$/u.test(value)) throw new Error(`unable to parse ${fieldName} [${value}]`);
  const integer = BigInt(value);
  if (integer < -0x8000_0000n || integer > 0x7fff_ffffn) throw new Error(`unable to parse ${fieldName} [${value}]`);
  return Number(integer);
}

function javaTypeName(value: unknown): string {
  if (typeof value === "string") return "java.lang.String";
  if (typeof value === "boolean") return "java.lang.Boolean";
  if (typeof value === "number") {
    if (Number.isInteger(value) && value >= -0x8000_0000 && value <= 0x7fff_ffff) return "java.lang.Integer";
    if (Number.isSafeInteger(value)) return "java.lang.Long";
    return "java.lang.Double";
  }
  if (Array.isArray(value)) return "java.util.ArrayList";
  if (value !== null && typeof value === "object") return "java.util.LinkedHashMap";
  return "null";
}

function parseIntFromObjectOrString(value: unknown, fieldName: string): number {
  if (value === null || value === undefined) return 0;
  if (typeof value === "number") return integerFromNumber(value);
  if (typeof value === "string") return integerFromString(value, fieldName);
  throw new Error(`unable to parse ${fieldName} [${String(value)}]`);
}

function protocolFromNumber(protocolNumber: number): CommunityTransport {
  if (protocolNumber < 0 || protocolNumber >= 255) {
    throw new Error(`invalid transport protocol number [${protocolNumber}]`);
  }
  return transportNumbers.get(protocolNumber) ?? { number: protocolNumber, kind: "unknown" };
}

function protocolFromValue(value: unknown): CommunityTransport {
  if (typeof value === "number") return protocolFromNumber(integerFromNumber(value));
  if (typeof value === "string") {
    const named = transportNames.get(value.toLowerCase());
    if (named) return named;
    try {
      return protocolFromNumber(integerFromString(value, "transport protocol"));
    } catch (error) {
      if (error instanceof Error && error.message.startsWith("invalid transport protocol number")) throw error;
      throw new Error(`could not convert string [${value}] to transport protocol`);
    }
  }
  throw new Error(`could not convert value of type [${javaTypeName(value)}] to transport protocol`);
}

function toUint16(value: number): Buffer {
  if (!Number.isInteger(value) || value < 0 || value > 65535) {
    throw new Error(`number [${value}] must be a value between 0 and 65535`);
  }
  const bytes = Buffer.alloc(2);
  bytes.writeUInt16BE(value, 0);
  return bytes;
}

function compareAddresses(left: bigint, right: bigint): number {
  return left < right ? -1 : left > right ? 1 : 0;
}

function requiredAddress(value: IpAddress | undefined, text: string): IpAddress {
  if (!value) throw new Error(`'${text}' is not an IP string literal.`);
  return value;
}

export function communityId(
  sourceIp: string,
  destinationIp: string,
  protocolValue: unknown,
  sourcePortValue: unknown | (() => unknown),
  destinationPortValue: unknown | (() => unknown),
  icmpTypeValue: unknown,
  icmpCodeValue: unknown,
  seed: number,
): string {
  const source = requiredAddress(parseIpAddress(sourceIp), sourceIp);
  const destination = requiredAddress(parseIpAddress(destinationIp), destinationIp);
  const protocol = protocolFromValue(protocolValue);
  let sourcePort = 0;
  let destinationPort = 0;
  let icmpType = 0;
  const usesPorts = protocol.kind === "tcp" || protocol.kind === "udp" || protocol.kind === "sctp";
  const isIcmp = protocol.kind === "icmp" || protocol.kind === "icmpv6";
  const hasPortFields = usesPorts || isIcmp;
  if (usesPorts) {
    const sourcePortFieldValue = typeof sourcePortValue === "function" ? sourcePortValue() : sourcePortValue;
    sourcePort = parseIntFromObjectOrString(sourcePortFieldValue, "source port");
    if (sourcePort < 1 || sourcePort > 65535) throw new Error(`invalid source port [${sourcePortFieldValue ?? "null"}]`);
    const destinationPortFieldValue = typeof destinationPortValue === "function" ? destinationPortValue() : destinationPortValue;
    destinationPort = parseIntFromObjectOrString(destinationPortFieldValue, "destination port");
    if (destinationPort < 1 || destinationPort > 65535) throw new Error(`invalid destination port [${destinationPortFieldValue ?? "null"}]`);
  } else if (isIcmp) {
    icmpType = parseIntFromObjectOrString(icmpTypeValue, "icmp type");
    const icmpCode = parseIntFromObjectOrString(icmpCodeValue, "icmp code");
    sourcePort = icmpType;
    const equivalents = protocol.kind === "icmpv6" ? icmpV6CodeEquivalents : icmpV4CodeEquivalents;
    destinationPort = equivalents.get(icmpType) ?? icmpCode;
  }

  const equivalents = protocol.kind === "icmpv6" ? icmpV6CodeEquivalents : icmpV4CodeEquivalents;
  const equivalent = isIcmp ? equivalents.get(icmpType) : undefined;
  const isOneWay = isIcmp && equivalent === undefined;
  const isOrdered = compareAddresses(source.value, destination.value) < 0
    || source.value === destination.value && sourcePort < destinationPort;
  const keepOrder = isOrdered || isOneWay;
  const sourceBytes = ipAddressBytes(source);
  const destinationBytes = ipAddressBytes(destination);
  const protocolBytes = toUint16(protocol.number << 8);
  const flowBytes = Buffer.concat([
    keepOrder ? sourceBytes : destinationBytes,
    keepOrder ? destinationBytes : sourceBytes,
    protocolBytes,
    ...(hasPortFields
      ? [
          toUint16(keepOrder ? sourcePort : destinationPort),
          toUint16(keepOrder ? destinationPort : sourcePort),
        ]
      : []),
  ]);
  const seedBytes = toUint16(seed);
  return `1:${createHash("sha1").update(seedBytes).update(flowBytes).digest("base64")}`;
}
