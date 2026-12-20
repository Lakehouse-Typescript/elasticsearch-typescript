import { parseIpAddress, type IpAddress } from "./ip-address.js";

function inCidrRange(address: IpAddress, range: string): boolean {
  const parts = range.split("/");
  if (parts.length > 2) throw new Error(`invalid IP range [${range}]`);
  const network = parseIpAddress(parts[0]!);
  if (!network) throw new Error(`'${parts[0]}' is not an IP string literal.`);
  if (network.version !== address.version) return false;
  const prefix = parts[1] === undefined ? network.bits : Number(parts[1]);
  if (!Number.isInteger(prefix) || prefix < 0 || prefix > network.bits || !/^\d+$/u.test(parts[1] ?? String(network.bits))) {
    throw new Error(`invalid IP prefix length [${parts[1]}] in range [${range}]`);
  }
  const mask = prefix === 0 ? 0n : ((1n << BigInt(prefix)) - 1n) << BigInt(network.bits - prefix);
  return (address.value & mask) === (network.value & mask);
}

function isLoopback(address: IpAddress): boolean {
  if (address.version === 4) return (address.value >> 24n) === 127n;
  return address.value === 1n;
}

function isLinkLocalUnicast(address: IpAddress): boolean {
  return address.version === 4
    ? inCidrRange(address, "169.254.0.0/16")
    : inCidrRange(address, "fe80::/10");
}

function isMulticast(address: IpAddress): boolean {
  return address.version === 4
    ? (address.value >> 28n) === 0xen
    : (address.value >> 120n) === 0xffn;
}

function isLinkLocalMulticast(address: IpAddress): boolean {
  if (address.version === 4) return inCidrRange(address, "224.0.0.0/24");
  return isMulticast(address) && ((address.value >> 112n) & 0xfn) === 2n;
}

function isInterfaceLocalMulticast(address: IpAddress): boolean {
  return address.version === 6 && isMulticast(address) && ((address.value >> 112n) & 0xfn) === 1n;
}

function isUnspecified(address: IpAddress): boolean {
  return address.value === 0n;
}

function isBroadcast(address: IpAddress): boolean {
  return address.version === 4 && address.value === 0xffff_ffffn;
}

function isPrivate(address: IpAddress): boolean {
  return address.version === 4
    ? inCidrRange(address, "10.0.0.0/8")
      || inCidrRange(address, "172.16.0.0/12")
      || inCidrRange(address, "192.168.0.0/16")
    : inCidrRange(address, "fd00::/8");
}

function isUnicast(address: IpAddress): boolean {
  return !isBroadcast(address) && !isUnspecified(address) && !isLoopback(address) && !isMulticast(address) && !isLinkLocalUnicast(address);
}

function isLocalOrPrivate(address: IpAddress): boolean {
  return isPrivate(address) || isLoopback(address) || isUnspecified(address) || isLinkLocalUnicast(address)
    || isLinkLocalMulticast(address) || isInterfaceLocalMulticast(address) || isBroadcast(address);
}

function isInNetwork(address: IpAddress, network: string): boolean {
  if (network === "loopback") return isLoopback(address);
  if (network === "global_unicast" || network === "unicast") return isUnicast(address);
  if (network === "link_local_unicast") return isLinkLocalUnicast(address);
  if (network === "interface_local_multicast") return isInterfaceLocalMulticast(address);
  if (network === "link_local_multicast") return isLinkLocalMulticast(address);
  if (network === "multicast") return isMulticast(address);
  if (network === "unspecified") return isUnspecified(address);
  if (network === "private") return isPrivate(address);
  if (network === "public") return !isLocalOrPrivate(address);
  return inCidrRange(address, network);
}

function isInternal(address: string, networks: string[]): boolean {
  for (const network of networks) {
    const parsedAddress = parseIpAddress(address);
    if (!parsedAddress) throw new Error(`'${address}' is not an IP string literal.`);
    if (isInNetwork(parsedAddress, network)) return true;
  }
  return false;
}

export function networkDirection(sourceIp: string, destinationIp: string, internalNetworks: string[]): string {
  const sourceInternal = isInternal(sourceIp, internalNetworks);
  const destinationInternal = isInternal(destinationIp, internalNetworks);
  if (sourceInternal && destinationInternal) return "internal";
  if (sourceInternal) return "outbound";
  if (destinationInternal) return "inbound";
  return "external";
}
