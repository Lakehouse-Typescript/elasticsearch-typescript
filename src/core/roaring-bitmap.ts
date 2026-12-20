export type RoaringBitmapWidth = "integer" | "long";

type ContainerValues =
  | { kind: "array"; values: number[] }
  | { kind: "bitmap"; bits: Uint8Array }
  | { kind: "run"; runs: Array<[number, number]> };

interface RoaringContainer {
  key: number;
  cardinality: number;
  values: ContainerValues;
}

interface Roaring32 {
  containers: RoaringContainer[];
  nextOffset: number;
}

interface Roaring64Bucket {
  key: number;
  bitmap: Roaring32;
}

export interface DecodedPortableRoaringBitmap {
  has(value: bigint): boolean;
  hasNegativeValues: boolean;
}

const noRunCookie = 12_346;
const runCookie = 12_347;
const arrayContainerLimit = 4_096;
const bitsetBytes = 8_192;
const signedIntegerMaximum = 2_147_483_647n;
const signedLongMaximum = 9_223_372_036_854_775_807n;

function malformed(message: string): never {
  throw new Error(message);
}

function checkedEnd(bytes: Uint8Array, offset: number, length: number): number {
  const end = offset + length;
  if (!Number.isSafeInteger(offset) || !Number.isSafeInteger(length) || offset < 0 || length < 0 || end > bytes.length) {
    return malformed("truncated Roaring bitmap");
  }
  return end;
}

function dataView(bytes: Uint8Array): DataView {
  return new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
}

function readRoaring32(bytes: Uint8Array, start: number): Roaring32 {
  const view = dataView(bytes);
  checkedEnd(bytes, start, 4);
  const cookie = view.getUint32(start, true);
  const lowCookie = cookie & 0xffff;
  const hasRunCookie = lowCookie === runCookie;
  if (!hasRunCookie && lowCookie !== noRunCookie) return malformed("invalid Roaring bitmap cookie");

  let count: number;
  let runFlags: Uint8Array | undefined;
  let offset = start + 4;
  if (hasRunCookie) {
    count = (cookie >>> 16) + 1;
    const flagsLength = Math.ceil(count / 8);
    checkedEnd(bytes, offset, flagsLength);
    runFlags = bytes.subarray(offset, offset + flagsLength);
    offset += flagsLength;
  } else {
    checkedEnd(bytes, offset, 4);
    count = view.getUint32(offset, true);
    offset += 4;
    if (count > 65_536) return malformed("Roaring bitmap has too many containers");
  }

  checkedEnd(bytes, offset, count * 4);
  const descriptors: Array<{ key: number; cardinality: number; isRun: boolean }> = [];
  let previousKey = -1;
  for (let index = 0; index < count; index += 1) {
    const key = view.getUint16(offset, true);
    const cardinality = view.getUint16(offset + 2, true) + 1;
    const isRun = runFlags !== undefined && (runFlags[index >>> 3]! & (1 << (index & 7))) !== 0;
    if (key <= previousKey) return malformed("Roaring bitmap container keys are not strictly increasing");
    previousKey = key;
    descriptors.push({ key, cardinality, isRun });
    offset += 4;
  }

  const hasOffsets = !hasRunCookie || count >= 4;
  const offsets: number[] = [];
  if (hasOffsets) {
    checkedEnd(bytes, offset, count * 4);
    for (let index = 0; index < count; index += 1) {
      offsets.push(view.getUint32(offset, true));
      offset += 4;
    }
  }

  const dataStart = offset;
  const containers: RoaringContainer[] = [];
  for (let index = 0; index < descriptors.length; index += 1) {
    const descriptor = descriptors[index]!;
    if (hasOffsets && offsets[index] !== offset - start) {
      return malformed("Roaring bitmap container offset is invalid");
    }
    let values: ContainerValues;
    let cardinality = 0;
    if (descriptor.isRun) {
      checkedEnd(bytes, offset, 2);
      const runsCount = view.getUint16(offset, true);
      offset += 2;
      checkedEnd(bytes, offset, runsCount * 4);
      const runs: Array<[number, number]> = [];
      let previousEnd = -2;
      for (let runIndex = 0; runIndex < runsCount; runIndex += 1) {
        const low = view.getUint16(offset, true);
        const length = view.getUint16(offset + 2, true);
        const end = low + length;
        if (end > 65_535 || low <= previousEnd) return malformed("Roaring bitmap run container is invalid");
        runs.push([low, end]);
        cardinality += length + 1;
        previousEnd = end;
        offset += 4;
      }
      if (cardinality !== descriptor.cardinality) return malformed("Roaring bitmap run cardinality is invalid");
      values = { kind: "run", runs };
    } else if (descriptor.cardinality <= arrayContainerLimit) {
      checkedEnd(bytes, offset, descriptor.cardinality * 2);
      const entries: number[] = [];
      let previous = -1;
      for (let entry = 0; entry < descriptor.cardinality; entry += 1) {
        const value = view.getUint16(offset, true);
        if (value <= previous) return malformed("Roaring bitmap array container is not strictly increasing");
        entries.push(value);
        previous = value;
        offset += 2;
      }
      cardinality = entries.length;
      values = { kind: "array", values: entries };
    } else {
      checkedEnd(bytes, offset, bitsetBytes);
      const bits = bytes.slice(offset, offset + bitsetBytes);
      offset += bitsetBytes;
      for (const byte of bits) cardinality += popcount(byte);
      if (cardinality !== descriptor.cardinality) return malformed("Roaring bitmap bitset cardinality is invalid");
      values = { kind: "bitmap", bits };
    }
    containers.push({ key: descriptor.key, cardinality, values });
  }
  if (offset < dataStart) return malformed("Roaring bitmap storage is invalid");
  return { containers, nextOffset: offset };
}

function popcount(value: number): number {
  let bits = value;
  bits -= (bits >>> 1) & 0x55;
  bits = (bits & 0x33) + ((bits >>> 2) & 0x33);
  return (bits + (bits >>> 4)) & 0x0f;
}

function containerHas(container: RoaringContainer, low: number): boolean {
  const values = container.values;
  if (values.kind === "array") {
    let start = 0;
    let end = values.values.length;
    while (start < end) {
      const middle = (start + end) >>> 1;
      if (values.values[middle]! < low) start = middle + 1;
      else end = middle;
    }
    return values.values[start] === low;
  }
  if (values.kind === "bitmap") {
    return (values.bits[low >>> 3]! & (1 << (low & 7))) !== 0;
  }
  let start = 0;
  let end = values.runs.length;
  while (start < end) {
    const middle = (start + end) >>> 1;
    if (values.runs[middle]![1] < low) start = middle + 1;
    else end = middle;
  }
  const run = values.runs[start];
  return run !== undefined && run[0] <= low;
}

function roaring32Has(bitmap: Roaring32, value: number): boolean {
  const key = Math.floor(value / 65_536);
  const low = value & 0xffff;
  let start = 0;
  let end = bitmap.containers.length;
  while (start < end) {
    const middle = (start + end) >>> 1;
    if (bitmap.containers[middle]!.key < key) start = middle + 1;
    else end = middle;
  }
  const container = bitmap.containers[start];
  return container !== undefined && container.key === key && containerHas(container, low);
}

function roaring32Maximum(bitmap: Roaring32): bigint | undefined {
  const container = bitmap.containers.at(-1);
  if (!container) return undefined;
  const values = container.values;
  let low: number;
  if (values.kind === "array") low = values.values.at(-1)!;
  else if (values.kind === "run") low = values.runs.at(-1)![1];
  else {
    for (let index = values.bits.length - 1; index >= 0; index -= 1) {
      const byte = values.bits[index]!;
      if (byte === 0) continue;
      low = index * 8 + (31 - Math.clz32(byte));
      return BigInt(container.key) * 65_536n + BigInt(low);
    }
    return undefined;
  }
  return BigInt(container.key) * 65_536n + BigInt(low);
}

function decodeBase64(value: string): Uint8Array {
  const unpadded = value.replace(/=+$/u, "");
  const padding = value.length - unpadded.length;
  if (!/^[A-Za-z0-9+/]*$/u.test(unpadded)
    || unpadded.length % 4 === 1
    || padding > 2
    || padding > 0 && value.length % 4 !== 0
    || padding > 0 && value !== unpadded.padEnd(Math.ceil(unpadded.length / 4) * 4, "=")) {
    return malformed("value is not valid base64");
  }
  return Buffer.from(value, "base64");
}

function decodeRoaring32(bytes: Uint8Array): Roaring32 {
  const bitmap = readRoaring32(bytes, 0);
  if (bitmap.nextOffset !== bytes.length) return malformed("trailing bytes after Roaring bitmap");
  return bitmap;
}

function decodeRoaring64(bytes: Uint8Array): Roaring64Bucket[] {
  checkedEnd(bytes, 0, 8);
  const view = dataView(bytes);
  const countBigInt = view.getBigUint64(0, true);
  if (countBigInt > 0xffff_ffffn) return malformed("Roaring bitmap has too many 64-bit buckets");
  const count = Number(countBigInt);
  let offset = 8;
  const buckets: Roaring64Bucket[] = [];
  let previousKey = -1;
  for (let index = 0; index < count; index += 1) {
    checkedEnd(bytes, offset, 4);
    const key = view.getUint32(offset, true);
    offset += 4;
    if (key <= previousKey) return malformed("Roaring bitmap 64-bit bucket keys are not strictly increasing");
    previousKey = key;
    const bitmap = readRoaring32(bytes, offset);
    offset = bitmap.nextOffset;
    buckets.push({ key, bitmap });
  }
  if (offset !== bytes.length) return malformed("trailing bytes after 64-bit Roaring bitmap");
  return buckets;
}

function parsePortableRoaringBitmap(value: string, width: RoaringBitmapWidth): {
  has(value: bigint): boolean;
  maximum?: bigint;
} {
  const bytes = decodeBase64(value);
  if (width === "integer") {
    const bitmap = decodeRoaring32(bytes);
    const maximum = roaring32Maximum(bitmap);
    return {
      has: (candidate) => candidate >= 0n && candidate <= 0xffff_ffffn && roaring32Has(bitmap, Number(candidate)),
      ...(maximum === undefined ? {} : { maximum }),
    };
  }
  const buckets = decodeRoaring64(bytes);
  let maximum: bigint | undefined;
  for (let index = buckets.length - 1; index >= 0; index -= 1) {
    const bucket = buckets[index]!;
    const low = roaring32Maximum(bucket.bitmap);
    if (low === undefined) continue;
    maximum = BigInt(bucket.key) * 4_294_967_296n + low;
    break;
  }
  return {
    has: (candidate) => {
      if (candidate < 0n || candidate > 0xffff_ffff_ffff_ffffn) return false;
      const key = Number(candidate >> 32n);
      const low = Number(candidate & 0xffff_ffffn);
      let start = 0;
      let end = buckets.length;
      while (start < end) {
        const middle = (start + end) >>> 1;
        if (buckets[middle]!.key < key) start = middle + 1;
        else end = middle;
      }
      const bucket = buckets[start];
      return bucket !== undefined && bucket.key === key && roaring32Has(bucket.bitmap, low);
    },
    ...(maximum === undefined ? {} : { maximum }),
  };
}

export function decodePortableRoaringBitmap(value: string, width: RoaringBitmapWidth): DecodedPortableRoaringBitmap {
  const bitmap = parsePortableRoaringBitmap(value, width);
  const maximumAllowed = width === "integer" ? signedIntegerMaximum : signedLongMaximum;
  return {
    has: bitmap.has,
    hasNegativeValues: bitmap.maximum !== undefined && bitmap.maximum > maximumAllowed,
  };
}

function runsForValues(values: number[]): Array<[number, number]> {
  const runs: Array<[number, number]> = [];
  for (const value of values) {
    const previous = runs.at(-1);
    if (previous && previous[1] + 1 === value) previous[1] = value;
    else runs.push([value, value]);
  }
  return runs;
}

function containerForValues(key: number, values: number[]): RoaringContainer {
  const runs = runsForValues(values);
  const runBytes = 2 + runs.length * 4;
  const arrayBytes = values.length * 2;
  if (runs.length <= 2_047 && runBytes < Math.min(arrayBytes, bitsetBytes)) {
    return { key, cardinality: values.length, values: { kind: "run", runs } };
  }
  if (arrayBytes <= bitsetBytes) return { key, cardinality: values.length, values: { kind: "array", values } };
  const bits = new Uint8Array(bitsetBytes);
  for (const value of values) bits[value >>> 3] = bits[value >>> 3]! | (1 << (value & 7));
  return { key, cardinality: values.length, values: { kind: "bitmap", bits } };
}

function roaring32FromValues(values: Iterable<number>): Roaring32 {
  const grouped = new Map<number, Set<number>>();
  for (const value of values) {
    if (!Number.isInteger(value) || value < 0 || value > 0xffff_ffff) {
      return malformed("Roaring bitmap value is outside the unsigned 32-bit range");
    }
    const key = Math.floor(value / 65_536);
    const lows = grouped.get(key) ?? new Set<number>();
    lows.add(value & 0xffff);
    grouped.set(key, lows);
  }
  return {
    containers: [...grouped.entries()].sort(([left], [right]) => left - right)
      .map(([key, lows]) => containerForValues(key, [...lows].sort((left, right) => left - right))),
    nextOffset: 0,
  };
}

function containerBytes(container: RoaringContainer): Uint8Array {
  const length = container.values.kind === "array" ? container.cardinality * 2
    : container.values.kind === "bitmap" ? bitsetBytes
      : 2 + container.values.runs.length * 4;
  const bytes = Buffer.alloc(length);
  const view = dataView(bytes);
  if (container.values.kind === "array") {
    container.values.values.forEach((value, index) => view.setUint16(index * 2, value, true));
  } else if (container.values.kind === "bitmap") {
    bytes.set(container.values.bits);
  } else {
    view.setUint16(0, container.values.runs.length, true);
    container.values.runs.forEach(([start, end], index) => {
      view.setUint16(2 + index * 4, start, true);
      view.setUint16(4 + index * 4, end - start, true);
    });
  }
  return bytes;
}

function serializeRoaring32(bitmap: Roaring32): Uint8Array {
  const hasRun = bitmap.containers.some((container) => container.values.kind === "run");
  const count = bitmap.containers.length;
  const flagsLength = hasRun ? Math.ceil(count / 8) : 0;
  const hasOffsets = !hasRun || count >= 4;
  const encodedContainers = bitmap.containers.map(containerBytes);
  const headerLength = hasRun
    ? 4 + flagsLength + count * 4 + (hasOffsets ? count * 4 : 0)
    : 8 + count * 8;
  const totalLength = headerLength + encodedContainers.reduce((sum, bytes) => sum + bytes.length, 0);
  if (totalLength > 0xffff_ffff) return malformed("serialized Roaring bitmap is too large");
  const bytes = Buffer.alloc(totalLength);
  const view = dataView(bytes);
  if (hasRun) {
    view.setUint32(0, (count - 1) * 65_536 + runCookie, true);
    for (let index = 0; index < count; index += 1) {
      if (bitmap.containers[index]!.values.kind === "run") bytes[4 + (index >>> 3)]! |= 1 << (index & 7);
    }
  } else {
    view.setUint32(0, noRunCookie, true);
    view.setUint32(4, count, true);
  }
  let offset = hasRun ? 4 + flagsLength : 8;
  for (const container of bitmap.containers) {
    view.setUint16(offset, container.key, true);
    view.setUint16(offset + 2, container.cardinality - 1, true);
    offset += 4;
  }
  const offsetsStart = offset;
  if (hasOffsets) {
    let storageOffset = headerLength;
    for (const container of encodedContainers) {
      view.setUint32(offset, storageOffset, true);
      storageOffset += container.length;
      offset += 4;
    }
  }
  if (hasOffsets && offset !== offsetsStart + count * 4) return malformed("serialized Roaring bitmap header is invalid");
  for (const container of encodedContainers) {
    bytes.set(container, offset);
    offset += container.length;
  }
  return bytes;
}

function forEachContainerValue(container: RoaringContainer, callback: (value: number) => void): void {
  const prefix = container.key * 65_536;
  if (container.values.kind === "array") {
    for (const value of container.values.values) callback(prefix + value);
    return;
  }
  if (container.values.kind === "run") {
    for (const [start, end] of container.values.runs) {
      for (let value = start; value <= end; value += 1) callback(prefix + value);
    }
    return;
  }
  for (let low = 0; low < 65_536; low += 1) {
    if ((container.values.bits[low >>> 3]! & (1 << (low & 7))) !== 0) callback(prefix + low);
  }
}

function rangesForContainer(container: RoaringContainer): Array<[number, number]> {
  if (container.values.kind === "run") return container.values.runs.map(([start, end]) => [start, end]);
  const runs: Array<[number, number]> = [];
  let previous = -2;
  forEachContainerValue(container, (fullValue) => {
    const low = fullValue - container.key * 65_536;
    if (low === previous + 1) runs.at(-1)![1] = low;
    else runs.push([low, low]);
    previous = low;
  });
  return runs;
}

function containerFromRanges(key: number, ranges: Array<[number, number]>): RoaringContainer {
  const merged: Array<[number, number]> = [];
  let cardinality = 0;
  for (const [start, end] of ranges.sort(([left], [right]) => left - right)) {
    const previous = merged.at(-1);
    if (previous && start <= previous[1] + 1) previous[1] = Math.max(previous[1], end);
    else merged.push([start, end]);
  }
  for (const [start, end] of merged) cardinality += end - start + 1;
  const runBytes = 2 + merged.length * 4;
  const arrayBytes = cardinality * 2;
  if (merged.length <= 2_047 && runBytes < Math.min(arrayBytes, bitsetBytes)) {
    return { key, cardinality, values: { kind: "run", runs: merged } };
  }
  if (arrayBytes <= bitsetBytes) {
    const values: number[] = [];
    for (const [start, end] of merged) for (let value = start; value <= end; value += 1) values.push(value);
    return { key, cardinality, values: { kind: "array", values } };
  }
  const bits = new Uint8Array(bitsetBytes);
  for (const [start, end] of merged) {
    for (let value = start; value <= end; value += 1) bits[value >>> 3] = bits[value >>> 3]! | (1 << (value & 7));
  }
  return { key, cardinality, values: { kind: "bitmap", bits } };
}

function unionRoaring32(left: Roaring32, right: Roaring32): Roaring32 {
  const byKey = new Map<number, RoaringContainer>();
  for (const container of left.containers) byKey.set(container.key, container);
  for (const container of right.containers) {
    const current = byKey.get(container.key);
    if (!current) {
      byKey.set(container.key, container);
      continue;
    }
    byKey.set(container.key, containerFromRanges(container.key, [...rangesForContainer(current), ...rangesForContainer(container)]));
  }
  return { containers: [...byKey.values()].sort((a, b) => a.key - b.key), nextOffset: 0 };
}

function unionRoaring64(left: Roaring64Bucket[], right: Roaring64Bucket[]): Roaring64Bucket[] {
  const byKey = new Map<number, Roaring32>();
  for (const bucket of left) byKey.set(bucket.key, bucket.bitmap);
  for (const bucket of right) {
    const current = byKey.get(bucket.key);
    byKey.set(bucket.key, current ? unionRoaring32(current, bucket.bitmap) : bucket.bitmap);
  }
  return [...byKey.entries()].sort(([leftKey], [rightKey]) => leftKey - rightKey)
    .filter(([, bitmap]) => bitmap.containers.some((container) => container.cardinality > 0))
    .map(([key, bitmap]) => ({ key, bitmap }));
}

function serializeRoaring64(buckets: Roaring64Bucket[]): Uint8Array {
  const serialized = buckets.map(({ bitmap }) => serializeRoaring32(bitmap));
  const length = 8 + buckets.length * 4 + serialized.reduce((sum, bytes) => sum + bytes.length, 0);
  const bytes = Buffer.alloc(length);
  const view = dataView(bytes);
  view.setBigUint64(0, BigInt(buckets.length), true);
  let offset = 8;
  for (let index = 0; index < buckets.length; index += 1) {
    view.setUint32(offset, buckets[index]!.key, true);
    offset += 4;
    bytes.set(serialized[index]!, offset);
    offset += serialized[index]!.length;
  }
  return bytes;
}

function encodeValues(values: Iterable<bigint>, width: RoaringBitmapWidth): Uint8Array {
  const integerValues: number[] = [];
  const longValues = new Map<number, number[]>();
  for (const value of values) {
    const maximum = width === "integer" ? signedIntegerMaximum : signedLongMaximum;
    if (value < 0n || value > maximum) return malformed(`Roaring bitmap value is outside the ${width} field range`);
    if (width === "integer") integerValues.push(Number(value));
    else {
      const key = Number(value >> 32n);
      const lows = longValues.get(key) ?? [];
      lows.push(Number(value & 0xffff_ffffn));
      longValues.set(key, lows);
    }
  }
  if (width === "integer") return serializeRoaring32(roaring32FromValues(integerValues));
  const buckets = [...longValues.entries()].sort(([left], [right]) => left - right).map(([key, values]) => ({
    key,
    bitmap: roaring32FromValues(values),
  }));
  return serializeRoaring64(buckets);
}

export function encodePortableRoaringBitmap(values: Iterable<bigint>, width: RoaringBitmapWidth): string {
  return Buffer.from(encodeValues(values, width)).toString("base64");
}

export function emptyPortableRoaringBitmap(width: RoaringBitmapWidth): string {
  return encodePortableRoaringBitmap([], width);
}

export function unionPortableRoaringBitmaps(values: string[], width: RoaringBitmapWidth): string {
  if (values.length === 0) return emptyPortableRoaringBitmap(width);
  if (width === "integer") {
    let result = decodeRoaring32(decodeBase64(values[0]!));
    for (const value of values.slice(1)) result = unionRoaring32(result, decodeRoaring32(decodeBase64(value)));
    return Buffer.from(serializeRoaring32(result)).toString("base64");
  }
  let result = decodeRoaring64(decodeBase64(values[0]!));
  for (const value of values.slice(1)) result = unionRoaring64(result, decodeRoaring64(decodeBase64(value)));
  return Buffer.from(serializeRoaring64(result)).toString("base64");
}

export function integerForRoaringBitmap(value: unknown): bigint | undefined {
  if (typeof value === "bigint") return value;
  if (typeof value === "number") {
    return Number.isInteger(value) && Number.isFinite(value) ? BigInt(value) : undefined;
  }
  if (typeof value === "string" && /^-?\d+$/u.test(value)) {
    try {
      return BigInt(value);
    } catch {
      return undefined;
    }
  }
  return undefined;
}
