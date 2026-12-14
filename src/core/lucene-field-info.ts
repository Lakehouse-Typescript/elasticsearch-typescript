import { LuceneFileInput, verifyLuceneFooter } from "./lucene-binary.js";
import type { LuceneFileSource } from "./lucene-segment-directory.js";
import type { LuceneSegmentInfo } from "./lucene-segment-info.js";

const MAX_FIELD_INFOS = 1_000_000;
const MAX_FIELD_DIMENSIONS = 1_000_000;

export interface LuceneFieldInfo {
  name: string;
  number: number;
  hasTermVectors: boolean;
  omitsNorms: boolean;
  hasPayloads: boolean;
  isSoftDeletesField: boolean;
  isParentField: boolean;
  indexOptions: number;
  docValuesType: number;
  docValuesSkipIndexType: number;
  docValuesGeneration: bigint;
  attributes: Record<string, string>;
  pointDataDimensionCount: number;
  pointIndexDimensionCount: number;
  pointNumBytes: number;
  vectorDimension: number;
  vectorEncoding: number;
  vectorSimilarity: number;
}

export interface LuceneSegmentFieldInfos {
  formatVersion: number;
  byName: Map<string, LuceneFieldInfo>;
  byNumber: Map<number, LuceneFieldInfo>;
}

function readEnum(input: LuceneFileInput, label: string, maximum: number): number {
  const value = input.readByte();
  if (value > maximum) throw new Error(`Lucene field metadata [${label}] has unsupported value [${value}]`);
  return value;
}

export function readLuceneFieldInfos(
  fileName: string,
  bytes: Buffer,
  segment: LuceneSegmentInfo,
): LuceneSegmentFieldInfos {
  if (!fileName.endsWith(".fnm")) throw new Error(`Lucene field infos file [${fileName}] must use the [.fnm] extension`);
  verifyLuceneFooter(fileName, bytes);
  const input = new LuceneFileInput(fileName, bytes, 0, bytes.length - 16);
  const header = input.readIndexHeader();
  if (header.codec !== "Lucene94FieldInfos" || header.version < 0 || header.version > 2
    || header.suffix !== "" || !header.id.equals(segment.id)) {
    throw new Error(`Lucene field infos file [${fileName}] has an unsupported header [${header.codec}]`);
  }

  const count = input.readVInt();
  if (count > MAX_FIELD_INFOS) throw new Error(`Lucene field infos file [${fileName}] has too many fields [${count}]`);
  const byName = new Map<string, LuceneFieldInfo>();
  const byNumber = new Map<number, LuceneFieldInfo>();

  for (let index = 0; index < count; index += 1) {
    const name = input.readString();
    const number = input.readVInt();
    if (!name || number > 0x7fff_ffff || byName.has(name) || byNumber.has(number)) {
      throw new Error(`Lucene field infos file [${fileName}] contains duplicate or invalid field [${name}]`);
    }

    const bits = input.readByte();
    if ((bits & 0xc0) !== 0
      || (header.version < 1 && (bits & 0xf0) !== 0)
      || (header.version < 2 && (bits & 0x20) !== 0)) {
      throw new Error(`Lucene field [${name}] has invalid field flags [${bits}]`);
    }
    const indexOptions = readEnum(input, `${name} index options`, 5);
    const docValuesType = readEnum(input, `${name} doc values type`, 5);
    const docValuesSkipIndexType = header.version >= 2
      ? readEnum(input, `${name} doc values skip index type`, 1)
      : 0;
    const docValuesGeneration = input.readInt64();
    if (docValuesGeneration < -1n) throw new Error(`Lucene field [${name}] has invalid doc values generation`);
    const attributes = input.readStringMap();

    const pointDataDimensionCount = input.readVInt();
    if (pointDataDimensionCount > MAX_FIELD_DIMENSIONS) {
      throw new Error(`Lucene field [${name}] has too many point dimensions [${pointDataDimensionCount}]`);
    }
    let pointIndexDimensionCount = pointDataDimensionCount;
    let pointNumBytes = 0;
    if (pointDataDimensionCount > 0) {
      pointIndexDimensionCount = input.readVInt();
      pointNumBytes = input.readVInt();
      if (pointIndexDimensionCount < 1 || pointIndexDimensionCount > pointDataDimensionCount || pointNumBytes < 1) {
        throw new Error(`Lucene field [${name}] has invalid point dimensions`);
      }
    }

    const vectorDimension = input.readVInt();
    if (vectorDimension > MAX_FIELD_DIMENSIONS) {
      throw new Error(`Lucene field [${name}] has too many vector dimensions [${vectorDimension}]`);
    }
    const vectorEncoding = readEnum(input, `${name} vector encoding`, 1);
    const vectorSimilarity = readEnum(input, `${name} vector similarity`, 3);
    const info: LuceneFieldInfo = {
      name,
      number,
      hasTermVectors: (bits & 0x01) !== 0,
      omitsNorms: (bits & 0x02) !== 0,
      hasPayloads: (bits & 0x04) !== 0,
      isSoftDeletesField: (bits & 0x08) !== 0,
      isParentField: header.version >= 1 && (bits & 0x10) !== 0,
      indexOptions,
      docValuesType,
      docValuesSkipIndexType,
      docValuesGeneration,
      attributes,
      pointDataDimensionCount,
      pointIndexDimensionCount,
      pointNumBytes,
      vectorDimension,
      vectorEncoding,
      vectorSimilarity,
    };
    byName.set(name, info);
    byNumber.set(number, info);
  }

  if (input.remaining !== 0) throw new Error(`Lucene field infos file [${fileName}] contains trailing data`);
  return { formatVersion: header.version, byName, byNumber };
}

export async function readLuceneSegmentFieldInfos(
  directory: { openFile(name: string): Promise<LuceneFileSource> },
  segment: LuceneSegmentInfo,
): Promise<LuceneSegmentFieldInfos> {
  const fileName = `${segment.name}.fnm`;
  if (!segment.files.has(fileName)) throw new Error(`Lucene segment [${segment.name}] is missing its [.fnm] field infos file`);
  const file = await directory.openFile(fileName);
  return readLuceneFieldInfos(fileName, await file.readAll(), segment);
}
