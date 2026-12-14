import { readFile } from "node:fs/promises";
import type { CcrRestoredShardCommit } from "./ccr-restore-store.js";
import { LuceneFileInput, verifyLuceneFooter } from "./lucene-binary.js";

export interface LuceneVersion {
  major: number;
  minor: number;
  bugfix: number;
}

export interface LuceneSegmentInfo {
  name: string;
  id: Buffer;
  version: LuceneVersion;
  minVersion?: LuceneVersion;
  maxDoc: number;
  compound: boolean;
  hasBlocks: boolean;
  diagnostics: Record<string, string>;
  files: Set<string>;
  attributes: Record<string, string>;
}

function readLuceneVersion(input: LuceneFileInput): LuceneVersion {
  const version = { major: input.readInt32(), minor: input.readInt32(), bugfix: input.readInt32() };
  if (version.major < 7 || version.minor < 0 || version.bugfix < 0) {
    throw new Error(`Invalid Lucene segment version [${version.major}.${version.minor}.${version.bugfix}]`);
  }
  return version;
}

function readSegmentFlag(input: LuceneFileInput, label: string): boolean {
  const value = input.readSignedByte();
  if (value === 1) return true;
  if (value === -1) return false;
  throw new Error(`Invalid Lucene segment [${label}] flag [${value}]`);
}

export function readLuceneSegmentInfo(fileName: string, bytes: Buffer): LuceneSegmentInfo {
  if (!fileName.endsWith(".si")) throw new Error(`Lucene segment info file [${fileName}] must use the [.si] extension`);
  verifyLuceneFooter(fileName, bytes);
  const input = new LuceneFileInput(fileName, bytes, 0, bytes.length - 16);
  const header = input.readIndexHeader();
  if (header.codec !== "Lucene90SegmentInfo" || header.version !== 0 || header.suffix !== "") {
    throw new Error(`Lucene segment info file [${fileName}] has an unsupported header [${header.codec}]`);
  }

  const version = readLuceneVersion(input);
  const hasMinVersion = input.readByte();
  let minVersion: LuceneVersion | undefined;
  if (hasMinVersion === 1) minVersion = readLuceneVersion(input);
  else if (hasMinVersion !== 0) throw new Error(`Lucene segment info file [${fileName}] has invalid min-version flag [${hasMinVersion}]`);

  const maxDoc = input.readInt32();
  if (maxDoc < 0) throw new Error(`Lucene segment info file [${fileName}] has invalid document count [${maxDoc}]`);
  const compound = readSegmentFlag(input, "compound-file");
  const hasBlocks = readSegmentFlag(input, "blocks");
  const diagnostics = input.readStringMap();
  const files = input.readStringSet();
  const attributes = input.readStringMap();
  const name = fileName.slice(0, -".si".length);

  for (const referencedFile of files) {
    if (!referencedFile.startsWith(`${name}.`) && !referencedFile.startsWith(`${name}_`)) {
      throw new Error(`Lucene segment [${name}] references file [${referencedFile}] outside its segment name`);
    }
  }
  if (!files.has(fileName)) throw new Error(`Lucene segment info [${fileName}] does not list itself in its file set`);

  return {
    name,
    id: header.id,
    version,
    ...(minVersion ? { minVersion } : {}),
    maxDoc,
    compound,
    hasBlocks,
    diagnostics,
    files,
    attributes,
  };
}

export async function readLuceneRestoredSegmentInfos(commit: CcrRestoredShardCommit): Promise<LuceneSegmentInfo[]> {
  const infoFiles = commit.files.filter((file) => file.name.endsWith(".si"));
  if (infoFiles.length === 0) {
    if (commit.numDocs === 0) return [];
    throw new Error(`CCR restore commit [${commit.sessionUuid}] does not contain Lucene segment info files`);
  }
  const segments = await Promise.all(infoFiles.map(async (file) => readLuceneSegmentInfo(file.name, await readFile(file.path))));
  const names = new Set<string>();
  for (const segment of segments) {
    if (names.has(segment.name)) throw new Error(`CCR restore commit contains duplicate Lucene segment [${segment.name}]`);
    names.add(segment.name);
  }
  const totalMaxDoc = segments.reduce((total, segment) => total + segment.maxDoc, 0);
  if (!Number.isSafeInteger(totalMaxDoc) || totalMaxDoc < commit.numDocs) {
    throw new Error(`CCR restore commit has [${commit.numDocs}] live documents but only [${totalMaxDoc}] Lucene documents`);
  }
  return segments.sort((left, right) => left.name.localeCompare(right.name));
}
