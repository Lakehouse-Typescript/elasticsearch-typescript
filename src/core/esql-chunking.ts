import { badRequest } from "./errors.js";

type ChunkStrategy = "sentence" | "word" | "recursive" | "none";

interface ChunkingSettings {
  strategy: ChunkStrategy;
  maxChunkSize?: number;
  overlap?: number;
  sentenceOverlap?: number;
  separators?: string[];
}

interface TextOffset {
  start: number;
  end: number;
}

interface WordChunk extends TextOffset {
  wordCount: number;
}

const WORD_SEGMENTER = new Intl.Segmenter("und", { granularity: "word" });
const SENTENCE_SEGMENTER = new Intl.Segmenter("und", { granularity: "sentence" });
const MAX_INT = 2_147_483_647;
const MAX_SEPARATOR_COUNT = 50;
const PLAINTEXT_SEPARATORS = ["(?<!\\n)\\n\\n(?!\\n)", "(?<!\\n)\\n(?!\\n)"];
const MARKDOWN_SEPARATORS = [
  "\\n# ",
  "\\n## ",
  "\\n### ",
  "\\n#### ",
  "\\n##### ",
  "\\n###### ",
  "\\n^(?!\\s*$).*\\n-{1,}\\n",
  "\\n^(?!\\s*$).*\\n={1,}\\n",
];

function invalidSettings(message: string): never {
  throw badRequest(`ES|QL CHUNK ${message}`);
}

function rejectUnknownSettings(settings: Record<string, unknown>, allowed: readonly string[]): void {
  const unknown = Object.keys(settings).filter((key) => !allowed.includes(key));
  if (unknown.length > 0) invalidSettings(`does not support setting${unknown.length === 1 ? "" : "s"} [${unknown.join(", ")}]`);
}

function requiredInteger(settings: Record<string, unknown>, name: string, minimum: number): number {
  const value = settings[name];
  if (!Number.isSafeInteger(value) || (value as number) < minimum || (value as number) > MAX_INT) {
    invalidSettings(`[${name}] must be an integer between [${minimum}] and [${MAX_INT}]`);
  }
  return value as number;
}

function optionalInteger(settings: Record<string, unknown>, name: string, fallback: number): number {
  const value = settings[name];
  if (value === undefined) return fallback;
  if (!Number.isSafeInteger(value) || (value as number) < 0 || (value as number) > MAX_INT) {
    invalidSettings(`[${name}] must be a non-negative integer`);
  }
  return value as number;
}

export function validateEsqlChunkingSettings(provided: boolean, value: unknown): ChunkingSettings {
  if (!provided) return { strategy: "sentence", maxChunkSize: 300, sentenceOverlap: 0 };
  if (value === null || typeof value !== "object" || Array.isArray(value)) {
    invalidSettings("settings must be a constant map");
  }

  const settings = value as Record<string, unknown>;
  if (Object.keys(settings).length === 0) return { strategy: "sentence", maxChunkSize: 250, sentenceOverlap: 1 };
  if (typeof settings.strategy !== "string") invalidSettings("settings require a [strategy]");

  const strategy = settings.strategy.toLowerCase();
  if (!(strategy === "sentence" || strategy === "word" || strategy === "recursive" || strategy === "none")) {
    invalidSettings("[strategy] must be [sentence], [word], [recursive], or [none]");
  }

  if (strategy === "none") {
    rejectUnknownSettings(settings, ["strategy"]);
    return { strategy };
  }

  if (strategy === "sentence") {
    rejectUnknownSettings(settings, ["strategy", "max_chunk_size", "sentence_overlap"]);
    const maxChunkSize = requiredInteger(settings, "max_chunk_size", 20);
    const sentenceOverlap = optionalInteger(settings, "sentence_overlap", 1);
    if (sentenceOverlap > 1) invalidSettings("[sentence_overlap] must be either [0] or [1]");
    return { strategy, maxChunkSize, sentenceOverlap };
  }

  if (strategy === "word") {
    rejectUnknownSettings(settings, ["strategy", "max_chunk_size", "overlap"]);
    const maxChunkSize = requiredInteger(settings, "max_chunk_size", 10);
    const overlap = requiredInteger(settings, "overlap", 1);
    if (overlap > Math.floor(maxChunkSize / 2)) {
      invalidSettings(`[overlap] must not exceed half of [max_chunk_size] [${maxChunkSize}]`);
    }
    return { strategy, maxChunkSize, overlap };
  }

  rejectUnknownSettings(settings, ["strategy", "max_chunk_size", "separator_group", "separators"]);
  const maxChunkSize = requiredInteger(settings, "max_chunk_size", 10);
  if (settings.separator_group !== undefined && settings.separators !== undefined) {
    invalidSettings("recursive settings cannot include both [separators] and [separator_group]");
  }

  let separators: string[];
  if (settings.separators !== undefined) {
    if (!Array.isArray(settings.separators) || settings.separators.length === 0
      || settings.separators.some((separator) => typeof separator !== "string")) {
      invalidSettings("[separators] must be a non-empty array of strings");
    }
    separators = [...settings.separators] as string[];
  } else if (settings.separator_group !== undefined) {
    if (typeof settings.separator_group !== "string") invalidSettings("[separator_group] must be [plaintext] or [markdown]");
    const group = settings.separator_group.toLowerCase();
    if (group === "plaintext") separators = PLAINTEXT_SEPARATORS;
    else if (group === "markdown") separators = MARKDOWN_SEPARATORS;
    else invalidSettings("[separator_group] must be [plaintext] or [markdown]");
  } else {
    separators = PLAINTEXT_SEPARATORS;
  }

  if (separators.length > MAX_SEPARATOR_COUNT) {
    invalidSettings(`[separators] list size must not exceed [${MAX_SEPARATOR_COUNT}]`);
  }
  return { strategy, maxChunkSize, separators };
}

function wordSegments(text: string): TextOffset[] {
  const words: TextOffset[] = [];
  for (const segment of WORD_SEGMENTER.segment(text)) {
    if (segment.isWordLike) words.push({ start: segment.index, end: segment.index + segment.segment.length });
  }
  return words;
}

function countWords(text: string, start = 0, end = text.length): number {
  return wordSegments(text).filter((word) => word.end > start && word.end <= end).length;
}

function wordChunkPositions(text: string, chunkSize: number, overlap: number): WordChunk[] {
  const chunks: WordChunk[] = [];
  const chunkSizeLessOverlap = chunkSize - overlap;
  let wordsInChunkIncludingOverlap = 0;
  let nextWindowStart = 0;
  let windowStart = 0;
  let wordsSinceWindowStart = 0;

  for (const word of wordSegments(text)) {
    wordsInChunkIncludingOverlap += 1;
    wordsSinceWindowStart += 1;

    if (wordsInChunkIncludingOverlap >= chunkSize) {
      chunks.push({ start: windowStart, end: word.end, wordCount: wordsInChunkIncludingOverlap });
      wordsInChunkIncludingOverlap = overlap;
      if (overlap === 0) nextWindowStart = word.end;
      windowStart = nextWindowStart;
    }

    if (wordsSinceWindowStart === chunkSizeLessOverlap) {
      nextWindowStart = word.end;
      wordsSinceWindowStart = 0;
    }
  }

  if (wordsInChunkIncludingOverlap > overlap || chunks.length === 0) {
    chunks.push({ start: windowStart, end: text.length, wordCount: wordsInChunkIncludingOverlap });
  }
  return chunks;
}

function sentenceChunkPositions(text: string, maxWords: number, includePreviousSentence: boolean): TextOffset[] {
  const sentences = [...SENTENCE_SEGMENTER.segment(text)].map((sentence) => ({
    start: sentence.index,
    end: sentence.index + sentence.segment.length,
  }));
  const chunks: TextOffset[] = [];
  let chunkStart = 0;
  let chunkEnd = 0;
  let sentenceStart = 0;
  let chunkWordCount = 0;
  let wordsInPreviousSentence = 0;
  let previousSentenceStart = 0;

  for (const sentence of sentences) {
    const sentenceEnd = sentence.end;
    const wordsInSentence = countWords(text, sentenceStart, sentenceEnd);

    if (chunkWordCount + wordsInSentence > maxWords) {
      let nextChunkWordCount = wordsInSentence;
      if (chunkWordCount > 0) {
        chunks.push({ start: chunkStart, end: chunkEnd });
        if (includePreviousSentence) {
          if (wordsInPreviousSentence + wordsInSentence > maxWords) {
            const maxOverlap = Math.min(Math.floor(maxWords / 2), 20);
            const wordsToSkip = Math.max(wordsInPreviousSentence - maxOverlap, 0);
            const previousWords = wordSegments(text).filter((word) => word.start >= previousSentenceStart);
            chunkStart = wordsToSkip === 0 ? previousSentenceStart : previousWords[wordsToSkip - 1]?.end ?? previousSentenceStart;
            chunkWordCount = wordsInPreviousSentence - wordsToSkip + wordsInSentence;
          } else {
            chunkWordCount = wordsInPreviousSentence + wordsInSentence;
            chunkStart = previousSentenceStart;
          }
          nextChunkWordCount = chunkWordCount;
        } else {
          chunkStart = chunkEnd;
          chunkWordCount = wordsInSentence;
        }
      }

      if (nextChunkWordCount > maxWords) {
        const sentenceText = text.slice(chunkStart, sentenceEnd);
        const overlap = Math.min(20, Math.floor((maxWords - 1) / 2));
        const splits = wordChunkPositions(sentenceText, maxWords, overlap);
        for (const split of splits.slice(0, -1)) {
          chunks.push({ start: chunkStart + split.start, end: chunkStart + split.end });
        }
        const lastSplit = splits.at(-1);
        if (lastSplit) {
          chunkStart += lastSplit.start;
          chunkWordCount = lastSplit.wordCount;
        }
      }
    } else {
      chunkWordCount += wordsInSentence;
    }

    if (includePreviousSentence) {
      previousSentenceStart = sentenceStart;
      wordsInPreviousSentence = wordsInSentence;
    }
    sentenceStart = sentenceEnd;
    chunkEnd = sentenceEnd;
  }

  if (chunkWordCount > 0) chunks.push({ start: chunkStart, end: text.length });
  if (chunks.length === 0) return [{ start: 0, end: text.length }];
  return chunks;
}

function splitOnRegex(text: string, offset: TextOffset, separator: string): WordChunk[] {
  let pattern: RegExp;
  try {
    pattern = new RegExp(separator, "gm");
  } catch {
    invalidSettings(`[separators] contains an invalid regular expression [${separator}]`);
  }

  const region = text.slice(offset.start, offset.end);
  const chunks: WordChunk[] = [];
  let chunkStart = 0;
  for (let match = pattern.exec(region); match !== null; match = pattern.exec(region)) {
    const chunkEnd = match.index;
    if (chunkStart < chunkEnd) {
      const start = offset.start + chunkStart;
      const end = offset.start + chunkEnd;
      chunks.push({ start, end, wordCount: countWords(text, start, end) });
    }
    chunkStart = chunkEnd;
    if (match[0].length === 0) pattern.lastIndex += 1;
  }

  if (chunkStart < region.length) {
    const start = offset.start + chunkStart;
    chunks.push({ start, end: offset.end, wordCount: countWords(text, start, offset.end) });
  }
  return chunks;
}

function mergeChunks(chunks: WordChunk[], maxWords: number): WordChunk[] {
  if (chunks.length < 2) return chunks;
  const merged: WordChunk[] = [];
  let current = chunks[0]!;
  for (let index = 1; index < chunks.length; index += 1) {
    const next = chunks[index]!;
    const candidate = { start: current.start, end: next.end, wordCount: current.wordCount + next.wordCount };
    if (candidate.wordCount <= maxWords) current = candidate;
    else {
      merged.push(current);
      current = next;
    }
    if (index === chunks.length - 1) merged.push(current);
  }
  return merged;
}

function recursiveChunkPositions(text: string, maxWords: number, separators: string[]): TextOffset[] {
  const initial = { start: 0, end: text.length };
  if (initial.start === initial.end || countWords(text) <= maxWords) return [initial];

  const chunks: TextOffset[] = [];
  const worklist: Array<{ offset: TextOffset; separatorIndex: number }> = [{ offset: initial, separatorIndex: 0 }];
  while (worklist.length > 0) {
    const pending = worklist.pop()!;
    const { offset, separatorIndex } = pending;
    const wordCount = countWords(text, offset.start, offset.end);
    if (offset.start === offset.end || wordCount <= maxWords) {
      chunks.push(offset);
      continue;
    }

    if (separatorIndex >= separators.length) {
      const fallback = sentenceChunkPositions(text.slice(offset.start, offset.end), maxWords, false);
      chunks.push(...fallback.map((chunk) => ({ start: chunk.start + offset.start, end: chunk.end + offset.start })));
      continue;
    }

    const potentialChunks = mergeChunks(splitOnRegex(text, offset, separators[separatorIndex]!), maxWords);
    for (let index = 0; index < potentialChunks.length; index += 1) {
      const potential = potentialChunks[index]!;
      if (potential.wordCount <= maxWords) chunks.push({ start: potential.start, end: potential.end });
      else {
        for (let remaining = potentialChunks.length - 1; remaining >= index; remaining -= 1) {
          const item = potentialChunks[remaining]!;
          worklist.push({ offset: item, separatorIndex: separatorIndex + 1 });
        }
        break;
      }
    }
  }
  return chunks;
}

function trimLikeJava(value: string): string {
  return value.replace(/^[\u0000-\u0020]+|[\u0000-\u0020]+$/g, "");
}

function chunkText(text: string, settings: ChunkingSettings): string[] {
  let offsets: TextOffset[];
  if (settings.strategy === "none") offsets = [{ start: 0, end: text.length }];
  else if (settings.strategy === "word") offsets = wordChunkPositions(text, settings.maxChunkSize!, settings.overlap!);
  else if (settings.strategy === "recursive") offsets = recursiveChunkPositions(text, settings.maxChunkSize!, settings.separators!);
  else offsets = sentenceChunkPositions(text, settings.maxChunkSize!, settings.sentenceOverlap! > 0);
  return offsets.map((offset) => trimLikeJava(text.slice(offset.start, offset.end)));
}

export function chunkEsqlSentenceText(text: string, maxWords: number): string[] {
  return sentenceChunkPositions(text, maxWords, false)
    .map((offset) => trimLikeJava(text.slice(offset.start, offset.end)));
}

function textValues(value: unknown): unknown[] {
  if (Array.isArray(value)) return value.flatMap(textValues);
  return [value];
}

export function chunkEsqlValue(value: unknown, settingsProvided: boolean, rawSettings?: unknown): unknown {
  if (value === null || value === undefined) return null;
  const settings = validateEsqlChunkingSettings(settingsProvided, rawSettings);
  const chunks = textValues(value).flatMap((item) => {
    if (item === null || item === undefined) return [];
    if (typeof item !== "string") invalidSettings("input must contain string values");
    return chunkText(item, settings);
  });
  return chunks.length === 0 ? null : chunks.length === 1 ? chunks[0] : chunks;
}
