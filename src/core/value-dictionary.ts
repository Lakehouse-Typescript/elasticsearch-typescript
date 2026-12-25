import { dateMillis } from "./date-query.js";
import type { InvertedField } from "./types.js";

/** Numbers between two limits. Dates are epoch milliseconds. */
export interface NumericRange {
  from: number;
  to: number;
  fromInclusive: boolean;
  toInclusive: boolean;
}

type Postings = ReadonlySet<string>;

interface ValueDictionary {
  revision: number;
  format: unknown;
  /**
   * Built when the same values are searched a second time, so that a search after every write only pays for one scan.
   * `positions` holds the place of each value's posting list in `postings`, which keeps the order of the scan.
   */
  sorted?: { values: Float64Array; positions: Int32Array; postings: Postings[] };
}

const dictionaries = new WeakMap<InvertedField, ValueDictionary>();

function decodedNumber(encoded: string, date: { format: unknown } | undefined): number {
  if (!date) return Number(encoded.charCodeAt(0) === 34 ? JSON.parse(encoded) : encoded);
  const value = JSON.parse(encoded) as unknown;
  const timestamp = dateMillis(value, date.format);
  return Number.isNaN(timestamp) ? dateMillis(value) : timestamp;
}

/** The first position whose value is not below `value`, or not at or below it when `after` is set. */
function position(values: Float64Array, value: number, after: boolean): number {
  let low = 0;
  let high = values.length;
  while (low < high) {
    const middle = (low + high) >>> 1;
    if (after ? values[middle]! <= value : values[middle]! < value) low = middle + 1;
    else high = middle;
  }
  return low;
}

/** The posting lists of the values within a range, always in the order of the index. Set `date` for a field that holds dates. */
export function numericValueRange(field: InvertedField, range: NumericRange, date?: { format: unknown }): Postings[] {
  let dictionary = dictionaries.get(field);
  const known = dictionary !== undefined && dictionary.revision === field.revision && dictionary.format === date?.format;
  if (!known) dictionaries.set(field, dictionary = { revision: field.revision, format: date?.format });
  if (known && !dictionary!.sorted) {
    const unsorted: number[] = [];
    const postings: Postings[] = [];
    for (const [encoded, ids] of field.exactPostings) {
      const value = decodedNumber(encoded, date);
      if (Number.isNaN(value)) continue;
      unsorted.push(value);
      postings.push(ids);
    }
    const positions = Int32Array.from(unsorted, (_, index) => index).sort((left, right) => unsorted[left]! - unsorted[right]!);
    dictionary!.sorted = { values: Float64Array.from(positions, (index) => unsorted[index]!), positions, postings };
  }
  const sorted = dictionary!.sorted;
  if (sorted) {
    const start = position(sorted.values, range.from, !range.fromInclusive);
    const found = sorted.positions.slice(start, Math.max(start, position(sorted.values, range.to, range.toInclusive))).sort();
    return Array.from(found, (index) => sorted.postings[index]!);
  }
  const result: Postings[] = [];
  for (const [encoded, postings] of field.exactPostings) {
    const value = decodedNumber(encoded, date);
    if ((range.fromInclusive ? value >= range.from : value > range.from)
      && (range.toInclusive ? value <= range.to : value < range.to)) result.push(postings);
  }
  return result;
}

/** The posting lists of all values that `String` turns into `text`: the string itself, and a number or boolean written that way. */
export function valuePostings(field: InvertedField, text: string): Postings[] {
  const keys = new Set([JSON.stringify(text)]);
  if (text === "true" || text === "false" || text === "null") keys.add(text);
  else if (String(Number(text)) === text) keys.add(JSON.stringify(Number(text)));
  return [...keys].flatMap((key) => field.exactPostings.get(key) ?? []);
}

/** The posting lists of all values whose text passes a test. */
export function valuePostingsWhere(field: InvertedField, matches: (text: string) => boolean): Postings[] {
  const result: Postings[] = [];
  for (const [encoded, postings] of field.exactPostings) if (matches(String(JSON.parse(encoded)))) result.push(postings);
  return result;
}
