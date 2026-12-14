import { badRequest } from "./errors.js";

export interface SolrSynonymMapping {
  input: string;
  output: string;
}

function splitSolrRule(value: string, separator: string): string[] {
  const parts: string[] = [];
  let current = "";
  for (let position = 0; position < value.length;) {
    if (value.startsWith(separator, position)) {
      parts.push(current);
      current = "";
      position += separator.length;
      continue;
    }
    let character = value[position]!;
    position += 1;
    if (character === "\\" && position < value.length) {
      character += value[position]!;
      position += 1;
    }
    current += character;
  }
  if (current.length > 0) parts.push(current);
  while (parts.at(-1) === "") parts.pop();
  return parts;
}

function unescapedSeparatorCount(value: string, separator: string): number {
  let count = 0;
  for (let position = 0; position < value.length;) {
    if (value[position] === "\\") {
      position += Math.min(2, value.length - position);
      continue;
    }
    if (value.startsWith(separator, position)) {
      count += 1;
      position += separator.length;
      continue;
    }
    position += 1;
  }
  return count;
}

export function validateSolrSynonymRule(value: string): void {
  if (value.length === 0) throw badRequest("[synonyms] field can't be empty");
  const explicitMappings = unescapedSeparatorCount(value, "=>");
  if (explicitMappings > 1) throw badRequest("More than one explicit mapping specified in the same synonyms rule: [" + value + "]");
  const sides = splitSolrRule(value, "=>");
  if (explicitMappings === 1 && sides.length !== 2) throw badRequest("Incorrect syntax for [synonyms]: [" + value + "]");
  const mappings = explicitMappings === 1 ? sides : [value];
  for (const side of mappings) {
    const terms = splitSolrRule(side, ",");
    if (terms.length === 0 || terms.some((term) => term.trim().length === 0)) {
      throw badRequest("Incorrect syntax for [synonyms]: [" + value + "]");
    }
  }
}

export function solrSynonymMappings(value: string, expand = true): SolrSynonymMapping[] {
  validateSolrSynonymRule(value);
  const sides = splitSolrRule(value, "=>");
  if (unescapedSeparatorCount(value, "=>") === 1) {
    const inputs = splitSolrRule(sides[0]!, ",");
    const outputs = splitSolrRule(sides[1]!, ",");
    return inputs.flatMap((input) => outputs.map((output) => ({ input, output })));
  }

  const terms = splitSolrRule(value, ",");
  if (terms.length < 2) return [];
  if (!expand) {
    return terms.slice(1).map((input) => ({ input, output: terms[0]! }));
  }
  return terms.flatMap((input) => terms.map((output) => ({ input, output })));
}
