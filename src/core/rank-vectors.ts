import { storedDenseVector } from "./vector-index.js";

export type RankVectorElementType = "float" | "bfloat16" | "byte" | "bit";

export interface RankVectorFieldValues {
  elementType: RankVectorElementType;
  dimensions: number;
  vectors: number[][];
}

const elementTypes = new Set<RankVectorElementType>(["float", "bfloat16", "byte", "bit"]);

function packedBytes(value: string): number[] | undefined {
  const hexadecimal = value.startsWith("0x") ? value.slice(2) : value;
  if (/^(?:[\da-f]{2})+$/iu.test(hexadecimal)) {
    return [...Buffer.from(hexadecimal, "hex")].map((entry) => entry > 127 ? entry - 256 : entry);
  }
  if (!/^[a-z\d+/]+={0,2}$/iu.test(value)) return undefined;
  const bytes = Buffer.from(value, "base64");
  if (bytes.length === 0) return undefined;
  return [...bytes].map((entry) => entry > 127 ? entry - 256 : entry);
}

function vectorValues(value: unknown, elementType: RankVectorElementType, dimensions?: number): number[] | undefined {
  const expectedLength = dimensions === undefined ? undefined : elementType === "bit" ? dimensions / 8 : dimensions;
  let vector: number[] | undefined;
  if (typeof value === "string" && (elementType === "byte" || elementType === "bit")) {
    vector = packedBytes(value);
  } else {
    vector = storedDenseVector(value, elementType, expectedLength);
  }
  if (!vector || vector.length === 0 || expectedLength !== undefined && vector.length !== expectedLength) return undefined;
  if ((elementType === "byte" || elementType === "bit")
    && !vector.every((entry) => Number.isInteger(entry) && entry >= -128 && entry <= 127)) return undefined;
  return vector;
}

export function parseRankVectorField(
  value: unknown,
  elementTypeValue: unknown = "float",
  dimensions?: number,
): RankVectorFieldValues | undefined {
  const elementType = String(elementTypeValue ?? "float") as RankVectorElementType;
  if (!elementTypes.has(elementType)) return undefined;
  let rawVectors: unknown[];
  if (typeof value === "string") {
    rawVectors = [value];
  } else if (Array.isArray(value) && value.length > 0) {
    rawVectors = Array.isArray(value[0]) || typeof value[0] === "string" ? value : [value];
  } else {
    return undefined;
  }
  if (rawVectors.length === 0 || rawVectors.length > 8192) return undefined;

  const vectors: number[][] = [];
  let inferredDimensions = dimensions;
  for (const rawVector of rawVectors) {
    const vector = vectorValues(rawVector, elementType, inferredDimensions);
    if (!vector) return undefined;
    const vectorDimensions = elementType === "bit" ? vector.length * 8 : vector.length;
    if (inferredDimensions !== undefined && vectorDimensions !== inferredDimensions) return undefined;
    inferredDimensions ??= vectorDimensions;
    vectors.push(vector);
  }
  if (inferredDimensions === undefined || inferredDimensions < 1 || inferredDimensions > 4096
    || elementType === "bit" && inferredDimensions % 8 !== 0) return undefined;
  return { elementType, dimensions: inferredDimensions, vectors };
}
