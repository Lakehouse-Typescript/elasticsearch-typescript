import { createReadStream } from "node:fs";
import { chmod, open, truncate } from "node:fs/promises";
import { StringDecoder } from "node:string_decoder";

export class Utf8LogLineDecoder {
  readonly #decoder = new StringDecoder("utf8");
  readonly #visit: (line: string) => void;
  #parts: string[] = [];

  constructor(visit: (line: string) => void) {
    this.#visit = visit;
  }

  push(bytes: Buffer): void {
    this.#consume(this.#decoder.write(bytes));
  }

  finish(): boolean {
    this.#consume(this.#decoder.end());
    return this.#parts.length > 0;
  }

  #consume(text: string): void {
    let start = 0;
    let end = text.indexOf("\n");
    while (end >= 0) {
      const part = text.slice(start, end);
      let line = part;
      if (this.#parts.length) {
        this.#parts.push(part);
        line = this.#parts.join("");
        this.#parts = [];
      }
      this.#visit(line);
      start = end + 1;
      end = text.indexOf("\n", start);
    }
    if (start < text.length) this.#parts.push(text.slice(start));
  }
}

export async function appendDurableLine(path: string, line: string): Promise<number> {
  const [offset] = await appendDurableLines(path, [line]);
  return offset!;
}

export async function appendDurableLines(path: string, lines: string[]): Promise<number[]> {
  if (lines.length === 0) return [];
  const file = await open(path, "a", 0o600);
  try {
    const initialSize = (await file.stat()).size;
    try {
      await file.writeFile(`${lines.join("\n")}\n`, "utf8");
      await file.sync();
      let offset = initialSize;
      return lines.map((line) => {
        const lineOffset = offset;
        offset += Buffer.byteLength(line, "utf8") + 1;
        return lineOffset;
      });
    } catch (error) {
      try {
        await file.truncate(initialSize);
        await file.sync();
      } catch (rollbackError) {
        throw new AggregateError([error, rollbackError], `Could not roll back failed append [${path}]`);
      }
      throw error;
    }
  } finally {
    await file.close();
  }
}

export async function readCompleteLogLines(path: string, visit: (line: string, lineNumber: number) => void): Promise<boolean> {
  try {
    await chmod(path, 0o600);
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ENOENT") return false;
    throw error;
  }
  let completeBytes = 0;
  let lineNumber = 0;
  const decoder = new Utf8LogLineDecoder((line) => {
    completeBytes += Buffer.byteLength(line, "utf8") + 1;
    visit(line, ++lineNumber);
  });
  for await (const chunk of createReadStream(path)) {
    decoder.push(chunk);
  }
  if (decoder.finish()) await truncate(path, completeBytes);
  return true;
}
