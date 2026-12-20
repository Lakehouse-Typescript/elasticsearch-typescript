import { createReadStream } from "node:fs";
import { chmod, open, truncate } from "node:fs/promises";
import { StringDecoder } from "node:string_decoder";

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
  const decoder = new StringDecoder("utf8");
  let pending = "";
  let completeBytes = 0;
  let lineNumber = 0;
  const consume = (): void => {
    let end = pending.indexOf("\n");
    while (end >= 0) {
      const line = pending.slice(0, end);
      pending = pending.slice(end + 1);
      completeBytes += Buffer.byteLength(`${line}\n`, "utf8");
      visit(line, ++lineNumber);
      end = pending.indexOf("\n");
    }
  };
  for await (const chunk of createReadStream(path)) {
    pending += decoder.write(chunk);
    consume();
  }
  pending += decoder.end();
  consume();
  if (pending.length > 0) await truncate(path, completeBytes);
  return true;
}
