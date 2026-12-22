import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { listenElasticsearchServer } from "../http/server.js";
import type { ElasticsearchHttpServer } from "../http/server.js";

export interface ElasticsearchTestServerAddress {
  readonly host: string;
  readonly port: number;
}

export interface ElasticsearchTestServer {
  readonly address: ElasticsearchTestServerAddress;
  readonly dataPath: string;
  readonly url: string;
  close(): Promise<void>;
  [Symbol.asyncDispose](): Promise<void>;
}

function closeServer(server: ElasticsearchHttpServer): Promise<void> {
  return new Promise((resolve, reject) => {
    server.close((error) => error ? reject(error) : resolve());
  });
}

/** Starts a local HTTP server with temporary storage for integration tests. */
export async function createElasticsearchTestServer(): Promise<ElasticsearchTestServer> {
  const dataPath = await mkdtemp(join(tmpdir(), "elasticsearch-typescript-test-"));
  let server: ElasticsearchHttpServer | undefined;
  try {
    const activeServer = await listenElasticsearchServer({
      dataPath,
      host: "127.0.0.1",
      port: 0,
      transportHost: "127.0.0.1",
      transportPort: 0,
      securityEnabled: false,
      httpTls: false,
      transportTls: false,
    });
    server = activeServer;
    const address = activeServer.address();
    if (!address || typeof address === "string") {
      throw new Error("Elasticsearch test server did not expose its bound address");
    }
    const boundAddress = { host: address.address, port: address.port };
    let closeTask: Promise<void> | undefined;
    const result: ElasticsearchTestServer = {
      address: boundAddress,
      dataPath,
      url: `http://${boundAddress.host}:${boundAddress.port}`,
      close() {
        if (!closeTask) {
          closeTask = closeServer(activeServer).finally(() =>
            rm(dataPath, { recursive: true, force: true }),
          );
        }
        return closeTask;
      },
      async [Symbol.asyncDispose]() {
        await result.close();
      },
    };
    return result;
  } catch (error) {
    if (server?.listening) {
      await closeServer(server).catch(() => undefined);
    }
    await rm(dataPath, { recursive: true, force: true });
    throw error;
  }
}
