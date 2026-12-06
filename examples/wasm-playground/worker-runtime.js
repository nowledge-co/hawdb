/*
 * Copyright 2026 Nowledge
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

export function createQueryHandler({
  initialize,
  createBridge,
  createBridgeFromSnapshot,
  openStore,
  postMessage,
}) {
  let failure;
  let ready;
  let cachedModule;
  let storageMode = "memory";
  let store;
  let restoredFromStore = false;
  let storeGeneration = 0n;
  let queue = Promise.resolve();

  function closeStoreQuietly() {
    if (!store) return;
    const current = store;
    store = undefined;
    try {
      current.close();
    } catch {
      // Ignore close errors while unwinding a failure.
    }
  }

  function ensureReady({ compiledModule, storage, directory } = {}) {
    if (!ready) {
      const requestedStorage = storage ?? "memory";
      ready = Promise.resolve()
        .then(async () => {
          if (requestedStorage !== "memory" && requestedStorage !== "opfs") {
            throw new Error(`Unsupported storage mode: ${String(requestedStorage)}`);
          }
          storageMode = requestedStorage;
          const initResult = await initialize(compiledModule);
          if (initResult && typeof initResult === "object" && "compiledModule" in initResult) {
            cachedModule = initResult.compiledModule;
          } else if (typeof WebAssembly !== "undefined" && initResult instanceof WebAssembly.Module) {
            cachedModule = initResult;
          }
          if (storageMode === "opfs") {
            if (typeof openStore !== "function") {
              throw new Error("OPFS storage backend is not configured in this Worker.");
            }
            store = await openStore({ directory });
            const loaded = await store.load();
            storeGeneration = loaded.generation ?? 0n;
            if (loaded.snapshot) {
              if (typeof createBridgeFromSnapshot !== "function") {
                throw new Error("Snapshot restore is not configured in this Worker.");
              }
              restoredFromStore = true;
              return createBridgeFromSnapshot(loaded.snapshot);
            }
          }
          restoredFromStore = false;
          return createBridge();
        })
        .catch((error) => {
          closeStoreQuietly();
          failure = new Error(String(error));
          return null;
        });
    }
    return ready;
  }

  function stopped(id, kind) {
    const lossNote = storageMode === "opfs"
      ? "Unpersisted changes may be lost; prior committed OPFS snapshots remain intact."
      : "Start a new instance or reload to restart; in-memory data will be lost.";
    postMessage({
      id,
      status: "error",
      restart_required: true,
      error: {
        kind,
        message: `Worker stopped: ${String(failure)}. Query outcome may be unknown. ${lossNote}`,
      },
    });
  }

  return ({ data }) => {
    queue = queue.then(async () => {
      if (data?.type === "close") {
        let closeError;
        try {
          if (store) {
            const current = store;
            store = undefined;
            current.close();
          }
        } catch (error) {
          closeError = error;
        }
        failure ??= new Error("Worker closed.");
        if (closeError) {
          postMessage({
            id: data.id,
            status: "error",
            restart_required: true,
            error: { kind: "storage", message: String(closeError) },
          });
        } else {
          postMessage({ id: data.id, status: "closed" });
        }
        return;
      }

      if (failure) return stopped(data?.id, "worker_unavailable");
      try {
        const bridge = await ensureReady({
          compiledModule: data?.compiledModule,
          storage: data?.storage,
          directory: data?.directory,
        });
        if (failure) return stopped(data?.id, "worker_unavailable");
        if (data?.type === "initialize") {
          const response = {
            id: data.id,
            status: "ready",
            storage: storageMode,
            restored: restoredFromStore,
          };
          if (storageMode === "opfs") {
            response.generation = storeGeneration.toString();
          }
          if (cachedModule !== undefined) response.compiledModule = cachedModule;
          postMessage(response);
        } else if (data?.type === "execute" && typeof data.query === "string") {
          const beforeEpoch = typeof bridge.commitEpoch === "function" ? bridge.commitEpoch() : null;
          const result = JSON.parse(bridge.execute(data.query));
          const afterEpoch = typeof bridge.commitEpoch === "function" ? bridge.commitEpoch() : null;
          if (store && beforeEpoch !== null && afterEpoch !== beforeEpoch) {
            const snapshot = bridge.exportSnapshot();
            const committed = await store.commit(snapshot);
            storeGeneration = committed.generation;
            result.persisted = {
              generation: committed.generation.toString(),
              bytes: committed.bytes,
            };
          }
          postMessage({ id: data.id, ...result });
        } else {
          postMessage({
            id: data?.id,
            status: "error",
            error: { kind: "protocol", message: "Expected an execute request with query text." },
          });
        }
      } catch (error) {
        // A WASM trap, OPFS commit error, or unexpected bridge exception leaves
        // database invariants uncertain. Close handles and refuse further queries.
        closeStoreQuietly();
        failure = new Error(String(error));
        stopped(data?.id, "worker");
      }
    });
    return queue;
  };
}
