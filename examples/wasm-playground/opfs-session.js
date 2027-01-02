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

import { createWorkerClient } from "./client.js";
import {
  DEFAULT_CLEANUP_LOCK_WAIT_MS,
  OPFS_DIRECTORY,
  OPFS_LOCK_NAME,
  validateDirectoryName,
} from "./opfs-storage.js";

const CLOSE_TIMEOUT_MS = 2000;

export function persistentStorageAvailable({ nav = globalThis.navigator } = {}) {
  return Boolean(
    nav &&
      typeof nav.storage?.getDirectory === "function" &&
      typeof nav.locks?.request === "function",
  );
}

export async function acquireExclusiveLock({
  lockName = OPFS_LOCK_NAME,
  locks = globalThis.navigator?.locks,
} = {}) {
  if (!locks || typeof locks.request !== "function") {
    throw new Error("Web Locks API (navigator.locks.request) is unavailable in this browser.");
  }
  let resolveAcquired;
  let rejectAcquired;
  const acquired = new Promise((resolve, reject) => {
    resolveAcquired = resolve;
    rejectAcquired = reject;
  });

  let releaseHold;
  let released = false;
  const hold = new Promise((resolve) => {
    releaseHold = resolve;
  });

  const lockRequest = Promise.resolve().then(() =>
    locks.request(lockName, { ifAvailable: true }, (lock) => {
      if (!lock) {
        const error = new Error(
          "Persistent OPFS storage is already open in another tab, window, or instance on this origin.",
        );
        error.code = "OPFS_LOCK_HELD";
        rejectAcquired(error);
        return undefined;
      }
      resolveAcquired({
        get released() {
          return released;
        },
        async release() {
          if (released) return;
          released = true;
          releaseHold();
          await lockRequest.catch(() => {});
        },
      });
      return hold;
    }),
  );

  lockRequest.catch((error) => {
    rejectAcquired(error);
  });

  return acquired;
}

function defaultCreateMainWorker() {
  return new Worker(new URL("./worker.js", import.meta.url), { type: "module" });
}

function defaultCreateCleanupWorker() {
  return new Worker(new URL("./storage-cleanup-worker.js", import.meta.url), { type: "module" });
}

export async function runCleanupWorker({
  directoryName = OPFS_DIRECTORY,
  lockWaitMs = DEFAULT_CLEANUP_LOCK_WAIT_MS,
  createCleanupWorker = defaultCreateCleanupWorker,
} = {}) {
  validateDirectoryName(directoryName);
  const worker = createCleanupWorker();
  let timer;
  try {
    return await new Promise((resolve, reject) => {
      const finish = (fn, value) => {
        clearTimeout(timer);
        fn(value);
      };
      timer = setTimeout(() => {
        finish(
          reject,
          new Error(`OPFS cleanup worker timed out after ${lockWaitMs + 5000} ms.`),
        );
      }, lockWaitMs + 5000);

      const handleMessage = (data) => {
        if (data?.ok) {
          finish(resolve, {
            removed: Boolean(data.removed),
            probedFiles: Number(data.probedFiles ?? 0),
          });
        } else {
          finish(reject, new Error(data?.error || "OPFS cleanup worker failed."));
        }
      };
      const handleError = (event) => {
        finish(reject, new Error(event?.message || String(event) || "OPFS cleanup worker failed."));
      };

      if (typeof worker.addEventListener === "function") {
        worker.addEventListener("message", ({ data }) => handleMessage(data), { once: true });
        worker.addEventListener("error", handleError, { once: true });
        worker.addEventListener("messageerror", handleError, { once: true });
      } else if (typeof worker.on === "function") {
        worker.on("message", handleMessage);
        worker.on("error", handleError);
        worker.on("messageerror", handleError);
      } else {
        worker.onmessage = ({ data }) => handleMessage(data);
        worker.onerror = handleError;
        worker.onmessageerror = handleError;
      }

      worker.postMessage({ op: "clear", directory: directoryName, lockWaitMs });
    });
  } finally {
    clearTimeout(timer);
    try {
      await Promise.resolve(worker.terminate?.());
    } catch {
      // Ignore cleanup worker termination errors.
    }
  }
}

export async function clearPersistentStorage({
  directoryName = OPFS_DIRECTORY,
  lockName = OPFS_LOCK_NAME,
  lockWaitMs = DEFAULT_CLEANUP_LOCK_WAIT_MS,
  locks = globalThis.navigator?.locks,
  createCleanupWorker = defaultCreateCleanupWorker,
} = {}) {
  validateDirectoryName(directoryName);
  const lease = await acquireExclusiveLock({ lockName, locks });
  try {
    return await runCleanupWorker({ directoryName, lockWaitMs, createCleanupWorker });
  } finally {
    await lease.release();
  }
}

async function requestWorkerClose(client) {
  if (client.failed) return;
  let timer;
  try {
    await Promise.race([
      client.request({ type: "close" }),
      new Promise((_, reject) => {
        timer = setTimeout(() => reject(new Error("Timed out closing Worker OPFS handles.")), CLOSE_TIMEOUT_MS);
      }),
    ]);
  } catch {
    // Proceed to terminate the Worker even if graceful close timed out or failed.
  } finally {
    clearTimeout(timer);
  }
}

export async function openPlaygroundSession({
  storage = "memory",
  compiledModule,
  directoryName = OPFS_DIRECTORY,
  lockName = OPFS_LOCK_NAME,
  lockWaitMs = DEFAULT_CLEANUP_LOCK_WAIT_MS,
  recoverOlder = false,
  locks = globalThis.navigator?.locks,
  createWorker = defaultCreateMainWorker,
  createCleanupWorker = defaultCreateCleanupWorker,
  onFailure = () => {},
  onResponse = () => {},
} = {}) {
  if (storage !== "memory" && storage !== "opfs") {
    throw new Error(`Unsupported storage mode: ${String(storage)}`);
  }
  if (storage === "opfs") {
    validateDirectoryName(directoryName);
  }

  const lease = storage === "opfs" ? await acquireExclusiveLock({ lockName, locks }) : null;
  let worker;
  let client;
  let closed = false;

  try {
    worker = createWorker();
    client = createWorkerClient(worker, {
      onResponse,
      onFailure(error) {
        if (!closed) onFailure(error);
      },
    });
    const ready = await client.request({
      type: "initialize",
      storage,
      directory: storage === "opfs" ? directoryName : undefined,
      recoverOlder: storage === "opfs" ? Boolean(recoverOlder) : undefined,
      compiledModule,
    });
    if (ready.status !== "ready") {
      const error = new Error(ready.error?.message || "Initialization failed.");
      if (ready.error?.code) error.code = ready.error.code;
      if (ready.error?.failed_generation !== undefined) {
        error.failedGeneration = ready.error.failed_generation;
      }
      if (ready.error?.failed_slot !== undefined) {
        error.failedSlot = ready.error.failed_slot;
      }
      if (ready.error?.salvageable_generation !== undefined) {
        error.salvageableGeneration = ready.error.salvageable_generation;
      }
      throw error;
    }

    return {
      storage,
      directoryName: storage === "opfs" ? directoryName : null,
      compiledModule: ready.compiledModule,
      restored: Boolean(ready.restored),
      salvaged: Boolean(ready.salvaged),
      readOnly: Boolean(ready.read_only),
      corruptGeneration: ready.corrupt_generation ?? null,
      generation: ready.generation ?? null,
      get failed() {
        return client.failed;
      },
      get closed() {
        return closed;
      },
      request(message) {
        if (closed) return Promise.reject(new Error("Playground session is closed."));
        return client.request(message);
      },
      async close(reason = new Error("Playground session closed.")) {
        if (closed) return;
        closed = true;
        try {
          if (storage === "opfs") {
            await requestWorkerClose(client);
          }
          client.close(reason);
        } finally {
          await lease?.release();
        }
      },
      async discard(reason = new Error("Playground session discarded.")) {
        if (closed) return { removed: false, probedFiles: 0 };
        closed = true;
        try {
          // Terminate the main Worker while holding the Web Lock so no other
          // tab can open OPFS before the Cleanup Worker finishes deleting it.
          client.close(reason);
          if (storage === "opfs") {
            return await runCleanupWorker({ directoryName, lockWaitMs, createCleanupWorker });
          }
          return { removed: false, probedFiles: 0 };
        } finally {
          await lease?.release();
        }
      },
    };
  } catch (error) {
    closed = true;
    try {
      if (client) {
        if (storage === "opfs") await requestWorkerClose(client);
        client.close(error);
      } else {
        await Promise.resolve(worker?.terminate?.());
      }
    } finally {
      await lease?.release();
    }
    throw error;
  }
}
