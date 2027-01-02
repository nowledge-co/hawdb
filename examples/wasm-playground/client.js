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

// Shared by the page, browser smoke, and Node worker_threads tests so they
// exercise the same wire protocol.
export function createWorkerClient(worker, { onResponse = () => {}, onFailure = () => {} } = {}) {
  const pending = new Map();
  let nextId = 0;
  let failure;

  function fail(error) {
    if (failure) return;
    failure = error instanceof Error ? error : new Error(String(error));
    try {
      Promise.resolve(worker.terminate?.()).catch(() => {});
    } catch {
      // Ignore synchronous terminate errors while failing the client closed.
    }
    for (const entry of pending.values()) entry.reject(failure);
    pending.clear();
    onFailure(failure);
  }

  function handleMessage(data) {
    const entry = pending.get(data?.id);
    if (!entry) return;
    pending.delete(data.id);
    onResponse(data);
    entry.resolve(data);
    if (data.restart_required) fail(new Error(data.error?.message || "Worker restart required."));
  }

  const workerFailure = (event) => {
    const message = event instanceof Error
      ? event.message
      : event?.message || "Worker failed. Start a new instance or reload to restart.";
    fail(new Error(message));
  };

  if (typeof worker.addEventListener === "function") {
    worker.addEventListener("message", ({ data }) => handleMessage(data));
    worker.addEventListener("error", workerFailure);
    worker.addEventListener("messageerror", workerFailure);
  } else if (typeof worker.on === "function") {
    worker.on("message", handleMessage);
    worker.on("error", workerFailure);
    worker.on("messageerror", workerFailure);
    worker.on("exit", (code) => {
      fail(new Error(`Worker exited (${code}).`));
    });
  } else {
    worker.onmessage = ({ data }) => handleMessage(data);
    worker.onerror = workerFailure;
    worker.onmessageerror = workerFailure;
  }

  return {
    get failed() { return Boolean(failure); },
    request(message) {
      if (failure) return Promise.reject(failure);
      return new Promise((resolve, reject) => {
        const id = ++nextId;
        pending.set(id, { resolve, reject });
        try {
          worker.postMessage({ ...message, id });
        } catch (error) {
          fail(error);
        }
      });
    },
    close(error = new Error("Worker closed.")) { fail(error); },
  };
}
