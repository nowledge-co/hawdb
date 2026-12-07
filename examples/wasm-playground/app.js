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
import { createModuleCache } from "./wasm-loader.js";

const workerUrl = new URL("./worker.js", import.meta.url);
const wasmUrl = new URL("./pkg/wasm_playground_bg.wasm", import.meta.url).href;
const moduleCache = createModuleCache();

const form = document.querySelector("form");
const query = document.querySelector("textarea");
const button = document.querySelector("button[type=submit]");
const resetButton = document.querySelector("#reset");
const status = document.querySelector("#status");
const result = document.querySelector("#result");

let client;
let openingId = 0;

async function openInstance({ isReset = false } = {}) {
  const myOpening = ++openingId;
  const previous = client;
  client = undefined;
  if (previous) previous.close(new Error("Replaced by a new instance."));

  button.disabled = true;
  if (resetButton) resetButton.disabled = true;
  const cachedModule = moduleCache.get(wasmUrl);
  status.textContent = isReset
    ? (cachedModule ? "Starting new instance from cached WASM module…" : "Starting new instance…")
    : "Loading HawDB…";

  const worker = new Worker(workerUrl, { type: "module" });
  const nextClient = createWorkerClient(worker, {
    onFailure() {
      if (client !== nextClient) return;
      button.disabled = true;
      if (resetButton) resetButton.disabled = false;
      status.textContent = "Worker unavailable. Choose New instance or reload to start an empty database; previous data is lost.";
    },
  });
  client = nextClient;

  try {
    const output = await nextClient.request({
      type: "initialize",
      compiledModule: cachedModule,
    });
    if (myOpening !== openingId || client !== nextClient) {
      nextClient.close(new Error("Superseded by a newer instance."));
      return;
    }
    if (output.status !== "ready") throw new Error(output.error?.message || "Initialization failed.");
    if (output.compiledModule) moduleCache.set(wasmUrl, output.compiledModule);
    status.textContent = isReset && cachedModule
      ? "Ready · new empty in-memory database (cached WASM module)"
      : "Ready · empty in-memory database";
    if (isReset) result.textContent = "Started a fresh empty in-memory database.";
    button.disabled = false;
    if (resetButton) resetButton.disabled = false;
  } catch (error) {
    if (myOpening !== openingId || client !== nextClient) return;
    nextClient.close(error);
    status.textContent = "Could not load HawDB";
    result.textContent = String(error);
    if (resetButton) resetButton.disabled = false;
  }
}

form.addEventListener("submit", async (event) => {
  event.preventDefault();
  if (button.disabled || !client) return;
  const activeClient = client;
  button.disabled = true;
  if (resetButton) resetButton.disabled = true;
  status.textContent = "Running locally in your browser…";
  try {
    const output = await activeClient.request({ type: "execute", query: query.value });
    if (client !== activeClient) return;
    if (!activeClient.failed) {
      status.textContent = output.status === "ok"
        ? `Complete · ${output.rows.length} result rows`
        : "Query failed";
    }
    result.textContent = JSON.stringify(output, null, 2);
  } catch (error) {
    if (client !== activeClient) return;
    result.textContent = String(error);
  } finally {
    if (client === activeClient) {
      button.disabled = activeClient.failed;
      if (resetButton) resetButton.disabled = false;
    }
  }
});

if (resetButton) {
  resetButton.addEventListener("click", () => {
    void openInstance({ isReset: true });
  });
}

for (const example of document.querySelectorAll("[data-query]")) {
  example.addEventListener("click", () => {
    query.value = example.dataset.query;
    query.focus();
  });
}

await openInstance();
