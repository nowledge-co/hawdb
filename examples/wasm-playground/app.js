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

import {
  clearPersistentStorage,
  openPlaygroundSession,
  persistentStorageAvailable,
} from "./opfs-session.js";
import { createModuleCache } from "./wasm-loader.js";

const wasmUrl = new URL("./pkg/wasm_playground_bg.wasm", import.meta.url).href;
const moduleCache = createModuleCache();

const form = document.querySelector("form");
const query = document.querySelector("textarea");
const storageSelect = document.querySelector("#storage-mode");
const button = document.querySelector("button[type=submit]");
const resetButton = document.querySelector("#reset");
const recoverOpfsButton = document.querySelector("#recover-opfs");
const clearOpfsButton = document.querySelector("#clear-opfs");
const status = document.querySelector("#status");
const result = document.querySelector("#result");

const opfsSupported = persistentStorageAvailable();
if (storageSelect && !opfsSupported) {
  const opfsOption = storageSelect.querySelector("option[value=opfs]");
  if (opfsOption) {
    opfsOption.disabled = true;
    opfsOption.textContent = "OPFS (unavailable in this browser context)";
  }
}

let session;
let openingId = 0;
let salvageableGeneration = null;

function selectedStorage() {
  return storageSelect?.value === "opfs" ? "opfs" : "memory";
}

function setBusy(busy) {
  button.disabled = busy || !session || session.failed;
  if (resetButton) resetButton.disabled = busy;
  if (recoverOpfsButton) {
    recoverOpfsButton.hidden = !salvageableGeneration;
    recoverOpfsButton.disabled = busy || !opfsSupported || !salvageableGeneration;
  }
  if (clearOpfsButton) clearOpfsButton.disabled = busy || !opfsSupported;
  if (storageSelect) storageSelect.disabled = busy;
}

async function openInstance({ isReset = false, storage = selectedStorage(), recoverOlder = false } = {}) {
  const myOpening = ++openingId;
  const previous = session;
  session = undefined;
  salvageableGeneration = null;
  setBusy(true);
  if (previous) {
    await previous.close(new Error("Replaced by a new instance."));
  }
  if (myOpening !== openingId) return;

  const cachedModule = moduleCache.get(wasmUrl);
  if (storage === "opfs") {
    if (recoverOlder) {
      status.textContent = "Opening older OPFS snapshot in explicit read-only salvage mode…";
    } else {
      status.textContent = isReset
        ? "Reopening OPFS persistent database…"
        : "Opening OPFS persistent database…";
    }
  } else {
    status.textContent = isReset
      ? (cachedModule ? "Starting new instance from cached WASM module…" : "Starting new instance…")
      : "Loading HawDB…";
  }

  let nextSession;
  try {
    nextSession = await openPlaygroundSession({
      storage,
      recoverOlder,
      compiledModule: cachedModule,
      onFailure() {
        if (session !== nextSession) return;
        setBusy(false);
        status.textContent = storage === "opfs"
          ? "Worker unavailable. Choose New instance to reopen OPFS, or Clear OPFS to reset persistent storage."
          : "Worker unavailable. Choose New instance or reload to start an empty database; previous data is lost.";
      },
    });
    if (myOpening !== openingId) {
      await nextSession.close(new Error("Superseded by a newer instance."));
      return;
    }
    session = nextSession;
    if (nextSession.compiledModule) moduleCache.set(wasmUrl, nextSession.compiledModule);

    if (storage === "opfs") {
      if (nextSession.salvaged) {
        const corruptNote = nextSession.corruptGeneration
          ? `gen ${nextSession.corruptGeneration} corrupt`
          : "manifest record corrupt";
        status.textContent =
          `Salvage (read-only) · OPFS gen ${nextSession.generation} ` +
          `(${corruptNote}; artifacts retained)`;
        result.textContent =
          `Opened older OPFS snapshot (generation ${nextSession.generation}) in read-only salvage mode. ` +
          `Damaged artifacts (${corruptNote}) and both slots were left untouched.`;
      } else {
        status.textContent = nextSession.restored
          ? `Ready · OPFS restored (gen ${nextSession.generation}, single-writer Web Lock)`
          : "Ready · empty OPFS database (single-writer Web Lock)";
        if (isReset) {
          result.textContent = nextSession.restored
            ? `Reopened persisted OPFS snapshot (generation ${nextSession.generation}).`
            : "Opened an empty OPFS database.";
        }
      }
    } else {
      status.textContent = isReset && cachedModule
        ? "Ready · new empty in-memory database (cached WASM module)"
        : "Ready · empty in-memory database";
      if (isReset) result.textContent = "Started a fresh empty in-memory database.";
    }
    setBusy(false);
  } catch (error) {
    if (myOpening !== openingId) return;
    if (
      storage === "opfs" &&
      (error?.code === "OPFS_NEWEST_SLOT_CORRUPT" ||
        error?.code === "OPFS_MANIFEST_RECORD_CORRUPT" ||
        error?.code === "OPFS_MISSING_SLOT_FILE")
    ) {
      salvageableGeneration = error.salvageableGeneration || null;
      if (recoverOpfsButton && salvageableGeneration) {
        recoverOpfsButton.textContent = `Recover snapshot (gen ${salvageableGeneration}, read-only)`;
      }
      const subject = error.code === "OPFS_MANIFEST_RECORD_CORRUPT"
        ? "OPFS manifest record corrupt"
        : error.code === "OPFS_MISSING_SLOT_FILE"
        ? "OPFS snapshot slot file missing"
        : `OPFS gen ${error.failedGeneration} corrupt`;
      status.textContent = salvageableGeneration
        ? `${subject} · artifacts retained (gen ${salvageableGeneration} available for read-only salvage)`
        : `${subject} · artifacts retained`;
    } else {
      status.textContent = storage === "opfs" ? "Could not open OPFS storage" : "Could not load HawDB";
    }
    result.textContent = String(error);
    setBusy(false);
  }
}

form.addEventListener("submit", async (event) => {
  event.preventDefault();
  if (button.disabled || !session) return;
  const activeSession = session;
  setBusy(true);
  status.textContent = activeSession.storage === "opfs"
    ? "Running locally and persisting to OPFS…"
    : "Running locally in your browser…";
  try {
    const output = await activeSession.request({ type: "execute", query: query.value });
    if (session !== activeSession) return;
    if (!activeSession.failed) {
      if (output.status === "ok") {
        const suffix = output.persisted
          ? ` · saved to OPFS (gen ${output.persisted.generation}, ${output.persisted.bytes} B)`
          : "";
        status.textContent = `Complete · ${output.rows.length} result rows${suffix}`;
      } else {
        status.textContent = "Query failed";
      }
    }
    result.textContent = JSON.stringify(output, null, 2);
  } catch (error) {
    if (session !== activeSession) return;
    result.textContent = String(error);
  } finally {
    if (session === activeSession) {
      setBusy(false);
    }
  }
});

if (resetButton) {
  resetButton.addEventListener("click", () => {
    void openInstance({ isReset: true });
  });
}

if (recoverOpfsButton) {
  recoverOpfsButton.addEventListener("click", () => {
    if (!salvageableGeneration) return;
    void openInstance({ isReset: true, storage: "opfs", recoverOlder: true });
  });
}

if (storageSelect) {
  storageSelect.addEventListener("change", () => {
    void openInstance({ isReset: true, storage: selectedStorage() });
  });
}

if (clearOpfsButton) {
  clearOpfsButton.addEventListener("click", async () => {
    if (!opfsSupported) return;
    const active = session;
    setBusy(true);
    status.textContent = "Clearing OPFS persistent directory via Cleanup Worker…";
    try {
      if (active && active.storage === "opfs") {
        session = undefined;
        const report = await active.discard(new Error("Cleared OPFS storage."));
        result.textContent = report.removed
          ? `Cleared OPFS directory (${report.probedFiles} files unlocked and removed).`
          : "OPFS directory was already empty.";
        await openInstance({ isReset: false, storage: "opfs" });
      } else {
        const report = await clearPersistentStorage();
        status.textContent = report.removed
          ? "OPFS storage cleared"
          : "OPFS storage was already empty";
        result.textContent = report.removed
          ? `Cleared OPFS directory (${report.probedFiles} files unlocked and removed).`
          : "OPFS directory was already empty.";
        setBusy(false);
      }
    } catch (error) {
      status.textContent = "Could not clear OPFS storage";
      result.textContent = String(error);
      setBusy(false);
    }
  });
}

for (const example of document.querySelectorAll("[data-query]")) {
  example.addEventListener("click", () => {
    query.value = example.dataset.query;
    query.focus();
  });
}

await openInstance();
