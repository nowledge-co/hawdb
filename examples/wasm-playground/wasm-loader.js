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

// Compiles a WASM binary with MIME-checked streaming fallback and returns the
// reusable WebAssembly.Module so fresh Workers can skip redownloading/recompiling.

export function hasWasmContentType(response) {
  const header = response?.headers?.get?.("content-type");
  if (typeof header !== "string") return false;
  return header.split(";", 1)[0].trim().toLowerCase() === "application/wasm";
}

export async function compileWasmModule(
  wasmUrl,
  { fetchImpl = globalThis.fetch, webAssembly = WebAssembly } = {},
) {
  if (typeof wasmUrl !== "string" || wasmUrl.length === 0) {
    throw new TypeError("wasmUrl must be a non-empty string.");
  }
  if (typeof fetchImpl !== "function") {
    throw new Error("fetch is unavailable for loading WebAssembly.");
  }
  const response = await fetchImpl(wasmUrl);
  if (!response?.ok) {
    throw new Error(`Could not load WebAssembly: HTTP ${response?.status ?? "unknown"}.`);
  }
  if (typeof webAssembly.compileStreaming === "function" && hasWasmContentType(response)) {
    return webAssembly.compileStreaming(response);
  }
  return webAssembly.compile(await response.arrayBuffer());
}

export async function loadWasmModule({
  wasmUrl,
  compiledModule,
  initialize,
  fetchImpl = globalThis.fetch,
  webAssembly = WebAssembly,
} = {}) {
  if (typeof initialize !== "function") {
    throw new TypeError("initialize must be a function.");
  }
  const reused = compiledModule !== undefined && compiledModule !== null;
  const module = reused
    ? compiledModule
    : await compileWasmModule(wasmUrl, { fetchImpl, webAssembly });
  await initialize({ module_or_path: module });
  return { compiledModule: module, reused };
}

// Page-local cache of one compiled WebAssembly.Module per resolved URL.
export function createModuleCache() {
  let cached;
  return {
    get(key) {
      return cached && cached.key === key ? cached.module : undefined;
    },
    set(key, module) {
      if (typeof key === "string" && key.length > 0 && module !== undefined && module !== null) {
        cached = { key, module };
      }
    },
    clear() {
      cached = undefined;
    },
  };
}
