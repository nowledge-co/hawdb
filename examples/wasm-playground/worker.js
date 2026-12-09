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

import initialize, { QueryBridge } from "./pkg/wasm_playground.js";
import { openOpfsStore } from "./opfs-storage.js";
import { loadWasmModule } from "./wasm-loader.js";
import { createQueryHandler } from "./worker-runtime.js";

const wasmUrl = new URL("./pkg/wasm_playground_bg.wasm", import.meta.url).href;

// One instance and one queue preserve write/read order, including during init.
self.onmessage = createQueryHandler({
  initialize: (compiledModule) => loadWasmModule({ wasmUrl, compiledModule, initialize }),
  createBridge: () => new QueryBridge(),
  createBridgeFromSnapshot: (bytes) => QueryBridge.fromSnapshot(bytes),
  openStore: ({ directory }) => openOpfsStore({ directoryName: directory }),
  postMessage: (message) => self.postMessage(message),
});
