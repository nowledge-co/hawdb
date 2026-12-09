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

// Independent module Worker dedicated to clearing the playground's OPFS
// subdirectory after the main query Worker has stopped or terminated.
import { clearOpfsDirectory, OPFS_DIRECTORY } from "./opfs-storage.js";

self.onmessage = async ({ data }) => {
  if (data?.op !== "clear") {
    self.postMessage({
      ok: false,
      error: `Unsupported cleanup operation: ${String(data?.op)}`,
    });
    return;
  }
  try {
    const result = await clearOpfsDirectory({
      directoryName: data.directory ?? OPFS_DIRECTORY,
      lockWaitMs: data.lockWaitMs,
    });
    self.postMessage({ ok: true, ...result });
  } catch (error) {
    self.postMessage({
      ok: false,
      error: error instanceof Error ? `${error.name}: ${error.message}` : String(error),
    });
  }
};
