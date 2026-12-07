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

export const OPFS_DIRECTORY = "hawdb-playground";
export const OPFS_LOCK_NAME = "hawdb-wasm-opfs-playground";
export const MANIFEST_FILENAME = "manifest.hawdb";
export const SLOT_FILENAMES = Object.freeze(["slot-a.hawdb", "slot-b.hawdb"]);
export const MANIFEST_MAGIC = "HWOPFS01";
export const MANIFEST_RECORD_BYTES = 32;
export const MANIFEST_TOTAL_BYTES = MANIFEST_RECORD_BYTES * 2;
export const DEFAULT_OPEN_LOCK_WAIT_MS = 3000;
export const DEFAULT_CLEANUP_LOCK_WAIT_MS = 15000;
export const LOCK_RETRY_INTERVAL_MS = 100;

// Chrome throws NoModificationAllowedError while a closing Worker still holds a
// FileSystemSyncAccessHandle; Safari throws InvalidStateError.
export const ACCESS_HANDLE_LOCK_ERRORS = new Set([
  "NoModificationAllowedError",
  "InvalidStateError",
]);

const DIRECTORY_NAME_PATTERN = /^[\w.-]+$/;
const MAGIC_BYTES = new TextEncoder().encode(MANIFEST_MAGIC);

const CRC32_TABLE = (() => {
  const table = new Uint32Array(256);
  for (let i = 0; i < 256; i += 1) {
    let c = i;
    for (let bit = 0; bit < 8; bit += 1) {
      c = (c & 1) ? (0xedb88320 ^ (c >>> 1)) : (c >>> 1);
    }
    table[i] = c >>> 0;
  }
  return table;
})();

export function crc32(bytes) {
  let crc = 0xffffffff;
  for (let i = 0; i < bytes.length; i += 1) {
    crc = CRC32_TABLE[(crc ^ bytes[i]) & 0xff] ^ (crc >>> 8);
  }
  return (crc ^ 0xffffffff) >>> 0;
}

export function validateDirectoryName(directoryName) {
  if (
    typeof directoryName !== "string" ||
    directoryName === "." ||
    directoryName === ".." ||
    !DIRECTORY_NAME_PATTERN.test(directoryName)
  ) {
    throw new Error(`Invalid OPFS directory name: ${String(directoryName)}`);
  }
}

export function isAccessHandleLockError(error) {
  return Boolean(error && ACCESS_HANDLE_LOCK_ERRORS.has(error.name));
}

function defaultSleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

export function encodeInitialManifestSentinel() {
  const bytes = new Uint8Array(MANIFEST_RECORD_BYTES);
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  bytes.set(MAGIC_BYTES, 0);
  view.setBigUint64(8, 0n, true);
  view.setUint32(16, 0, true);
  view.setUint32(20, 0, true);
  view.setUint32(24, 0, true);
  view.setUint32(28, crc32(bytes.subarray(0, 28)), true);
  return bytes;
}

export function encodeManifestSlot({ generation, activeSlot, payloadLength, payloadCrc32 }) {
  const gen = BigInt(generation);
  if (gen < 1n) throw new Error("Manifest generation must be >= 1.");
  if (activeSlot !== 0 && activeSlot !== 1) {
    throw new Error(`Invalid OPFS slot index: ${String(activeSlot)}`);
  }
  if (!Number.isInteger(payloadLength) || payloadLength < 0 || payloadLength > 0xffffffff) {
    throw new Error(`Invalid OPFS payload length: ${String(payloadLength)}`);
  }
  const bytes = new Uint8Array(MANIFEST_RECORD_BYTES);
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  bytes.set(MAGIC_BYTES, 0);
  view.setBigUint64(8, gen, true);
  view.setUint32(16, activeSlot, true);
  view.setUint32(20, payloadLength, true);
  view.setUint32(24, payloadCrc32 >>> 0, true);
  view.setUint32(28, crc32(bytes.subarray(0, 28)), true);
  return bytes;
}

export function decodeManifestSlot(bytes) {
  if (!(bytes instanceof Uint8Array) || bytes.byteLength !== MANIFEST_RECORD_BYTES) {
    return null;
  }
  for (let i = 0; i < MAGIC_BYTES.length; i += 1) {
    if (bytes[i] !== MAGIC_BYTES[i]) return null;
  }
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const storedCrc = view.getUint32(28, true);
  if (storedCrc !== crc32(bytes.subarray(0, 28))) return null;
  const generation = view.getBigUint64(8, true);
  const activeSlot = view.getUint32(16, true);
  const payloadLength = view.getUint32(20, true);
  const payloadCrc32 = view.getUint32(24, true);
  if (generation === 0n) {
    if (activeSlot !== 0 || payloadLength !== 0 || payloadCrc32 !== 0) return null;
    return { generation, activeSlot, payloadLength, payloadCrc32 };
  }
  if (activeSlot !== 0 && activeSlot !== 1) return null;
  return { generation, activeSlot, payloadLength, payloadCrc32 };
}

export async function openSyncAccessHandleWithRetry(
  fileHandle,
  {
    deadlineMs,
    intervalMs = LOCK_RETRY_INTERVAL_MS,
    now = Date.now,
    sleep = defaultSleep,
  },
) {
  if (typeof fileHandle.createSyncAccessHandle !== "function") {
    throw new Error(
      "OPFS FileSystemSyncAccessHandle is unavailable in this Worker environment.",
    );
  }
  let lastError;
  for (;;) {
    try {
      return await fileHandle.createSyncAccessHandle();
    } catch (error) {
      if (!isAccessHandleLockError(error)) throw error;
      lastError = error;
      const remaining = deadlineMs - now();
      if (remaining <= 0) throw lastError;
      await sleep(Math.min(intervalMs, remaining));
    }
  }
}

function readHandleBytes(handle) {
  const size = handle.getSize();
  if (size === 0) return new Uint8Array(0);
  const buffer = new Uint8Array(size);
  const read = handle.read(buffer, { at: 0 });
  if (read !== size) {
    throw new Error(`Short OPFS read: expected ${size} bytes, got ${read}.`);
  }
  return buffer;
}

function writeHandleBytes(handle, bytes, offset = 0, truncateToLength = false) {
  if (bytes.byteLength > 0) {
    const written = handle.write(bytes, { at: offset });
    if (written !== bytes.byteLength) {
      throw new Error(`Short OPFS write: expected ${bytes.byteLength} bytes, got ${written}.`);
    }
  }
  if (truncateToLength) {
    handle.truncate(offset + bytes.byteLength);
  }
  handle.flush();
}

async function resolveRootDirectory(rootDirectory) {
  if (rootDirectory) return rootDirectory;
  if (typeof navigator === "undefined" || typeof navigator.storage?.getDirectory !== "function") {
    throw new Error("Origin Private File System (navigator.storage.getDirectory) is unavailable.");
  }
  return navigator.storage.getDirectory();
}

async function tryGetExistingFileHandle(directory, name) {
  try {
    return await directory.getFileHandle(name, { create: false });
  } catch (error) {
    if (error?.name === "NotFoundError") return null;
    throw error;
  }
}

export async function openOpfsStore({
  rootDirectory,
  directoryName = OPFS_DIRECTORY,
  lockWaitMs = DEFAULT_OPEN_LOCK_WAIT_MS,
  intervalMs = LOCK_RETRY_INTERVAL_MS,
  now = Date.now,
  sleep = defaultSleep,
} = {}) {
  validateDirectoryName(directoryName);
  const root = await resolveRootDirectory(rootDirectory);
  const directory = await root.getDirectoryHandle(directoryName, { create: true });
  const deadlineMs = now() + lockWaitMs;

  const existingManifest = await tryGetExistingFileHandle(directory, MANIFEST_FILENAME);
  const existingSlotA = await tryGetExistingFileHandle(directory, SLOT_FILENAMES[0]);
  const existingSlotB = await tryGetExistingFileHandle(directory, SLOT_FILENAMES[1]);
  if (!existingManifest && (existingSlotA || existingSlotB)) {
    const error = new Error(
      "OPFS manifest file is missing while snapshot slot files already exist. " +
        "Refusing to recreate an empty manifest or overwrite existing snapshots; " +
        "existing artifacts were left untouched. Choose Clear OPFS to reset persistent storage.",
    );
    error.code = "OPFS_MANIFEST_CORRUPT";
    throw error;
  }

  const opened = [];
  let manifestHandle;
  let slotHandles;
  try {
    const manifestFile = existingManifest ?? await directory.getFileHandle(MANIFEST_FILENAME, { create: true });
    manifestHandle = await openSyncAccessHandleWithRetry(manifestFile, {
      deadlineMs,
      intervalMs,
      now,
      sleep,
    });
    opened.push(manifestHandle);

    // Only create missing slot files for a genuinely brand-new empty store
    // (empty manifest and no existing snapshot slot files). When a published
    // manifest already exists, never recreate a missing slot file before load()
    // validates the manifest so on-disk evidence stays untouched.
    const isGenuinelyEmpty =
      manifestHandle.getSize() === 0 && !existingSlotA && !existingSlotB;
    const slotAFiles = existingSlotA ??
      (isGenuinelyEmpty ? await directory.getFileHandle(SLOT_FILENAMES[0], { create: true }) : null);
    const slotBFiles = existingSlotB ??
      (isGenuinelyEmpty ? await directory.getFileHandle(SLOT_FILENAMES[1], { create: true }) : null);

    let slotA = null;
    if (slotAFiles) {
      slotA = await openSyncAccessHandleWithRetry(slotAFiles, {
        deadlineMs,
        intervalMs,
        now,
        sleep,
      });
      opened.push(slotA);
    }
    let slotB = null;
    if (slotBFiles) {
      slotB = await openSyncAccessHandleWithRetry(slotBFiles, {
        deadlineMs,
        intervalMs,
        now,
        sleep,
      });
      opened.push(slotB);
    }
    slotHandles = [slotA, slotB];
  } catch (error) {
    for (const handle of opened) {
      try {
        handle.close();
      } catch {
        // Ignore close errors while unwinding a failed open.
      }
    }
    throw error;
  }

  let closed = false;
  let generation = 0n;
  let activeSlot = null;
  let salvagedReadOnly = false;

  function ensureOpen() {
    if (closed) throw new Error("OPFS store is closed.");
  }

  function readVerifiedSlot(record) {
    const handle = slotHandles[record.activeSlot];
    if (!handle) return null;
    const slotBytes = readHandleBytes(handle);
    if (
      slotBytes.byteLength === record.payloadLength &&
      crc32(slotBytes) === record.payloadCrc32
    ) {
      return slotBytes;
    }
    return null;
  }

  return {
    get generation() {
      return generation;
    },
    get activeSlot() {
      return activeSlot;
    },
    get closed() {
      return closed;
    },
    get readOnly() {
      return salvagedReadOnly;
    },
    load({ allowSalvagePrevious = false } = {}) {
      ensureOpen();
      const manifestBytes = readHandleBytes(manifestHandle);
      if (manifestBytes.byteLength === 0) {
        if (
          (slotHandles[0]?.getSize() ?? 0) > 0 ||
          (slotHandles[1]?.getSize() ?? 0) > 0 ||
          !slotHandles[0] ||
          !slotHandles[1]
        ) {
          const error = new Error(
            "OPFS manifest is empty while existing or incomplete snapshot slot artifacts are present. " +
              "Refusing to open as a fresh empty store; existing artifacts were retained untouched. " +
              "Choose Clear OPFS to reset persistent storage.",
          );
          error.code = "OPFS_MANIFEST_CORRUPT";
          throw error;
        }
        generation = 0n;
        activeSlot = null;
        salvagedReadOnly = false;
        return { snapshot: null, generation, activeSlot, salvaged: false };
      }

      const records = [];
      let invalidRecords = 0;
      for (let slotIndex = 0; slotIndex < 2; slotIndex += 1) {
        const offset = slotIndex * MANIFEST_RECORD_BYTES;
        if (manifestBytes.byteLength < offset + MANIFEST_RECORD_BYTES) {
          invalidRecords += 1;
          continue;
        }
        const slice = manifestBytes.subarray(offset, offset + MANIFEST_RECORD_BYTES);
        const parsed = decodeManifestSlot(slice);
        if (parsed && Number(parsed.generation % 2n) === slotIndex) {
          records.push({ ...parsed, manifestSlot: slotIndex });
        } else {
          invalidRecords += 1;
        }
      }
      records.sort((left, right) => (
        left.generation === right.generation ? 0 : (right.generation > left.generation ? 1 : -1)
      ));
      const publishedRecords = records.filter((record) => record.generation >= 1n);

      if (publishedRecords.length === 0) {
        const error = new Error(
          "OPFS manifest is non-empty, but no valid published manifest record could be decoded. " +
            "Data was not wiped; choose Clear OPFS to reset persistent storage.",
        );
        error.code = "OPFS_MANIFEST_CORRUPT";
        throw error;
      }

      // Every valid non-empty manifest is an exact 64-byte file whose two
      // alternating 32-byte HWOPFS01 records both pass header CRC32 and form a
      // consecutive pair: (gen 1 at offset 32, gen-0 initial sentinel at offset 0)
      // or (gen N, gen N-1) for N >= 2. An all-zero 32-byte record never decodes
      // as valid, so zeroing or damaging a published generation always fails closed.
      const hasUnexpectedSize = manifestBytes.byteLength !== MANIFEST_TOTAL_BYTES;
      const manifestClean =
        !hasUnexpectedSize &&
        invalidRecords === 0 &&
        records.length === 2 &&
        records[0].generation === records[1].generation + 1n;

      if (!manifestClean) {
        let salvageCandidate = null;
        for (const candidate of publishedRecords) {
          const candidateBytes = readVerifiedSlot(candidate);
          if (candidateBytes !== null) {
            salvageCandidate = { record: candidate, bytes: candidateBytes };
            break;
          }
        }
        if (allowSalvagePrevious) {
          if (!salvageCandidate) {
            const error = new Error(
              "OPFS manifest contains a damaged or unexpected record and no valid snapshot " +
                "is available to salvage. Both slots and manifest were retained.",
            );
            error.code = "OPFS_NO_SALVAGEABLE_SNAPSHOT";
            throw error;
          }
          generation = salvageCandidate.record.generation;
          activeSlot = salvageCandidate.record.activeSlot;
          salvagedReadOnly = true;
          return {
            snapshot: salvageCandidate.bytes,
            generation,
            activeSlot,
            salvaged: true,
            readOnly: true,
            corruptGeneration: null,
          };
        }
        const salvageHint = salvageCandidate
          ? ` Intact generation ${salvageCandidate.record.generation} can only be opened via explicit read-only salvage.`
          : " No intact snapshot is available to salvage.";
        const error = new Error(
          "OPFS manifest contains a damaged or unexpected record that may represent a newer committed generation. " +
            `Refusing to silently fall back to an older generation; both slots and manifest were retained.${salvageHint}`,
        );
        error.code = "OPFS_MANIFEST_RECORD_CORRUPT";
        error.salvageableGeneration = salvageCandidate
          ? salvageCandidate.record.generation.toString()
          : null;
        throw error;
      }

      const newest = publishedRecords[0];
      const newestBytes = readVerifiedSlot(newest);
      if (newestBytes !== null) {
        const missingSlot = slotHandles[0] === null ? 0 : (slotHandles[1] === null ? 1 : null);
        if (missingSlot !== null) {
          if (allowSalvagePrevious) {
            generation = newest.generation;
            activeSlot = newest.activeSlot;
            salvagedReadOnly = true;
            return {
              snapshot: newestBytes,
              generation,
              activeSlot,
              salvaged: true,
              readOnly: true,
              corruptGeneration: null,
            };
          }
          const error = new Error(
            `OPFS snapshot file ${SLOT_FILENAMES[missingSlot]} is missing while published manifest generation ` +
              `${newest.generation} exists. Refusing to recreate missing files or open writable; ` +
              `existing artifacts were retained untouched. Intact generation ${newest.generation} can only be opened via explicit read-only salvage.`,
          );
          error.code = "OPFS_MISSING_SLOT_FILE";
          error.failedSlot = missingSlot;
          error.salvageableGeneration = newest.generation.toString();
          throw error;
        }
        generation = newest.generation;
        activeSlot = newest.activeSlot;
        salvagedReadOnly = false;
        return { snapshot: newestBytes, generation, activeSlot, salvaged: false };
      }

      // The newest checksum-valid manifest record points to a missing, truncated,
      // or corrupt slot. Never silently open an older generation because corruption
      // of an acknowledged generation cannot be distinguished from a torn write.
      let validOlder = null;
      for (const older of publishedRecords.slice(1)) {
        const olderBytes = readVerifiedSlot(older);
        if (olderBytes !== null) {
          validOlder = { record: older, bytes: olderBytes };
          break;
        }
      }

      if (allowSalvagePrevious) {
        if (!validOlder) {
          const error = new Error(
            `OPFS generation ${newest.generation} (${SLOT_FILENAMES[newest.activeSlot]}) failed validation ` +
              "and no valid older snapshot is available to salvage. Existing artifacts were retained untouched.",
          );
          error.code = "OPFS_NO_SALVAGEABLE_SNAPSHOT";
          error.failedGeneration = newest.generation.toString();
          error.failedSlot = newest.activeSlot;
          throw error;
        }
        generation = validOlder.record.generation;
        activeSlot = validOlder.record.activeSlot;
        salvagedReadOnly = true;
        return {
          snapshot: validOlder.bytes,
          generation,
          activeSlot,
          salvaged: true,
          readOnly: true,
          corruptGeneration: newest.generation,
        };
      }

      const salvageHint = validOlder
        ? ` Older generation ${validOlder.record.generation} is intact and can only be opened via explicit read-only salvage.`
        : " No older valid snapshot is available.";
      const error = new Error(
        `OPFS published generation ${newest.generation} (${SLOT_FILENAMES[newest.activeSlot]}) failed payload validation. ` +
          `Refusing to silently fall back to an older generation; existing artifacts were retained untouched.${salvageHint}`,
      );
      error.code = "OPFS_NEWEST_SLOT_CORRUPT";
      error.failedGeneration = newest.generation.toString();
      error.failedSlot = newest.activeSlot;
      error.salvageableGeneration = validOlder ? validOlder.record.generation.toString() : null;
      throw error;
    },
    commit(snapshotBytes) {
      ensureOpen();
      if (salvagedReadOnly) {
        const error = new Error(
          "OPFS store is open in explicit read-only salvage mode to preserve corrupt newer generation artifacts. " +
            "Copy out recovered data or choose Clear OPFS before writing.",
        );
        error.code = "OPFS_SALVAGE_READ_ONLY";
        throw error;
      }
      if (!(snapshotBytes instanceof Uint8Array)) {
        throw new Error("OPFS commit expects a Uint8Array snapshot.");
      }
      const nextGeneration = generation + 1n;
      const nextSlot = activeSlot === 0 ? 1 : 0;
      const payloadCrc32 = crc32(snapshotBytes);

      // Write and flush the inactive slot before publishing the new generation
      // into the alternating 32-byte manifest record so a torn write preserves
      // the previous valid generation.
      writeHandleBytes(slotHandles[nextSlot], snapshotBytes, 0, true);
      const manifestSlot = encodeManifestSlot({
        generation: nextGeneration,
        activeSlot: nextSlot,
        payloadLength: snapshotBytes.byteLength,
        payloadCrc32,
      });
      if (nextGeneration === 1n) {
        // Publish both 32-byte records on generation 1: a checksummed HWOPFS01
        // generation-0 initial sentinel at offset 0 and generation 1 at offset 32.
        // An all-zero record at offset 0 can never be mistaken for an unused slot.
        const fullManifest = new Uint8Array(MANIFEST_TOTAL_BYTES);
        fullManifest.set(encodeInitialManifestSentinel(), 0);
        fullManifest.set(manifestSlot, MANIFEST_RECORD_BYTES);
        writeHandleBytes(manifestHandle, fullManifest, 0, true);
      } else {
        const manifestOffset = Number(nextGeneration % 2n) * MANIFEST_RECORD_BYTES;
        writeHandleBytes(manifestHandle, manifestSlot, manifestOffset, false);
      }

      generation = nextGeneration;
      activeSlot = nextSlot;
      return { generation, activeSlot, bytes: snapshotBytes.byteLength };
    },
    close() {
      if (closed) return;
      closed = true;
      let firstError;
      for (const handle of [manifestHandle, ...slotHandles]) {
        if (!handle) continue;
        try {
          handle.close();
        } catch (error) {
          firstError ??= error;
        }
      }
      if (firstError) throw firstError;
    },
  };
}

async function waitForDirectoryFilesUnlocked(directoryHandle, options) {
  let probedFiles = 0;
  for await (const [, entry] of directoryHandle.entries()) {
    if (entry.kind === "directory") {
      probedFiles += await waitForDirectoryFilesUnlocked(entry, options);
    } else if (entry.kind === "file") {
      const handle = await openSyncAccessHandleWithRetry(entry, options);
      try {
        probedFiles += 1;
      } finally {
        handle.close();
      }
    }
  }
  return probedFiles;
}

export async function clearOpfsDirectory({
  rootDirectory,
  directoryName = OPFS_DIRECTORY,
  lockWaitMs = DEFAULT_CLEANUP_LOCK_WAIT_MS,
  intervalMs = LOCK_RETRY_INTERVAL_MS,
  now = Date.now,
  sleep = defaultSleep,
} = {}) {
  validateDirectoryName(directoryName);
  const root = await resolveRootDirectory(rootDirectory);
  const deadlineMs = now() + lockWaitMs;

  let directory;
  try {
    directory = await root.getDirectoryHandle(directoryName, { create: false });
  } catch (error) {
    if (error?.name === "NotFoundError") {
      return { removed: false, probedFiles: 0 };
    }
    throw error;
  }

  const probedFiles = await waitForDirectoryFilesUnlocked(directory, {
    deadlineMs,
    intervalMs,
    now,
    sleep,
  });

  for (;;) {
    try {
      await root.removeEntry(directoryName, { recursive: true });
      break;
    } catch (error) {
      if (error?.name === "NotFoundError") {
        return { removed: false, probedFiles };
      }
      if (!isAccessHandleLockError(error)) throw error;
      const remaining = deadlineMs - now();
      if (remaining <= 0) throw error;
      await sleep(Math.min(intervalMs, remaining));
    }
  }

  try {
    await root.getDirectoryHandle(directoryName, { create: false });
  } catch (error) {
    if (error?.name === "NotFoundError") {
      return { removed: true, probedFiles };
    }
    throw error;
  }
  throw new Error(`OPFS directory '${directoryName}' still exists after removal.`);
}
