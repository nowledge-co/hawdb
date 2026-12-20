# HawDB Kotlin / Android binding

An Android AAR library (`ai.hawdb`) built over the canonical C ABI
(`bindings/ffi`) through a thin C11 JNI shim (`cpp/hawdb_jni.c`), with zero
additional Rust crates or Cargo lockfiles.

- **Minimum Android API:** 26 (Android 8.0)
- **ABIs:** `arm64-v8a`, `armeabi-v7a`, `x86_64`
- **Page-size alignment:** 64-bit Android libraries (`arm64-v8a`, `x86_64`) are
  linked with `-Wl,-z,max-page-size=16384` and verified to have `PT_LOAD`
  alignment `>= 0x4000` (16 KB).
- **Runtime dependencies:** Bionic `libc.so`, `libm.so`, and `libdl.so` only
  (no `libc++_shared.so`).

HawDB's on-disk format carries no compatibility promise until HawDB declares
one.

## Building

Install the pinned Rust Android targets (`aarch64-linux-android`,
`armv7-linux-androideabi`, `x86_64-linux-android`), Android SDK platform 35,
NDK `28.2.13676358`, JDK 21, and Gradle 8.14:

```sh
python3 bindings/android/test_build_android.py
python3 bindings/android/build-android.py --jobs 4
```

Outputs are written under `target/android/package/`:

- `hawdb-android.aar`
- `manifest.json` (version, engine revision, NDK version, header SHA-256, and
  per-ABI sizes, hashes, `NEEDED` libraries, and `PT_LOAD` alignment)

For host JVM unit tests without compiling all three Android ABIs:

```sh
python3 bindings/android/build-android.py --host-jni-only --jobs 4
gradle -p bindings/android --no-daemon testDebugUnitTest
```

## Usage on Android

Android sandboxes prevent opening unreadable parent directories above an app's
data root (for example `/data/user/0`). Always use `Database.openAndroid`,
which defaults to `DeploymentProfile.MOBILE_EMBEDDED` and anchors namespace
durability synchronization at `context.noBackupFilesDir`:

```kotlin
import ai.hawdb.Database
import ai.hawdb.Value

Database.openAndroid(context, "knowledge").use { db ->
    db.querySql("CREATE TABLE notes (id BIGINT PRIMARY KEY, body TEXT)")
    db.querySql(
        "INSERT INTO notes (id, body) VALUES ($1, $2)",
        listOf(Value.Int64(1), Value.Text("offline note")),
    )
    db.transaction { tx ->
        tx.exec("CREATE (:Note {title: $title})", mapOf("title" to Value.Text("graph")))
    }
}
```

Calls and `close()` are serialized per handle with a `ReentrantLock`. Handles
do not install a finalizer; always close every `Database` (for example with
`.use { ... }`) to release native memory and the exclusive database lock. Commit
durability defaults to `Durability.SYNC_ON_EVERY_WRITE` (power-loss safe).

## Boundary rules

- Strings and JSON payloads cross JNI as raw UTF-8 `jbyteArray` values (never
  JNI Modified UTF-8), preserving embedded `U+0000` and non-BMP UTF-8.
- Input byte arrays are copied with `GetByteArrayRegion` before entering Rust
  so ART's GC is never pinned across blocking I/O.
- `JsonCodec` is a pure-Kotlin bounded-depth RFC 8259 parser/serializer that
  preserves signed 64-bit `Long`, unsigned 64-bit `ULong` report fields, and
  HawDB tagged JSON envelopes (`$binary`, `$decimal`, `$uuid`, `$date`,
  `$localtime`, `$localdatetime`, `$datetime`, `$duration`, `$vector`).
- All non-JNI symbols in `libhawdb_android.so` are hidden via
  `-fvisibility=hidden -Wl,--exclude-libs,ALL` and the linker version script
  `cpp/hawdb_android.map`, and the builder rejects missing or unexpected exports.
- Because Android SELinux denies `link(2)`/`linkat(2)`, immutable object
  publication uses `SYS_renameat2(RENAME_NOREPLACE)` and alias/copy fallbacks
  allocate distinct inodes. On reopen, `mount_alias` cannot match alias inodes
  against object inodes and re-copies verified immutable aliases instead of
  weakening identity checks.
