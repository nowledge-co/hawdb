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

Starting with v0.56.0, HawDB guarantees backward compatibility for supported
public APIs, bindings, query behavior and stored data. New releases must read
existing databases directly or provide a lossless migration. See the
[compatibility policy](https://github.com/nowledge-co/hawdb/blob/main/docs/COMPATIBILITY.md).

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

## Maven Central release

The Android coordinate is `ai.hawdb:hawdb-android:<version>`. Use it in an
Android app with `mavenCentral()` only after confirming the version is published.
The AAR includes the three Android native libraries. Desktop JVMs need their
own native integration.

Run **Android Kotlin** from `main`. Leave both inputs empty for ordinary
verification. To preview a published stable GitHub release, supply its tag
(e.g. `v0.54.0`) and leave **stage** unchecked. The job builds the tag, checks
the AAR digest and native library set, generates the POM, Kotlin sources and
JVM signature guide, then compiles a separate Android consumer against the
local Maven repository. Inspect the artifact and its source manifest.

For the first upload, restrict the GitHub `maven` environment to `main` and
configure `SIGNING_KEY` (armored private key), `SIGNING_PASSWORD`,
`MAVEN_CENTRAL_USERNAME` and `MAVEN_CENTRAL_PASSWORD` (Portal token pair).
The release fingerprint is pinned in the workflow. Verify the public key is
available before rotating it. Run the same tag with **stage** checked. The
isolated signing job submits a user-managed deployment. Check the deployment
ID in the run summary and [Central Portal](https://central.sonatype.com/publishing/deployments)
before retrying a failed or interrupted upload. Validation alone does not
publish the package. Review the staged files, publish from the Portal, and
verify resolution from Maven Central in a fresh Android project. Published
versions are immutable.
