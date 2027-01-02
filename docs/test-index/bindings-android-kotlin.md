# Android Kotlin/JNI Binding and AAR Builder

Owner: `bindings/android/`
Lane: manual (`android-kotlin.yml` `workflow_dispatch`, host JVM, physical Android device, and headless `x86_64` emulator)
Replay: `python3 bindings/android/test_build_android.py`; `python3 bindings/android/build-android.py --host-jni-only --jobs 4 && gradle -p bindings/android --no-daemon testDebugUnitTest`; `python3 bindings/android/build-android.py --jobs 4`

Covers the thin C11 JNI shim (`bindings/android/cpp/hawdb_jni.c`), the Kotlin API and pure-Kotlin bounded-depth JSON codec (`bindings/android/src/main/kotlin/ai/hawdb/`), the 3-ABI (`arm64-v8a`, `armeabi-v7a`, `x86_64`) AAR builder with Bionic-only `NEEDED` checks and 16 KB (`0x4000`) `PT_LOAD` alignment verification on 64-bit ABIs, host JVM JUnit 4 contracts (`DatabaseTest.kt`), and Android instrumented sandbox lifecycle tests (`AndroidSandboxTest.kt`) covering `noBackupFilesDir`, unanchored refusal, SQL/Cypher/vector/FTS BM25, transactions, `scrub`, `backup`/`restore`, and `exportDump`/`verifyDump`/`importDump`.

Maven preview: run `python3 bindings/android/test_maven_bundle.py` with a JDK
to exercise fixture packaging and reject tag, revision, hash and ABI mismatches.
Dispatch Android Kotlin with a stable release tag and stage disabled for a
three-ABI build and consumer compilation from the local repository. The
[release procedure](../../bindings/android/README.md#maven-central-release)
separates this from credentialed signing and Central validation.
