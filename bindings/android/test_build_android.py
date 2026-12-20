#!/usr/bin/env python3
# Copyright 2026 Nowledge
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Unit tests for bindings/android/build-android.py validation helpers."""

import importlib.util
from pathlib import Path
import tempfile
import unittest

SCRIPT = Path(__file__).resolve().parent / "build-android.py"
SPEC = importlib.util.spec_from_file_location("build_android", SCRIPT)
builder = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(builder)

GOOD_DYNAMIC = """
 0x0000000000000001 (NEEDED)             Shared library: [libdl.so]
 0x0000000000000001 (NEEDED)             Shared library: [libm.so]
 0x0000000000000001 (NEEDED)             Shared library: [libc.so]
"""
GOOD_SYMBOLS = "0000000000000000 DF *UND* 0000000000000000 (LIBC) __cxa_atexit\n"
GOOD_PHDRS_16K = (
    "  LOAD 0x000000 0x0000000000000000 0x0000000000000000 0x001000 0x001000 R   0x4000\n"
    "  LOAD 0x004000 0x0000000000004000 0x0000000000004000 0x002000 0x002000 R E 0x4000\n"
)
PHDRS_4K = (
    "  LOAD 0x000000 0x0000000000000000 0x0000000000000000 0x001000 0x001000 R   0x1000\n"
)
GOOD_EXPORTS = "\n".join(f"0000000000001000 T {sym}" for sym in builder.REQUIRED_JNI_EXPORTS)


class BuildAndroidTests(unittest.TestCase):
    def test_link_command_hides_symbols_and_sets_16k_page_size(self):
        cmd = builder.android_link_command(
            Path("/ndk/aarch64-linux-android26-clang"),
            Path("/out/libhawdb_ffi.a"),
            Path("/out/libhawdb_android.so"),
        )
        self.assertIn("-fvisibility=hidden", cmd)
        self.assertIn("-Wl,--exclude-libs,ALL", cmd)
        self.assertIn(f"-Wl,--version-script={builder.JNI_VERSION_SCRIPT}", cmd)
        self.assertTrue(builder.JNI_VERSION_SCRIPT.is_file())
        self.assertIn("-Wl,--gc-sections", cmd)
        self.assertIn("-Wl,-z,max-page-size=16384", cmd)
        self.assertEqual(cmd[-3:], ["-ldl", "-lm", "-lc"])

    def test_verify_android_so_accepts_clean_16k_bionic_binary(self):
        report = builder.verify_android_so(
            abi="arm64-v8a",
            requires_16k=True,
            dynamic_section=GOOD_DYNAMIC,
            dynamic_symbols=GOOD_SYMBOLS,
            program_headers=GOOD_PHDRS_16K,
            exported_symbols=GOOD_EXPORTS,
        )
        self.assertEqual(report["elf_min_load_align"], 0x4000)
        self.assertTrue(report["elf_page_size_16k"])
        self.assertEqual(report["needed"], ["libdl.so", "libm.so", "libc.so"])

    def test_verify_android_so_rejects_bad_dependencies_exports_and_alignment(self):
        with self.assertRaisesRegex(SystemExit, "libc.so"):
            builder.verify_android_so(
                "arm64-v8a", True, "(NEEDED) Shared library: [libm.so]",
                GOOD_SYMBOLS, GOOD_PHDRS_16K, GOOD_EXPORTS,
            )
        with self.assertRaisesRegex(SystemExit, "libc\\+\\+_shared"):
            builder.verify_android_so(
                "arm64-v8a", True,
                GOOD_DYNAMIC + "(NEEDED) Shared library: [libc++_shared.so]\n",
                GOOD_SYMBOLS, GOOD_PHDRS_16K, GOOD_EXPORTS,
            )
        with self.assertRaisesRegex(SystemExit, "libpthread.so.0"):
            builder.verify_android_so(
                "arm64-v8a", True,
                GOOD_DYNAMIC + "(NEEDED) Shared library: [libpthread.so.0]\n",
                GOOD_SYMBOLS, GOOD_PHDRS_16K, GOOD_EXPORTS,
            )
        with self.assertRaisesRegex(SystemExit, "GLIBC"):
            builder.verify_android_so(
                "arm64-v8a", True, GOOD_DYNAMIC,
                "(GLIBC_2.34) pthread_create", GOOD_PHDRS_16K, GOOD_EXPORTS,
            )
        # Prefix match must not satisfy missing exact symbol `Java_ai_hawdb_Native_open`.
        missing_open = "\n".join(
            f"0000000000001000 T {sym}"
            for sym in builder.REQUIRED_JNI_EXPORTS
            if sym != "Java_ai_hawdb_Native_open"
        )
        with self.assertRaisesRegex(SystemExit, "Java_ai_hawdb_Native_open"):
            builder.verify_android_so(
                "arm64-v8a", True, GOOD_DYNAMIC,
                GOOD_SYMBOLS, GOOD_PHDRS_16K, missing_open,
            )
        # Leaked C ABI or extra non-JNI exports must be rejected.
        with self.assertRaisesRegex(SystemExit, "hawdb_open"):
            builder.verify_android_so(
                "arm64-v8a", True, GOOD_DYNAMIC,
                GOOD_SYMBOLS, GOOD_PHDRS_16K,
                GOOD_EXPORTS + "\n0000000000002000 T hawdb_open\n",
            )
        with self.assertRaisesRegex(SystemExit, "readelf -lW"):
            builder.elf_min_load_align("  LOAD 0x000000 0x0000000000000000 0x0000000000000000\n")
        with self.assertRaisesRegex(SystemExit, "0x4000"):
            builder.verify_android_so(
                "x86_64", True, GOOD_DYNAMIC,
                GOOD_SYMBOLS, PHDRS_4K, GOOD_EXPORTS,
            )
        armv7 = builder.verify_android_so(
            "armeabi-v7a", False, GOOD_DYNAMIC,
            GOOD_SYMBOLS, PHDRS_4K, GOOD_EXPORTS,
        )
        self.assertFalse(armv7["elf_page_size_16k"])

    def test_resolve_ndk_uses_sdk_default_version(self):
        with tempfile.TemporaryDirectory() as tmp:
            sdk = Path(tmp) / "sdk"
            prebuilt = sdk / "ndk" / builder.DEFAULT_NDK_VERSION / "toolchains" / "llvm" / "prebuilt"
            prebuilt.mkdir(parents=True)
            self.assertEqual(builder.resolve_ndk(None, sdk), sdk / "ndk" / builder.DEFAULT_NDK_VERSION)

    def test_gradle_version_reads_ffi_cargo_toml(self):
        gradle_text = (builder.ANDROID_DIR / "build.gradle.kts").read_text(encoding="utf-8")
        self.assertIn("../ffi/Cargo.toml", gradle_text)
        self.assertNotIn(f'version = "{builder.ffi_version()}"', gradle_text)


if __name__ == "__main__":
    unittest.main()
