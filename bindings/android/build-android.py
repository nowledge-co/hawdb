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

"""Build the HawDB Android Kotlin/JNI AAR or a host JNI library for JVM unit tests."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import shutil
import subprocess
import sys
import tomllib

ROOT = Path(__file__).resolve().parents[2]
ANDROID_DIR = ROOT / "bindings" / "android"
FFI_MANIFEST = ROOT / "bindings" / "ffi" / "Cargo.toml"
JNI_SOURCE = ANDROID_DIR / "cpp" / "hawdb_jni.c"
JNI_VERSION_SCRIPT = ANDROID_DIR / "cpp" / "hawdb_android.map"
FFI_HEADER = ROOT / "bindings" / "ffi" / "include" / "hawdb_ffi.h"
JNI_LIBS_DIR = ANDROID_DIR / "src" / "main" / "jniLibs"
OUT_ROOT = ROOT / "target" / "android"
DEFAULT_API = 26
DEFAULT_NDK_VERSION = "28.2.13676358"
ANDROID_MIN_LOAD_ALIGN_64 = 0x4000

# ABI -> (rust target triple, clang prefix, cargo env key, requires 16 KB PT_LOAD).
ABIS = {
    "arm64-v8a": ("aarch64-linux-android", "aarch64-linux-android", "AARCH64_LINUX_ANDROID", True),
    "armeabi-v7a": ("armv7-linux-androideabi", "armv7a-linux-androideabi", "ARMV7_LINUX_ANDROIDEABI", False),
    "x86_64": ("x86_64-linux-android", "x86_64-linux-android", "X86_64_LINUX_ANDROID", True),
}

ANDROID_ALLOWED_NEEDED = frozenset({"libc.so", "libm.so", "libdl.so"})

REQUIRED_JNI_EXPORTS = (
    "Java_ai_hawdb_Native_version",
    "Java_ai_hawdb_Native_formatVersion",
    "Java_ai_hawdb_Native_dumpFormatVersion",
    "Java_ai_hawdb_Native_open",
    "Java_ai_hawdb_Native_openInMemory",
    "Java_ai_hawdb_Native_close",
    "Java_ai_hawdb_Native_query",
    "Java_ai_hawdb_Native_beginTransaction",
    "Java_ai_hawdb_Native_commitTransaction",
    "Java_ai_hawdb_Native_rollbackTransaction",
    "Java_ai_hawdb_Native_backup",
    "Java_ai_hawdb_Native_restore",
    "Java_ai_hawdb_Native_scrub",
    "Java_ai_hawdb_Native_exportDump",
    "Java_ai_hawdb_Native_importDump",
    "Java_ai_hawdb_Native_verifyDump",
    "Java_ai_hawdb_Native_confirmDumpPublication",
)


def host_ndk_tag() -> str:
    system = platform.system().lower()
    if system == "linux":
        return "linux-x86_64"
    if system == "darwin":
        return "darwin-x86_64"
    raise SystemExit(f"unsupported build host OS for Android NDK: {system!r}")


def resolve_sdk(explicit: str | None) -> Path:
    for candidate in (explicit, os.environ.get("ANDROID_HOME"), os.environ.get("ANDROID_SDK_ROOT")):
        if candidate:
            path = Path(candidate).expanduser()
            if path.is_dir():
                return path
    default = Path.home() / "Android" / "Sdk"
    if default.is_dir():
        return default
    raise SystemExit("Android SDK not found; set ANDROID_HOME or pass --sdk")


def resolve_ndk(explicit: str | None, sdk: Path | None) -> Path:
    for candidate in (
        explicit,
        os.environ.get("ANDROID_NDK_ROOT"),
        os.environ.get("ANDROID_NDK_HOME"),
        str(sdk / "ndk" / DEFAULT_NDK_VERSION) if sdk else None,
    ):
        if candidate:
            path = Path(candidate).expanduser()
            if (path / "toolchains" / "llvm" / "prebuilt").is_dir():
                return path
    raise SystemExit(
        f"Android NDK {DEFAULT_NDK_VERSION} not found; set ANDROID_NDK_ROOT or pass --ndk"
    )


def resolve_java_home(explicit: str | None) -> Path:
    for candidate in (explicit, os.environ.get("JAVA_HOME"), "/usr/lib/jvm/java-21-temurin-jdk"):
        if candidate:
            path = Path(candidate).expanduser()
            if (path / "include" / "jni.h").is_file():
                return path
    raise SystemExit("JDK with include/jni.h not found; set JAVA_HOME or pass --java-home")


def resolve_gradle(explicit: str | None) -> Path:
    if explicit:
        path = Path(explicit).expanduser()
        if path.is_file():
            return path
        raise SystemExit(f"gradle executable not found: {path}")
    which = shutil.which("gradle")
    if which:
        return Path(which)
    dists = Path.home() / ".gradle" / "wrapper" / "dists" / "gradle-8.14-bin"
    if dists.is_dir():
        matches = sorted(dists.glob("*/gradle-8.14/bin/gradle"))
        if matches:
            return matches[0]
    raise SystemExit("gradle not found; put gradle on PATH or pass --gradle")


def android_link_command(
    clang: Path,
    static_lib: Path,
    output_so: Path,
    jni_source: Path = JNI_SOURCE,
    version_script: Path = JNI_VERSION_SCRIPT,
) -> list[str]:
    return [
        str(clang),
        "-O2",
        "-std=c11",
        "-shared",
        "-fPIC",
        "-fvisibility=hidden",
        "-ffunction-sections",
        "-fdata-sections",
        "-Wall",
        "-Wextra",
        "-Werror",
        "-Wl,--gc-sections",
        "-Wl,--exclude-libs,ALL",
        f"-Wl,--version-script={version_script}",
        "-Wl,-z,max-page-size=16384",
        "-Wl,-soname,libhawdb_android.so",
        str(jni_source),
        str(static_lib),
        "-o",
        str(output_so),
        "-ldl",
        "-lm",
        "-lc",
    ]


def elf_min_load_align(program_headers: str) -> int | None:
    """Minimum PT_LOAD alignment from ``readelf -lW`` single-line LOAD entries."""
    aligns: list[int] = []
    for line in program_headers.splitlines():
        stripped = line.strip()
        if not stripped.startswith("LOAD "):
            continue
        tokens = stripped.split()
        if len(tokens) < 8:
            raise SystemExit(
                f"expected single-line readelf -lW LOAD entry, got {stripped!r}"
            )
        candidate = tokens[-1]
        if not re.fullmatch(r"0x[0-9a-fA-F]+|\d+", candidate):
            raise SystemExit(f"could not parse PT_LOAD alignment from {stripped!r}")
        aligns.append(int(candidate, 0))
    return min(aligns) if aligns else None


def parse_defined_symbols(nm_output: str) -> set[str]:
    symbols: set[str] = set()
    for line in nm_output.splitlines():
        tokens = line.strip().split()
        if tokens:
            symbols.add(tokens[-1])
    return symbols


def verify_android_so(
    abi: str,
    requires_16k: bool,
    dynamic_section: str,
    dynamic_symbols: str,
    program_headers: str,
    exported_symbols: str,
) -> dict:
    needed = re.findall(r"\(NEEDED\)\s+Shared library: \[([^\]]+)\]", dynamic_section)
    if "libc.so" not in needed:
        raise SystemExit(f"{abi}: missing NEEDED [libc.so], found {needed!r}")
    unexpected = sorted(set(needed) - ANDROID_ALLOWED_NEEDED)
    if unexpected:
        raise SystemExit(f"{abi}: unexpected NEEDED entries: {unexpected!r}")
    glibc = re.findall(r"\bGLIBC_\d+(?:\.\d+)+\b", dynamic_symbols)
    if glibc:
        raise SystemExit(f"{abi}: unexpected GLIBC symbol versions: {sorted(set(glibc))[:5]}")
    defined = parse_defined_symbols(exported_symbols)
    required = set(REQUIRED_JNI_EXPORTS)
    missing = sorted(required - defined)
    if missing:
        raise SystemExit(f"{abi}: missing required JNI exports: {missing!r}")
    unexpected_exports = sorted(defined - required)
    if unexpected_exports:
        raise SystemExit(f"{abi}: unexpected exported symbols: {unexpected_exports!r}")
    min_align = elf_min_load_align(program_headers)
    if min_align is None:
        raise SystemExit(f"{abi}: no PT_LOAD segments found")
    if requires_16k and min_align < ANDROID_MIN_LOAD_ALIGN_64:
        raise SystemExit(
            f"{abi}: PT_LOAD alignment {hex(min_align)} is below required "
            f"{hex(ANDROID_MIN_LOAD_ALIGN_64)}"
        )
    return {
        "needed": needed,
        "elf_min_load_align": min_align,
        "elf_page_size_16k": min_align >= ANDROID_MIN_LOAD_ALIGN_64,
    }


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def run_capture(command: list[str], env: dict[str, str] | None = None) -> str:
    return subprocess.run(
        command, cwd=ROOT, env=env, check=True, capture_output=True, text=True
    ).stdout


def run_checked(command: list[str], env: dict[str, str] | None = None) -> None:
    subprocess.run(command, cwd=ROOT, env=env, check=True)


def ffi_version() -> str:
    return tomllib.loads(FFI_MANIFEST.read_text(encoding="utf-8"))["package"]["version"]


def build_host_jni(java_home: Path, jobs: int) -> Path:
    target_dir = OUT_ROOT / "host-cargo"
    env = os.environ.copy()
    env["CARGO_BUILD_JOBS"] = str(jobs)
    run_checked(
        [
            "cargo",
            "build",
            "--locked",
            "--release",
            "--manifest-path",
            str(FFI_MANIFEST),
            "--lib",
            "--target-dir",
            str(target_dir),
            "-j",
            str(jobs),
        ],
        env=env,
    )
    static_lib = target_dir / "release" / "libhawdb_ffi.a"
    if not static_lib.is_file():
        raise SystemExit(f"missing host static archive: {static_lib}")
    host_dir = OUT_ROOT / "host"
    host_dir.mkdir(parents=True, exist_ok=True)
    system = platform.system().lower()
    if system == "darwin":
        include_os = java_home / "include" / "darwin"
        output = host_dir / "libhawdb_android.dylib"
        link_flags = ["-ldl", "-lm", "-liconv", "-framework", "IOKit", "-framework", "CoreFoundation"]
    else:
        include_os = java_home / "include" / "linux"
        output = host_dir / "libhawdb_android.so"
        link_flags = [
            "-Wl,--gc-sections",
            "-Wl,--exclude-libs,ALL",
            f"-Wl,--version-script={JNI_VERSION_SCRIPT}",
            "-ldl",
            "-lm",
            "-lpthread",
            "-lrt",
            "-lgcc_s",
        ]
    compiler = shutil.which("cc") or shutil.which("clang")
    if compiler is None:
        raise SystemExit("no host C compiler (cc or clang) found on PATH")
    run_checked(
        [
            compiler,
            "-O2",
            "-std=c11",
            "-shared",
            "-fPIC",
            "-fvisibility=hidden",
            "-ffunction-sections",
            "-fdata-sections",
            "-Wall",
            "-Wextra",
            "-Werror",
            f"-I{java_home / 'include'}",
            f"-I{include_os}",
            str(JNI_SOURCE),
            str(static_lib),
            "-o",
            str(output),
            *link_flags,
        ]
    )
    return output


def write_local_properties(sdk: Path) -> None:
    escaped = (
        str(sdk)
        .replace("\\", "\\\\")
        .replace(":", "\\:")
        .replace("=", "\\=")
        .replace("#", "\\#")
        .replace("!", "\\!")
    )
    if escaped.startswith(" "):
        escaped = "\\" + escaped
    header = (
        "# Copyright 2026 Nowledge\n"
        "#\n"
        "# Licensed under the Apache License, Version 2.0 (the \"License\");\n"
        "# you may not use this file except in compliance with the License.\n"
        "# You may obtain a copy of the License at\n"
        "#\n"
        "#     http://www.apache.org/licenses/LICENSE-2.0\n"
        "#\n"
        "# Unless required by applicable law or agreed to in writing, software\n"
        "# distributed under the License is distributed on an \"AS IS\" BASIS,\n"
        "# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.\n"
        "# See the License for the specific language governing permissions and\n"
        "# limitations under the License.\n\n"
    )
    (ANDROID_DIR / "local.properties").write_text(f"{header}sdk.dir={escaped}\n", encoding="utf-8")


def build_android_aar(
    sdk: Path,
    ndk: Path,
    java_home: Path,
    gradle: Path,
    abis: list[str],
    api: int,
    jobs: int,
    skip_gradle: bool,
) -> Path:
    ndk_bin = ndk / "toolchains" / "llvm" / "prebuilt" / host_ndk_tag() / "bin"
    if not ndk_bin.is_dir():
        raise SystemExit(f"NDK toolchain bin directory missing: {ndk_bin}")
    if not FFI_HEADER.is_file():
        raise SystemExit(f"missing canonical C ABI header: {FFI_HEADER}")

    target_dir = OUT_ROOT / "cargo"
    package_dir = OUT_ROOT / "package"
    package_dir.mkdir(parents=True, exist_ok=True)
    # Clear stale ABI directories so `--abi <subset>` cannot package leftovers.
    if JNI_LIBS_DIR.exists():
        shutil.rmtree(JNI_LIBS_DIR)
    slice_reports: dict[str, dict] = {}

    for abi in abis:
        rust_target, clang_prefix, env_key, requires_16k = ABIS[abi]
        clang = ndk_bin / f"{clang_prefix}{api}-clang"
        ar = ndk_bin / "llvm-ar"
        strip = ndk_bin / "llvm-strip"
        readelf = ndk_bin / "llvm-readelf"
        objdump = ndk_bin / "llvm-objdump"
        nm = ndk_bin / "llvm-nm"
        env = os.environ.copy()
        target_env = rust_target.replace("-", "_")
        env["CARGO_BUILD_JOBS"] = str(jobs)
        env[f"CC_{target_env}"] = str(clang)
        env[f"CXX_{target_env}"] = f"{clang}++"
        env[f"AR_{target_env}"] = str(ar)
        env[f"CARGO_TARGET_{env_key}_LINKER"] = str(clang)
        env[f"CARGO_TARGET_{env_key}_AR"] = str(ar)

        run_checked(
            [
                "cargo",
                "build",
                "--locked",
                "--release",
                "--manifest-path",
                str(FFI_MANIFEST),
                "--target",
                rust_target,
                "--lib",
                "--target-dir",
                str(target_dir),
                "-j",
                str(jobs),
            ],
            env=env,
        )
        static_lib = target_dir / rust_target / "release" / "libhawdb_ffi.a"
        if not static_lib.is_file():
            raise SystemExit(f"missing static archive for {abi}: {static_lib}")

        abi_dir = JNI_LIBS_DIR / abi
        abi_dir.mkdir(parents=True, exist_ok=True)
        output_so = abi_dir / "libhawdb_android.so"
        run_checked(android_link_command(clang, static_lib, output_so))
        run_checked([str(strip), "--strip-unneeded", str(output_so)])

        report = verify_android_so(
            abi=abi,
            requires_16k=requires_16k,
            dynamic_section=run_capture([str(readelf), "-d", str(output_so)]),
            dynamic_symbols=run_capture([str(objdump), "-T", str(output_so)]),
            program_headers=run_capture([str(readelf), "-lW", str(output_so)]),
            exported_symbols=run_capture([str(nm), "-D", "--defined-only", str(output_so)]),
        )
        report["rust_target"] = rust_target
        report["size_bytes"] = output_so.stat().st_size
        report["sha256"] = sha256(output_so)
        slice_reports[abi] = report

    write_local_properties(sdk)
    aar_dest = package_dir / "hawdb-android.aar"
    if not skip_gradle:
        env = os.environ.copy()
        env["JAVA_HOME"] = str(java_home)
        env["ANDROID_HOME"] = str(sdk)
        env["ANDROID_NDK_ROOT"] = str(ndk)
        env.setdefault("GRADLE_OPTS", "-Dorg.gradle.daemon=false -Xmx3g")
        run_checked(
            [str(gradle), "-p", str(ANDROID_DIR), "--no-daemon", "assembleRelease"],
            env=env,
        )
        built_aar = ANDROID_DIR / "build" / "outputs" / "aar" / "hawdb-android-release.aar"
        if not built_aar.is_file():
            raise SystemExit(f"expected AAR not produced: {built_aar}")
        shutil.copyfile(built_aar, aar_dest)

    revision = run_capture(["git", "rev-parse", "HEAD"]).strip()
    manifest = {
        "name": "hawdb-android",
        "version": ffi_version(),
        "engine_revision": revision,
        "min_sdk": api,
        "ndk_version": ndk.name,
        "header_sha256": sha256(FFI_HEADER),
        "abis": slice_reports,
    }
    if not skip_gradle and aar_dest.is_file():
        manifest["aar"] = {
            "file": aar_dest.name,
            "size_bytes": aar_dest.stat().st_size,
            "sha256": sha256(aar_dest),
        }
    manifest_path = package_dir / "manifest.json"
    manifest_path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return aar_dest if aar_dest.is_file() else manifest_path


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--sdk", help="Android SDK path")
    parser.add_argument("--ndk", help="Android NDK path")
    parser.add_argument("--java-home", help="JDK path containing include/jni.h")
    parser.add_argument("--gradle", help="Gradle executable path")
    parser.add_argument("--api", type=int, default=DEFAULT_API)
    parser.add_argument("--jobs", type=int, default=4)
    parser.add_argument("--abi", action="append", choices=sorted(ABIS), help="Subset of ABIs to build")
    parser.add_argument("--host-jni-only", action="store_true", help="Build only the host JVM JNI library")
    parser.add_argument("--skip-gradle", action="store_true", help="Build and validate .so slices without Gradle AAR")
    return parser.parse_args(argv)


def main(argv: list[str]) -> int:
    args = parse_args(argv)
    java_home = resolve_java_home(args.java_home)
    if args.host_jni_only:
        output = build_host_jni(java_home=java_home, jobs=args.jobs)
        print(output)
        return 0
    sdk = resolve_sdk(args.sdk)
    ndk = resolve_ndk(args.ndk, sdk)
    gradle = resolve_gradle(args.gradle) if not args.skip_gradle else Path()
    abis = args.abi or list(ABIS)
    output = build_android_aar(
        sdk=sdk,
        ndk=ndk,
        java_home=java_home,
        gradle=gradle,
        abis=abis,
        api=args.api,
        jobs=args.jobs,
        skip_gradle=args.skip_gradle,
    )
    print(output)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
