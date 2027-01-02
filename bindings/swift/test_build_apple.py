#!/usr/bin/env python3
# Copyright 2026 Nowledge
# SPDX-License-Identifier: Apache-2.0

"""Portable refusal controls; simulator behavior is owned by Swift Apple CI."""

import importlib.util
import json
from pathlib import Path
import plistlib
import tempfile
import unittest
from unittest.mock import patch
from types import SimpleNamespace

SPEC = importlib.util.spec_from_file_location(
    "build_apple", Path(__file__).with_name("build-apple.py")
)
BUILD = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(BUILD)


class ApplePackagingTests(unittest.TestCase):
    def test_native_dependencies_preserve_libraries_frameworks_and_order(self):
        settings = BUILD.link_settings(
            "note: native-static-libs: -lSystem -liconv -framework Security -lSystem\n"
        )
        self.assertEqual(settings, [
            ("linkedLibrary", "System"), ("linkedLibrary", "iconv"),
            ("linkedFramework", "Security"), ("linkedLibrary", "System"),
        ])

    def test_missing_or_unrepresented_native_dependencies_are_refused(self):
        for output in ["", "native-static-libs: -framework", "native-static-libs: -Wl,-something"]:
            with self.subTest(output=output), self.assertRaises(ValueError):
                BUILD.link_settings(output)

    def test_cached_json_diagnostics_preserve_native_link_settings(self):
        output = json.dumps({"message": "native-static-libs: -lSystem -framework Security"})
        self.assertEqual(BUILD.compiler_link_settings(output), [
            ("linkedLibrary", "System"), ("linkedFramework", "Security"),
        ])
        for refused in ["", json.dumps({"message": "unrelated warning"})]:
            with self.subTest(output=refused), self.assertRaises(ValueError):
                BUILD.compiler_link_settings(refused)

    def test_bazel_cache_hit_reads_declared_diagnostics_not_console(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            work = root / "evidence"
            work.mkdir()
            (root / "libhawdb_ffi.a").write_bytes(b"archive")
            (root / "compile.json").write_text(json.dumps({
                "message": "native-static-libs: -lSystem -liconv",
            }))
            cached = SimpleNamespace(stdout="INFO: cached action\n", check_returncode=lambda: None)
            with patch.object(BUILD, "ROOT", root), \
                 patch.object(BUILD.subprocess, "run", return_value=cached) as compile_run, \
                 patch.object(BUILD, "run", side_effect=[
                     SimpleNamespace(stdout="libhawdb_ffi.a\n"),
                     SimpleNamespace(stdout="compile.json\n"),
                 ]) as query:
                archive, settings = BUILD.build_bazel_slice("aarch64-apple-ios-sim", work)
            self.assertEqual(archive.read_bytes(), b"archive")
            self.assertEqual(settings, [("linkedLibrary", "System"), ("linkedLibrary", "iconv")])
            self.assertIn("--config=release", compile_run.call_args.args[0])
            self.assertIn("--platforms=//bindings/swift:aarch64-apple-ios-sim", compile_run.call_args.args[0])
            self.assertIn("--output_groups=rustc_output", query.call_args.args)
            self.assertTrue((work / "aarch64-apple-ios-sim.rustc.json").is_file())

    def test_ambiguous_empty_or_missing_archive_is_refused(self):
        with tempfile.TemporaryDirectory() as directory, patch.object(BUILD, "ROOT", Path(directory)):
            root = Path(directory)
            (root / "one.a").write_bytes(b"archive")
            (root / "empty.a").touch()
            for output in ["", "missing.a", "empty.a", "one.a\none.a"]:
                with self.subTest(output=output), self.assertRaises(ValueError):
                    BUILD.one_artifact(output, ".a")
            self.assertEqual(BUILD.one_artifact("one.a", ".a"), root / "one.a")
        with self.assertRaises(ValueError):
            BUILD.bazel_options("aarch64-apple-darwin")

    def fixture(self, root):
        libraries = [
            {"LibraryIdentifier": "ios-arm64", "SupportedPlatform": "ios",
             "SupportedArchitectures": ["arm64"]},
            {"LibraryIdentifier": "ios-arm64_x86_64-simulator", "SupportedPlatform": "ios",
             "SupportedPlatformVariant": "simulator",
             "SupportedArchitectures": ["arm64", "x86_64"]},
        ]
        for library in libraries:
            library.update(LibraryPath="libhawdb_ffi.a", HeadersPath="Headers")
            directory = root / library["LibraryIdentifier"]
            (directory / "Headers").mkdir(parents=True)
            (directory / "libhawdb_ffi.a").write_bytes(b"fixture")
            (directory / "Headers/hawdb_ffi.h").write_bytes(
                (BUILD.ROOT / "bindings/ffi/include/hawdb_ffi.h").read_bytes())
        return libraries

    def write_plist(self, root, libraries):
        with (root / "Info.plist").open("wb") as output:
            plistlib.dump({"AvailableLibraries": libraries}, output)

    def test_device_and_both_simulator_architectures_are_required(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            libraries = self.fixture(root)
            self.write_plist(root, libraries)
            BUILD.validate_xcframework(root)
            for refused in [
                libraries[:1],
                [libraries[0], dict(libraries[1], SupportedArchitectures=["arm64"])],
                libraries + [libraries[0]],
            ]:
                self.write_plist(root, refused)
                with self.assertRaises(ValueError):
                    BUILD.validate_xcframework(root)

    def test_missing_archive_and_mismatched_header_are_refused(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            libraries = self.fixture(root)
            self.write_plist(root, libraries)
            archive = root / "ios-arm64/libhawdb_ffi.a"
            archive.write_bytes(b"")
            with self.assertRaises(ValueError):
                BUILD.validate_xcframework(root)
            archive.write_bytes(b"fixture")
            (root / "ios-arm64/Headers/hawdb_ffi.h").write_text("stale header")
            with self.assertRaises(ValueError):
                BUILD.validate_xcframework(root)


if __name__ == "__main__":
    unittest.main()
