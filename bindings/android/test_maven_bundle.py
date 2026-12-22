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

"""Exercise the release packager independently of Android SDK and Central."""

import hashlib
import io
import json
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
import xml.etree.ElementTree as ET
import zipfile

import maven_bundle


class MavenTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.build = self.root / "target/android/package"
        self.build.mkdir(parents=True)
        android = self.root / "bindings/android"
        source = android / "src/main/kotlin/ai/hawdb"
        source.mkdir(parents=True)
        for name in ["README.md", "build.gradle.kts"]:
            shutil.copy(Path(__file__).with_name(name), android)
        (source / "Database.kt").write_text("package ai.hawdb\nclass Database")
        java = self.root / "Database.java"
        java.write_text("package ai.hawdb; public class Database {}")
        subprocess.run(["javac", "-d", self.root, java], check=True)
        classes = io.BytesIO()
        with zipfile.ZipFile(classes, "w") as jar:
            jar.write(self.root / "ai/hawdb/Database.class", "ai/hawdb/Database.class")
        self.aar = self.build / "hawdb-android.aar"
        with zipfile.ZipFile(self.aar, "w") as aar:
            aar.writestr("classes.jar", classes.getvalue())
            for abi in ["arm64-v8a", "armeabi-v7a", "x86_64"]:
                aar.writestr(f"jni/{abi}/libhawdb_android.so", b"fixture")
        self.write_manifest()

    def write_manifest(self):
        (self.build / "manifest.json").write_text(json.dumps({
            "name": "hawdb-android", "version": "0.54.0", "engine_revision": "abc",
            "aar": {"sha256": hashlib.sha256(self.aar.read_bytes()).hexdigest()},
        }))

    def test_maven_layout(self):
        out = maven_bundle.package(self.root, "v0.54.0", "abc")
        self.assertEqual(out, self.build / "maven/ai/hawdb/hawdb-android/0.54.0")
        pom = ET.parse(out / "hawdb-android-0.54.0.pom")
        self.assertEqual(pom.findtext("{*}packaging"), "aar")
        self.assertEqual(pom.findtext(".//{*}dependency/{*}artifactId"), "kotlin-stdlib")
        self.assertEqual((out / "hawdb-android-0.54.0.aar").read_bytes(), self.aar.read_bytes())
        with zipfile.ZipFile(out / "hawdb-android-0.54.0-sources.jar") as jar:
            self.assertIn("ai/hawdb/Database.kt", jar.namelist())
        with zipfile.ZipFile(out / "hawdb-android-0.54.0-javadoc.jar") as jar:
            self.assertIn(b"ai.hawdb.Database", jar.read("index.html"))

    def test_reject_mismatch(self):
        for tag, rev in [("v0.54.1", "abc"), ("v0.54.0", "xyz")]:
            with self.assertRaises(ValueError):
                maven_bundle.package(self.root, tag, rev)
        with zipfile.ZipFile(self.aar, "a") as aar:
            aar.writestr("jni/x86/libhawdb_android.so", b"extra")
        with self.assertRaisesRegex(ValueError, "hash"):
            maven_bundle.package(self.root, "v0.54.0", "abc")
        self.write_manifest()
        with self.assertRaisesRegex(ValueError, "native"):
            maven_bundle.package(self.root, "v0.54.0", "abc")


if __name__ == "__main__":
    unittest.main()
