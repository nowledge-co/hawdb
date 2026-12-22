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

"""Build Maven files from the release checkout, without any signing credentials."""

import hashlib
import html
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import zipfile

ABIS = {"arm64-v8a", "armeabi-v7a", "x86_64"}
URL = "https://github.com/nowledge-co/hawdb"


def pom(version, kotlin):
    return f"""<project xmlns="http://maven.apache.org/POM/4.0.0">
  <modelVersion>4.0.0</modelVersion>
  <groupId>ai.hawdb</groupId>
  <artifactId>hawdb-android</artifactId>
  <version>{version}</version>
  <packaging>aar</packaging>
  <name>HawDB Android</name>
  <description>Embedded HawDB Kotlin and JNI library for Android API 26+</description>
  <url>https://hawdb.ai</url>
  <licenses><license>
    <name>Apache License, Version 2.0</name>
    <url>https://www.apache.org/licenses/LICENSE-2.0.txt</url>
  </license></licenses>
  <developers><developer>
    <id>nowledge-co</id><name>Nowledge</name><url>{URL}</url>
  </developer></developers>
  <scm>
    <connection>scm:git:{URL}.git</connection>
    <developerConnection>scm:git:ssh://git@github.com/nowledge-co/hawdb.git</developerConnection>
    <url>{URL}</url><tag>v{version}</tag>
  </scm>
  <dependencies><dependency>
    <groupId>org.jetbrains.kotlin</groupId>
    <artifactId>kotlin-stdlib</artifactId>
    <version>{kotlin}</version>
  </dependency></dependencies>
</project>
"""


def package(root, tag, revision):
    android = root / "bindings/android"
    build = root / "target/android/package"
    manifest = json.loads((build / "manifest.json").read_text())
    version = manifest["version"]
    if not re.fullmatch(r"\d+\.\d+\.\d+", version) or tag != f"v{version}":
        raise ValueError("release version mismatch")
    if manifest["engine_revision"] != revision or manifest["name"] != "hawdb-android":
        raise ValueError("unexpected release identity")
    aar = build / "hawdb-android.aar"
    if hashlib.sha256(aar.read_bytes()).hexdigest() != manifest["aar"]["sha256"]:
        raise ValueError("AAR hash mismatch")
    gradle = (android / "build.gradle.kts").read_text()
    kotlin = re.search(r'id\("org.jetbrains.kotlin.android"\) version "(\d+\.\d+\.\d+)"', gradle)
    if not kotlin or 'group = "ai.hawdb"' not in gradle:
        raise ValueError("review Maven metadata for this Gradle configuration")

    with zipfile.ZipFile(aar) as archive, tempfile.TemporaryDirectory() as tmp:
        libs = sorted(n for n in archive.namelist() if n.endswith(".so"))
        if libs != sorted(f"jni/{abi}/libhawdb_android.so" for abi in ABIS):
            raise ValueError("unexpected AAR native libraries")
        classes = archive.extract("classes.jar", tmp)
        with zipfile.ZipFile(classes) as jar:
            names = sorted(n[:-6].replace("/", ".") for n in jar.namelist()
                           if re.fullmatch(r"ai/hawdb/[A-Za-z0-9_]+\.class", n))
        if "ai.hawdb.Database" not in names:
            raise ValueError("missing Android Database class")
        api = subprocess.check_output(
            ["javap", "-public", "-classpath", classes, *names], text=True
        )

    out = build / "maven" / "ai/hawdb/hawdb-android" / version
    out.mkdir(parents=True)
    base = f"hawdb-android-{version}"
    shutil.copyfile(aar, out / f"{base}.aar")
    (out / f"{base}.pom").write_text(pom(version, kotlin[1]))
    sources = android / "src/main/kotlin"
    with zipfile.ZipFile(out / f"{base}-sources.jar", "w") as jar:
        for path in sorted(sources.rglob("*.kt")):
            jar.write(path, path.relative_to(sources))
        if "ai/hawdb/Database.kt" not in jar.namelist():
            raise ValueError("missing Kotlin sources")
    with zipfile.ZipFile(out / f"{base}-javadoc.jar", "w") as jar:
        guide = html.escape((android / "README.md").read_text())
        jar.writestr("index.html", '<!doctype html><meta charset="utf-8">'
                     f"<title>HawDB Android {version}</title><pre>{guide}</pre>"
                     f"<h2>JVM signatures</h2><pre>{html.escape(api)}</pre>")
    return out


if __name__ == "__main__":
    package(Path.cwd(), sys.argv[1], sys.argv[2])
