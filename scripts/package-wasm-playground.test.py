#!/usr/bin/env python3
# Copyright 2026 Nowledge
# SPDX-License-Identifier: Apache-2.0

"""Regression tests for scripts/package-wasm-playground.py."""

from __future__ import annotations

import gzip
import http.client
import importlib.util
import json
import os
import shutil
import tempfile
import threading
import unittest
from pathlib import Path

SCRIPT_PATH = Path(__file__).resolve().parent / "package-wasm-playground.py"
SPEC = importlib.util.spec_from_file_location("package_wasm_playground", SCRIPT_PATH)
assert SPEC is not None and SPEC.loader is not None
MOD = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MOD)


def make_fixture_build(root: Path) -> Path:
    build_dir = root / "build"
    pkg_dir = build_dir / "pkg"
    pkg_dir.mkdir(parents=True)

    (build_dir / "index.html").write_text(
        '<!doctype html><html><body><script type="module" src="./app.js"></script></body></html>\n',
        encoding="utf-8",
    )
    for name in MOD.REQUIRED_STATIC_FILES:
        (build_dir / name).write_text(f"// {name}\nexport const file = {name!r};\n", encoding="utf-8")
    (pkg_dir / "wasm_playground.js").write_text("export default function init() {}\n", encoding="utf-8")
    # Minimal valid WebAssembly binary header.
    (pkg_dir / "wasm_playground_bg.wasm").write_bytes(b"\x00asm\x01\x00\x00\x00")
    return build_dir


class PackageWasmPlaygroundTests(unittest.TestCase):
    def test_package_verify_and_determinism(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            build_dir = make_fixture_build(root)
            out1 = root / "release-1"
            out2 = root / "release-2"

            m1 = MOD.package_release(build_dir, out1)
            m2 = MOD.package_release(build_dir, out2)

            self.assertEqual(m1["build_hash"], m2["build_hash"])
            self.assertEqual(m1, m2)
            self.assertEqual(MOD.verify_release(out1), m1)

            prefix = f"releases/{m1['build_hash']}"
            rewritten = (out1 / "index.html").read_text(encoding="utf-8")
            self.assertIn(f'<script type="module" src="./{prefix}/app.js"></script>', rewritten)
            self.assertNotIn('src="./app.js"', rewritten)

            # Gzip representation round-trips exactly to the identity bytes.
            wasm_asset = m1["assets"][f"/{prefix}/pkg/wasm_playground_bg.wasm"]
            self.assertEqual(wasm_asset["content_type"], "application/wasm")
            self.assertEqual(wasm_asset["cache_control"], MOD.CACHE_IMMUTABLE)
            gz_path = out1 / wasm_asset["representations"]["gzip"]["path"]
            self.assertEqual(gzip.decompress(gz_path.read_bytes()), b"\x00asm\x01\x00\x00\x00")

            # Existing output directory must be refused.
            with self.assertRaises(MOD.PackagingError):
                MOD.package_release(build_dir, out1)

    def test_verify_detects_tampering_and_path_traversal(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            build_dir = make_fixture_build(root)
            out = root / "release"
            manifest = MOD.package_release(build_dir, out)

            wasm_rep = manifest["assets"][f"/{manifest['release_prefix']}/pkg/wasm_playground_bg.wasm"][
                "representations"
            ]["identity"]
            wasm_file = out / wasm_rep["path"]
            original = wasm_file.read_bytes()
            wasm_file.write_bytes(b"\x00asm\x02\x00\x00\x00")
            with self.assertRaisesRegex(MOD.PackagingError, "SHA-256 mismatch"):
                MOD.verify_release(out)
            wasm_file.write_bytes(original)
            MOD.verify_release(out)

            # Path traversal in manifest.json must be rejected.
            manifest_path = out / "manifest.json"
            bad_manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            bad_manifest["assets"]["/index.html"]["representations"]["identity"]["path"] = "../escape.txt"
            manifest_path.write_text(json.dumps(bad_manifest), encoding="utf-8")
            with self.assertRaisesRegex(MOD.PackagingError, "escapes"):
                MOD.verify_release(out)

    def test_missing_pkg_or_script_tag_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            build_dir = make_fixture_build(root)
            shutil.rmtree(build_dir / "pkg")
            with self.assertRaisesRegex(MOD.PackagingError, "build-wasm-playground.sh"):
                MOD.package_release(build_dir, root / "out-missing-pkg")

            build_dir2 = make_fixture_build(root / "second")
            (build_dir2 / "index.html").write_text("<html><body>no entry</body></html>", encoding="utf-8")
            with self.assertRaisesRegex(MOD.PackagingError, "Expected exactly one"):
                MOD.package_release(build_dir2, root / "out-bad-html")

    def test_preview_server_negotiates_encoding_etag_head_and_blocks_unlisted(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            build_dir = make_fixture_build(root)
            out = root / "release"
            manifest = MOD.package_release(build_dir, out)
            prefix = manifest["release_prefix"]

            prev_quiet = os.environ.get("HAWDB_WASM_PREVIEW_QUIET")
            os.environ["HAWDB_WASM_PREVIEW_QUIET"] = "1"
            server, _ = MOD.create_preview_server(out, host="127.0.0.1", port=0)
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                host, port = server.server_address[:2]
                conn = http.client.HTTPConnection(host, port, timeout=5)
                try:
                    # Root HTML: no-cache + gzip negotiation + encoding-specific ETag.
                    conn.request("GET", "/", headers={"Accept-Encoding": "gzip, br;q=0.5"})
                    resp = conn.getresponse()
                    body = resp.read()
                    self.assertEqual(resp.status, 200)
                    self.assertEqual(resp.getheader("Cache-Control"), MOD.CACHE_NO_CACHE)
                    self.assertEqual(resp.getheader("Content-Encoding"), "gzip")
                    self.assertEqual(resp.getheader("Content-Type"), "text/html; charset=utf-8")
                    self.assertEqual(resp.getheader("Vary"), "Accept-Encoding")
                    gzip_etag = resp.getheader("ETag")
                    assert gzip_etag is not None
                    self.assertTrue(gzip_etag.endswith('-gzip"'))
                    self.assertIn(prefix, gzip.decompress(body).decode("utf-8"))

                    # Conditional GET and HEAD with matching gzip ETag return 304 without Content-Length.
                    for method in ("GET", "HEAD"):
                        conn.request(
                            method,
                            "/",
                            headers={"Accept-Encoding": "gzip", "If-None-Match": gzip_etag},
                        )
                        resp304 = conn.getresponse()
                        self.assertEqual(resp304.read(), b"")
                        self.assertEqual(resp304.status, 304)
                        self.assertIsNone(resp304.getheader("Content-Length"))
                        self.assertEqual(resp304.getheader("ETag"), gzip_etag)
                        self.assertEqual(resp304.getheader("Content-Encoding"), "gzip")
                        self.assertEqual(resp304.getheader("Vary"), "Accept-Encoding")

                    # Identity GET, HEAD, and conditional 304 on WASM asset.
                    wasm_url = f"/{prefix}/pkg/wasm_playground_bg.wasm"
                    conn.request("GET", wasm_url, headers={"Accept-Encoding": "identity"})
                    wasm_resp = conn.getresponse()
                    wasm_body = wasm_resp.read()
                    self.assertEqual(wasm_resp.status, 200)
                    self.assertEqual(wasm_resp.getheader("Content-Type"), "application/wasm")
                    self.assertEqual(wasm_resp.getheader("Cache-Control"), MOD.CACHE_IMMUTABLE)
                    self.assertIsNone(wasm_resp.getheader("Content-Encoding"))
                    self.assertEqual(wasm_body, b"\x00asm\x01\x00\x00\x00")
                    identity_etag = wasm_resp.getheader("ETag")
                    assert identity_etag is not None
                    self.assertTrue(identity_etag.endswith('-identity"'))

                    conn.request("HEAD", wasm_url, headers={"Accept-Encoding": "identity"})
                    id_head = conn.getresponse()
                    self.assertEqual(id_head.read(), b"")
                    self.assertEqual(id_head.status, 200)
                    self.assertIsNone(id_head.getheader("Content-Encoding"))
                    self.assertEqual(int(id_head.getheader("Content-Length") or "0"), len(wasm_body))

                    for method in ("GET", "HEAD"):
                        conn.request(
                            method,
                            wasm_url,
                            headers={"Accept-Encoding": "identity", "If-None-Match": identity_etag},
                        )
                        id_304 = conn.getresponse()
                        self.assertEqual(id_304.read(), b"")
                        self.assertEqual(id_304.status, 304)
                        self.assertIsNone(id_304.getheader("Content-Length"))
                        self.assertIsNone(id_304.getheader("Content-Encoding"))
                        self.assertEqual(id_304.getheader("ETag"), identity_etag)

                    # HEAD with gzip returns headers and compressed Content-Length with empty body.
                    conn.request("HEAD", wasm_url, headers={"Accept-Encoding": "gzip"})
                    head_resp = conn.getresponse()
                    self.assertEqual(head_resp.read(), b"")
                    self.assertEqual(head_resp.status, 200)
                    self.assertEqual(head_resp.getheader("Content-Encoding"), "gzip")
                    self.assertGreater(int(head_resp.getheader("Content-Length") or "0"), 0)

                    # Explicitly excluding every available coding returns 406 on both GET and HEAD.
                    for method in ("GET", "HEAD"):
                        conn.request(
                            method,
                            wasm_url,
                            headers={"Accept-Encoding": "identity;q=0, *;q=0"},
                        )
                        r406 = conn.getresponse()
                        r406_body = r406.read()
                        self.assertEqual(r406.status, 406)
                        self.assertEqual(r406.getheader("Vary"), "Accept-Encoding")
                        self.assertIsNone(r406.getheader("Content-Encoding"))
                        if method == "GET":
                            self.assertGreater(len(r406_body), 0)
                        else:
                            self.assertEqual(r406_body, b"")

                    # Unlisted files (including manifest.json and direct .gz URLs) return 404.
                    for forbidden in ("/manifest.json", f"{wasm_url}.gz", "/../manifest.json"):
                        conn.request("GET", forbidden)
                        r404 = conn.getresponse()
                        r404.read()
                        self.assertEqual(r404.status, 404, f"Expected 404 for {forbidden}")
                finally:
                    conn.close()
            finally:
                server.shutdown()
                server.server_close()
                thread.join(timeout=5)
                if prev_quiet is None:
                    os.environ.pop("HAWDB_WASM_PREVIEW_QUIET", None)
                else:
                    os.environ["HAWDB_WASM_PREVIEW_QUIET"] = prev_quiet

    def test_negotiate_encoding_respects_q_values(self) -> None:
        available = {"identity": {}, "gzip": {}, "br": {}}
        self.assertEqual(MOD.negotiate_encoding(None, available), "identity")
        self.assertEqual(MOD.negotiate_encoding("", available), "identity")
        self.assertEqual(MOD.negotiate_encoding("gzip, br", available), "br")
        self.assertEqual(MOD.negotiate_encoding("br;q=0, gzip;q=0.8", available), "gzip")
        self.assertEqual(MOD.negotiate_encoding("br;q=0, gzip;q=0", available), "identity")
        self.assertEqual(MOD.negotiate_encoding("gzip;q=0.9, br;q=0.4", available), "gzip")
        self.assertEqual(MOD.negotiate_encoding("identity;q=0, gzip", available), "gzip")
        self.assertIsNone(MOD.negotiate_encoding("identity;q=0, *;q=0", available))
        self.assertIsNone(MOD.negotiate_encoding("*;q=0", available))
        self.assertIsNone(MOD.negotiate_encoding("br;q=0, gzip;q=0, identity;q=0", available))

    def test_packages_real_playground_sources(self) -> None:
        repo_root = Path(__file__).resolve().parent.parent
        playground_src = repo_root / "examples" / "wasm-playground"
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            build_dir = root / "playground"
            build_dir.mkdir()
            for name in ("index.html", *MOD.REQUIRED_STATIC_FILES):
                shutil.copy2(playground_src / name, build_dir / name)
            pkg_dir = build_dir / "pkg"
            pkg_dir.mkdir()
            (pkg_dir / "wasm_playground.js").write_text("export default function init() {}\n", encoding="utf-8")
            (pkg_dir / "wasm_playground_bg.wasm").write_bytes(b"\x00asm\x01\x00\x00\x00")

            out = root / "release"
            manifest = MOD.package_release(build_dir, out)
            self.assertEqual(MOD.verify_release(out), manifest)
            self.assertIn(f"/{manifest['release_prefix']}/wasm-loader.js", manifest["assets"])


if __name__ == "__main__":
    unittest.main()
