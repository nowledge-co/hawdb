#!/usr/bin/env python3
# Copyright 2026 Nowledge
# SPDX-License-Identifier: Apache-2.0

"""Package, verify, and preview the built HawDB browser WASM playground.

The packager reads a built ``examples/wasm-playground`` directory (including
``pkg/wasm_playground.js`` and ``pkg/wasm_playground_bg.wasm``) and writes a
fresh, content-addressed static release directory:

- ``index.html`` (served with ``Cache-Control: no-cache``) pointing at
  ``./releases/<build-hash>/app.js``
- ``releases/<build-hash>/*`` (served with
  ``Cache-Control: public, max-age=31536000, immutable``)
- Deterministic ``.gz`` (level 6, mtime=0) and optional ``.br`` (quality 5)
  precompressed files alongside each served asset
- ``manifest.json`` recording SHA-256, byte length, MIME type, cache policy,
  and encoding-specific ETag for every representation

The preview server validates every hash in ``manifest.json`` before listening,
serves only listed assets, and negotiates ``Accept-Encoding``, ``HEAD``, and
conditional ``If-None-Match`` requests.
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import os
import posixpath
import shutil
import subprocess
import sys
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import urlsplit

SCHEMA_VERSION = 1

REQUIRED_STATIC_FILES = (
    "app.js",
    "client.js",
    "opfs-session.js",
    "opfs-storage.js",
    "smoke.js",
    "storage-cleanup-worker.js",
    "wasm-loader.js",
    "worker.js",
    "worker-runtime.js",
)

REQUIRED_PKG_FILES = (
    "pkg/wasm_playground.js",
    "pkg/wasm_playground_bg.wasm",
)

INDEX_ENTRY_SCRIPT = '<script type="module" src="./app.js"></script>'

CONTENT_TYPES = {
    ".html": "text/html; charset=utf-8",
    ".js": "text/javascript; charset=utf-8",
    ".mjs": "text/javascript; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".wasm": "application/wasm",
    ".json": "application/json; charset=utf-8",
}

CACHE_NO_CACHE = "no-cache"
CACHE_IMMUTABLE = "public, max-age=31536000, immutable"


class PackagingError(RuntimeError):
    """Raised when build inputs, release directories, or manifests are invalid."""


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def content_type_for(rel_path: str) -> str:
    suffix = Path(rel_path).suffix.lower()
    if suffix not in CONTENT_TYPES:
        raise PackagingError(f"Unsupported asset extension for '{rel_path}'.")
    return CONTENT_TYPES[suffix]


def collect_build_inputs(build_dir: Path) -> Tuple[bytes, Dict[str, bytes]]:
    if not build_dir.is_dir():
        raise PackagingError(f"Build directory does not exist: {build_dir}")

    index_path = build_dir / "index.html"
    if not index_path.is_file():
        raise PackagingError(f"Missing required playground entry file: {index_path}")
    index_bytes = index_path.read_bytes()

    versioned: Dict[str, bytes] = {}
    for rel in REQUIRED_STATIC_FILES:
        file_path = build_dir / rel
        if not file_path.is_file():
            raise PackagingError(f"Missing required playground source file: {file_path}")
        versioned[rel] = file_path.read_bytes()

    pkg_dir = build_dir / "pkg"
    if not pkg_dir.is_dir():
        raise PackagingError(
            f"Missing built wasm-bindgen output directory: {pkg_dir}. "
            "Run scripts/build-wasm-playground.sh first."
        )
    for rel in REQUIRED_PKG_FILES:
        file_path = build_dir / rel
        if not file_path.is_file():
            raise PackagingError(
                f"Missing required wasm-bindgen artifact: {file_path}. "
                "Run scripts/build-wasm-playground.sh first."
            )

    for entry in sorted(pkg_dir.iterdir(), key=lambda p: p.name):
        if entry.is_file() and entry.suffix.lower() in (".js", ".mjs", ".wasm"):
            rel = f"pkg/{entry.name}"
            versioned[rel] = entry.read_bytes()

    return index_bytes, versioned


def compute_build_hash(index_bytes: bytes, versioned: Dict[str, bytes]) -> str:
    digest = hashlib.sha256()
    digest.update(b"index.html\0")
    digest.update(str(len(index_bytes)).encode("ascii") + b"\0")
    digest.update(index_bytes)
    for rel in sorted(versioned):
        payload = versioned[rel]
        digest.update(rel.encode("utf-8") + b"\0")
        digest.update(str(len(payload)).encode("ascii") + b"\0")
        digest.update(payload)
    return digest.hexdigest()[:16]


def rewrite_index_html(index_bytes: bytes, release_prefix: str) -> bytes:
    try:
        html = index_bytes.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise PackagingError(f"index.html is not valid UTF-8: {exc}") from exc

    occurrences = html.count(INDEX_ENTRY_SCRIPT)
    if occurrences != 1:
        raise PackagingError(
            f"Expected exactly one {INDEX_ENTRY_SCRIPT!r} tag in index.html, found {occurrences}."
        )
    replacement = f'<script type="module" src="./{release_prefix}/app.js"></script>'
    return html.replace(INDEX_ENTRY_SCRIPT, replacement, 1).encode("utf-8")


def write_asset_representations(
    output_dir: Path,
    disk_rel_path: str,
    raw_bytes: bytes,
    brotli_bin: Optional[str],
) -> Dict[str, Dict[str, Any]]:
    target = output_dir / disk_rel_path
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(raw_bytes)

    identity_sha = sha256_bytes(raw_bytes)
    representations: Dict[str, Dict[str, Any]] = {
        "identity": {
            "path": disk_rel_path,
            "sha256": identity_sha,
            "bytes": len(raw_bytes),
            "etag": f'"{identity_sha[:16]}-identity"',
        }
    }

    gz_bytes = gzip.compress(raw_bytes, compresslevel=6, mtime=0)
    gz_rel = f"{disk_rel_path}.gz"
    (output_dir / gz_rel).write_bytes(gz_bytes)
    gz_sha = sha256_bytes(gz_bytes)
    representations["gzip"] = {
        "path": gz_rel,
        "sha256": gz_sha,
        "bytes": len(gz_bytes),
        "etag": f'"{gz_sha[:16]}-gzip"',
    }

    if brotli_bin is not None:
        br_rel = f"{disk_rel_path}.br"
        br_target = output_dir / br_rel
        completed = subprocess.run(
            [brotli_bin, "-q", "5", "-f", "-o", str(br_target), str(target)],
            check=False,
            capture_output=True,
            text=True,
        )
        if completed.returncode != 0:
            raise PackagingError(
                f"brotli compression failed for '{disk_rel_path}': {completed.stderr.strip()}"
            )
        br_bytes = br_target.read_bytes()
        br_sha = sha256_bytes(br_bytes)
        representations["br"] = {
            "path": br_rel,
            "sha256": br_sha,
            "bytes": len(br_bytes),
            "etag": f'"{br_sha[:16]}-br"',
        }

    return representations


def package_release(
    build_dir: Path,
    output_dir: Path,
    *,
    brotli: bool = False,
) -> Dict[str, Any]:
    if output_dir.exists():
        raise PackagingError(f"Output directory must be new and does not already exist: {output_dir}")

    brotli_bin: Optional[str] = None
    if brotli:
        brotli_bin = shutil.which("brotli")
        if brotli_bin is None:
            raise PackagingError("--brotli requested, but 'brotli' was not found on PATH.")

    index_bytes, versioned = collect_build_inputs(build_dir)
    build_hash = compute_build_hash(index_bytes, versioned)
    release_prefix = f"releases/{build_hash}"
    rewritten_index = rewrite_index_html(index_bytes, release_prefix)

    output_dir.mkdir(parents=True, exist_ok=False)
    try:
        assets: Dict[str, Dict[str, Any]] = {}
        assets["/index.html"] = {
            "content_type": content_type_for("index.html"),
            "cache_control": CACHE_NO_CACHE,
            "representations": write_asset_representations(
                output_dir, "index.html", rewritten_index, brotli_bin
            ),
        }

        for rel in sorted(versioned):
            disk_rel = f"{release_prefix}/{rel}"
            url_path = f"/{disk_rel}"
            assets[url_path] = {
                "content_type": content_type_for(rel),
                "cache_control": CACHE_IMMUTABLE,
                "representations": write_asset_representations(
                    output_dir, disk_rel, versioned[rel], brotli_bin
                ),
            }

        manifest: Dict[str, Any] = {
            "schema_version": SCHEMA_VERSION,
            "build_hash": build_hash,
            "release_prefix": release_prefix,
            "wasm_sha256": sha256_bytes(versioned["pkg/wasm_playground_bg.wasm"]),
            "assets": assets,
        }
        (output_dir / "manifest.json").write_text(
            json.dumps(manifest, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        return manifest
    except Exception:
        shutil.rmtree(output_dir, ignore_errors=True)
        raise


def _resolve_contained_file(release_root: Path, rel_path: str) -> Path:
    if not isinstance(rel_path, str) or not rel_path or rel_path.startswith("/"):
        raise PackagingError(f"Invalid manifest file path: {rel_path!r}")
    normalized = posixpath.normpath(rel_path)
    if normalized in (".", "..") or normalized.startswith("../"):
        raise PackagingError(f"Manifest path escapes release directory: {rel_path!r}")
    candidate = (release_root / normalized).resolve()
    try:
        candidate.relative_to(release_root)
    except ValueError as exc:
        raise PackagingError(f"Manifest path escapes release root via symlink: {rel_path!r}") from exc
    return candidate


def verify_release(release_dir: Path) -> Dict[str, Any]:
    release_root = release_dir.resolve()
    manifest_path = release_root / "manifest.json"
    if not manifest_path.is_file():
        raise PackagingError(f"Missing release manifest: {manifest_path}")
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise PackagingError(f"Could not read manifest.json: {exc}") from exc

    if not isinstance(manifest, dict) or manifest.get("schema_version") != SCHEMA_VERSION:
        raise PackagingError("Unsupported or malformed manifest schema_version.")

    assets = manifest.get("assets")
    if not isinstance(assets, dict) or "/index.html" not in assets:
        raise PackagingError("Manifest is missing required '/index.html' asset entry.")

    for url_path, entry in assets.items():
        if not isinstance(url_path, str) or not url_path.startswith("/"):
            raise PackagingError(f"Invalid manifest URL key: {url_path!r}")
        if not isinstance(entry, dict):
            raise PackagingError(f"Malformed manifest entry for {url_path!r}.")
        reps = entry.get("representations")
        if not isinstance(reps, dict) or "identity" not in reps:
            raise PackagingError(f"Asset {url_path!r} is missing required 'identity' representation.")
        for encoding, rep in reps.items():
            if encoding not in ("identity", "gzip", "br"):
                raise PackagingError(f"Unsupported encoding {encoding!r} for {url_path!r}.")
            if not isinstance(rep, dict):
                raise PackagingError(f"Malformed representation {encoding!r} for {url_path!r}.")
            disk_path = _resolve_contained_file(release_root, rep.get("path"))
            if not disk_path.is_file():
                raise PackagingError(f"Missing packaged asset file: {disk_path}")
            data = disk_path.read_bytes()
            expected_bytes = rep.get("bytes")
            expected_sha = rep.get("sha256")
            if len(data) != expected_bytes:
                raise PackagingError(
                    f"Size mismatch for {rep.get('path')}: expected {expected_bytes}, got {len(data)}."
                )
            actual_sha = sha256_bytes(data)
            if actual_sha != expected_sha:
                raise PackagingError(
                    f"SHA-256 mismatch for {rep.get('path')}: expected {expected_sha}, got {actual_sha}."
                )

    return manifest


def negotiate_encoding(
    accept_encoding: Optional[str], available: Dict[str, Any]
) -> Optional[str]:
    """Select the preferred available encoding honoring RFC 9110 section 12.5.3.

    Returns ``None`` when the client explicitly excludes every available
    representation (for example ``Accept-Encoding: identity;q=0, *;q=0``).
    """
    if accept_encoding is None or not accept_encoding.strip():
        return "identity" if "identity" in available else None

    weights: Dict[str, float] = {}
    for raw_item in accept_encoding.split(","):
        item = raw_item.strip()
        if not item:
            continue
        parts = [part.strip() for part in item.split(";")]
        coding = parts[0].lower()
        q = 1.0
        for param in parts[1:]:
            if param.lower().startswith("q="):
                try:
                    q = float(param[2:].strip())
                except ValueError:
                    q = 0.0
        if q < 0.0:
            q = 0.0
        weights[coding] = q

    wildcard = weights.get("*")
    candidates: List[Tuple[float, int, str]] = []
    # Preference order on equal quality: br > gzip > identity.
    priority = {"br": 3, "gzip": 2, "identity": 1}
    for coding in available:
        if coding in weights:
            q = weights[coding]
        elif wildcard is not None:
            q = wildcard
        elif coding == "identity":
            q = 0.001
        else:
            q = 0.0
        if q > 0.0:
            candidates.append((q, priority.get(coding, 0), coding))

    if not candidates:
        return None
    candidates.sort(reverse=True)
    return candidates[0][2]


def etag_matches(if_none_match: Optional[str], etag: str) -> bool:
    if not if_none_match:
        return False
    for candidate in if_none_match.split(","):
        token = candidate.strip()
        if token == "*":
            return True
        if token.startswith("W/"):
            token = token[2:].strip()
        if token == etag:
            return True
    return False


def create_preview_server(
    release_dir: Path,
    host: str = "127.0.0.1",
    port: int = 0,
) -> Tuple[ThreadingHTTPServer, Dict[str, Any]]:
    release_root = release_dir.resolve()
    manifest = verify_release(release_root)
    assets: Dict[str, Dict[str, Any]] = manifest["assets"]

    class PackagedPlaygroundHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args: Any) -> None:
            if os.environ.get("HAWDB_WASM_PREVIEW_QUIET") == "1":
                return
            super().log_message(format, *args)

        def _serve(self, *, send_body: bool) -> None:
            url_path = urlsplit(self.path).path
            if url_path == "/":
                url_path = "/index.html"
            entry = assets.get(url_path)
            if entry is None:
                body = b"Not Found\n"
                self.send_response(HTTPStatus.NOT_FOUND)
                self.send_header("Content-Type", "text/plain; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                if send_body:
                    self.wfile.write(body)
                return

            reps = entry["representations"]
            encoding = negotiate_encoding(self.headers.get("Accept-Encoding"), reps)
            if encoding is None:
                body = b"Not Acceptable\n"
                self.send_response(HTTPStatus.NOT_ACCEPTABLE)
                self.send_header("Content-Type", "text/plain; charset=utf-8")
                self.send_header("Vary", "Accept-Encoding")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                if send_body:
                    self.wfile.write(body)
                return

            rep = reps[encoding]
            etag = rep["etag"]
            file_path = release_root / rep["path"]

            if etag_matches(self.headers.get("If-None-Match"), etag):
                # RFC 9110 section 8.6: omit Content-Length on 304 rather than
                # sending 0 for a nonempty selected representation.
                self.send_response(HTTPStatus.NOT_MODIFIED)
                self.send_header("Cache-Control", entry["cache_control"])
                self.send_header("ETag", etag)
                self.send_header("Vary", "Accept-Encoding")
                if encoding != "identity":
                    self.send_header("Content-Encoding", encoding)
                self.end_headers()
                return

            payload = file_path.read_bytes()
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", entry["content_type"])
            self.send_header("Cache-Control", entry["cache_control"])
            self.send_header("ETag", etag)
            self.send_header("Vary", "Accept-Encoding")
            if encoding != "identity":
                self.send_header("Content-Encoding", encoding)
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            if send_body:
                self.wfile.write(payload)

        def do_GET(self) -> None:
            self._serve(send_body=True)

        def do_HEAD(self) -> None:
            self._serve(send_body=False)

    server = ThreadingHTTPServer((host, port), PackagedPlaygroundHandler)
    return server, manifest


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Package, verify, and preview the built HawDB browser WASM playground."
    )
    sub = parser.add_subparsers(dest="command", required=True)

    pkg = sub.add_parser("package", help="Package a built playground into a content-addressed release.")
    pkg.add_argument("output_dir", type=Path, help="New output directory for the packaged release.")
    pkg.add_argument(
        "--build-dir",
        type=Path,
        default=Path("examples/wasm-playground"),
        help="Built playground directory containing index.html and pkg/.",
    )
    pkg.add_argument(
        "--brotli",
        action="store_true",
        help="Also generate precompressed .br files using 'brotli' on PATH.",
    )

    ver = sub.add_parser("verify", help="Verify all hashes and sizes recorded in manifest.json.")
    ver.add_argument("release_dir", type=Path, help="Packaged release directory.")

    srv = sub.add_parser("serve", help="Verify and serve a packaged release locally.")
    srv.add_argument("release_dir", type=Path, help="Packaged release directory.")
    srv.add_argument("--host", default="127.0.0.1", help="Bind address (default: 127.0.0.1).")
    srv.add_argument("--port", type=int, default=0, help="Bind port (default: 0 for an ephemeral port).")

    return parser


def main(argv: Optional[List[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        if args.command == "package":
            manifest = package_release(args.build_dir, args.output_dir, brotli=args.brotli)
            print(
                f"Packaged HawDB WASM playground into {args.output_dir} "
                f"(build_hash={manifest['build_hash']}, assets={len(manifest['assets'])})"
            )
            return 0

        if args.command == "verify":
            manifest = verify_release(args.release_dir)
            print(
                f"Verified release {args.release_dir} "
                f"(build_hash={manifest['build_hash']}, assets={len(manifest['assets'])})"
            )
            return 0

        if args.command == "serve":
            server, manifest = create_preview_server(args.release_dir, host=args.host, port=args.port)
            bound_host, bound_port = server.server_address[:2]
            print(
                f"Serving packaged HawDB WASM playground at http://{bound_host}:{bound_port}/ "
                f"(build_hash={manifest['build_hash']})",
                flush=True,
            )
            try:
                server.serve_forever()
            except KeyboardInterrupt:
                pass
            finally:
                server.server_close()
            return 0
    except PackagingError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
