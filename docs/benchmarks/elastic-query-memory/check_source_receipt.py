# Copyright 2026 Nowledge
# SPDX-License-Identifier: Apache-2.0
"""Independently verify a freshly built probe before sealing it for measurement."""
import hashlib
import json
from pathlib import Path
import struct
import subprocess
import sys


def source_digest(root):
    paths = subprocess.check_output([
        "git", "ls-files", "--cached", "--others", "--exclude-standard", "-z"
    ], cwd=root).split(b"\0")
    digest = hashlib.sha256()
    for path in sorted(set(paths)):
        if not path or not path.endswith((b".rs", b".toml", b".lock", b".c", b".h")):
            continue
        digest.update(struct.pack("<Q", len(path)))
        digest.update(path)
        try:
            data = (root / path.decode()).read_bytes()
        except FileNotFoundError:
            digest.update(b"\0")
            continue
        digest.update(b"\1")
        digest.update(struct.pack("<Q", len(data)))
        digest.update(data)
    return digest.hexdigest()


def verify(binary, root):
    binary, root = binary.resolve(strict=True), root.resolve(strict=True)
    # Detect source edits across the check rather than accepting a mixed tree.
    expected = source_digest(root)
    revision = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=root, text=True).strip()
    report = json.loads(subprocess.check_output([str(binary), "--build-receipt"], text=True))
    if report != {"revision": revision, "source_sha256": expected, "source_root": str(root)}:
        raise ValueError(f"build receipt does not match requested worktree: {report}")
    if source_digest(root) != expected or subprocess.check_output(
            ["git", "rev-parse", "HEAD"], cwd=root, text=True).strip() != revision:
        raise ValueError("source changed while checking build receipt")
    return {**report, "binary_sha256": hashlib.sha256(binary.read_bytes()).hexdigest()}


if __name__ == "__main__":
    print(json.dumps(verify(Path(sys.argv[1]), Path(sys.argv[2])), indent=2))
