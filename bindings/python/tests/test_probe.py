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

"""File-only storage version probe tests (`hawdb.probe_storage`, #2004)."""

from pathlib import Path

import pytest

import hawdb
from hawdb import exceptions


def _snapshot_tree(root: Path) -> dict[str, tuple[bool, int, int]]:
    snap: dict[str, tuple[bool, int, int]] = {}
    root_stat = root.stat()
    snap["."] = (True, 0, root_stat.st_mtime_ns)
    for path in sorted(root.rglob("*")):
        st = path.lstat()
        rel = path.relative_to(root).as_posix()
        snap[rel] = (path.is_dir(), st.st_size, st.st_mtime_ns)
    return snap


def test_probe_storage_missing_and_empty_directory(tmp_path: Path):
    absent = tmp_path / "absent"
    report = hawdb.probe_storage(absent)
    assert report == {
        "layout": "missing",
        "manifest_revision": None,
        "compatibility": {"status": "current"},
        "branches": [],
    }
    assert not absent.exists()

    empty = tmp_path / "empty"
    empty.mkdir()
    before = _snapshot_tree(empty)
    assert hawdb.probe_storage(empty) == report
    assert _snapshot_tree(empty) == before


def test_probe_storage_succeeds_while_writer_is_open_and_leaves_tree_unchanged(
    tmp_path: Path,
):
    db_path = tmp_path / "project"
    db = hawdb.open(db_path)
    try:
        db.execute("CREATE (:Note {id: 1, body: 'live'})")
        db.checkpoint()
        before = _snapshot_tree(db_path)

        report = hawdb.probe_storage(db_path)
        assert _snapshot_tree(db_path) == before
        assert report["layout"] == "branch_project"
        assert report["manifest_revision"] == 3
        assert report["compatibility"] == {"status": "current"}
        assert len(report["branches"]) == 1
        main = report["branches"][0]
        assert main["name"] == "main"
        assert main["is_main"] is True
        assert main["manifest_revision"] == 3
        assert main["compatibility"] == {"status": "current"}
        assert isinstance(main["id"], str) and len(main["id"]) == 36
    finally:
        db.close()


def test_probe_storage_corrupt_object_raises_integrity_error_without_writing(
    tmp_path: Path,
):
    db_path = tmp_path / "damaged"
    db = hawdb.open(db_path)
    try:
        db.execute("CREATE (:Note {id: 1})")
        db.checkpoint()
    finally:
        db.close()

    manifest_dir = db_path / "branches" / "objects" / "objects" / "durable-manifest"
    objects = list(manifest_dir.iterdir())
    assert objects
    for obj in objects:
        data = obj.read_bytes()
        obj.write_bytes(data[: len(data) // 2])

    before = _snapshot_tree(db_path)
    with pytest.raises(exceptions.IntegrityError) as exc_info:
        hawdb.probe_storage(db_path)
    assert exc_info.value.code == "storage_integrity"
    assert _snapshot_tree(db_path) == before


def test_probe_storage_rejects_empty_path_and_plain_file(tmp_path: Path):
    with pytest.raises(ValueError):
        hawdb.probe_storage("")

    plain = tmp_path / "file.txt"
    plain.write_text("not a db", encoding="utf-8")
    with pytest.raises(exceptions.IntegrityError):
        hawdb.probe_storage(plain)
