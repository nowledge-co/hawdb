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

"""Storage upgrade policy, status, and restore tests (#2008)."""

from pathlib import Path

import pytest

import hawdb


def test_upgrade_status_missing_and_current(tmp_path: Path):
    absent = tmp_path / "absent"
    status = hawdb.upgrade_status(absent)
    assert status == {
        "layout": "missing",
        "manifest_revision": None,
        "compatibility": {"status": "current"},
        "requires_upgrade": False,
        "branches": [],
        "latest_backup": None,
    }
    assert not absent.exists()

    db_path = tmp_path / "db"
    with hawdb.open(db_path, storage_upgrade_policy="refuse") as db:
        db.execute("CREATE (:Note {id: 1})")
    current = hawdb.upgrade_status(db_path)
    assert current["layout"] == "branch_project"
    assert current["compatibility"] == {"status": "current"}
    assert current["requires_upgrade"] is False
    assert current["latest_backup"] is None


def test_storage_upgrade_policy_validation(tmp_path: Path):
    db_path = tmp_path / "db"
    backup_dir = tmp_path / "backups"

    with pytest.raises(ValueError):
        hawdb.open(db_path, storage_upgrade_policy="invalid")
    with pytest.raises(ValueError):
        hawdb.open(db_path, storage_upgrade_policy="backup_then_upgrade")
    with pytest.raises(ValueError):
        hawdb.open(
            db_path,
            storage_upgrade_policy="backup_then_upgrade",
            upgrade_backup_dir="",
        )
    with pytest.raises(ValueError):
        hawdb.open(
            db_path,
            storage_upgrade_policy="refuse",
            upgrade_backup_dir=backup_dir,
        )
    with pytest.raises(ValueError):
        hawdb.open(storage_upgrade_policy="refuse")

    with hawdb.open(
        db_path,
        storage_upgrade_policy="backup_then_upgrade",
        upgrade_backup_dir=backup_dir,
    ) as db:
        db.execute("CREATE (:Note {id: 2})")

    with pytest.raises(ValueError):
        hawdb.upgrade_status("")
    with pytest.raises(ValueError):
        hawdb.upgrade_status(db_path, "")
    with pytest.raises(ValueError):
        hawdb.restore_upgrade_backup("", tmp_path / "dst")
    with pytest.raises(ValueError):
        hawdb.restore_upgrade_backup(tmp_path / "src", "")
