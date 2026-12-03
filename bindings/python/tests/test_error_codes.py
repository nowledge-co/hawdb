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

"""Engine errors carry the stable `code` and `retryable` attributes."""

import pytest

import hawdb
from hawdb import exceptions


def test_parse_error_carries_code_and_is_not_retryable():
    db = hawdb.Database()
    with pytest.raises(exceptions.ParseError) as raised:
        db.execute("THIS IS NOT CYPHER")
    assert raised.value.code == "parse"
    assert raised.value.retryable is False


def test_every_engine_error_carries_code_and_retryable(tmp_path):
    path = tmp_path / "db"
    hawdb.Database(str(path)).close()
    db = hawdb.Database(str(path), read_only=True)
    with pytest.raises(exceptions.Error) as raised:
        db.execute("CREATE (:A {x: 1})")
    assert isinstance(raised.value.code, str) and raised.value.code
    assert raised.value.retryable is False


def test_engine_code_does_not_replace_an_arm_specific_code():
    # Admission refusals keep their reason in `code`; covered by the Rust
    # unit test runtime_admission_refusal_is_a_retryable_execution_error_with_its_code.
    # Here: a parse error has no arm-specific code and gets the engine code.
    db = hawdb.Database()
    with pytest.raises(exceptions.Error) as raised:
        db.execute("MATCH (")
    assert raised.value.code == "parse"
