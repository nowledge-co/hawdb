// Copyright 2026 Nowledge
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package hawdb_test

import (
	"path/filepath"
	"testing"

	"github.com/nowledge-co/hawdb/bindings/go"
)

// Keep this literal positional so adding a field breaks the consumer fixture.
func TestLegacyOpenOptions(t *testing.T) {
	var open func(string, ...*hawdb.OpenOptions) (*hawdb.DB, error) = hawdb.Open
	db, err := open(filepath.Join(t.TempDir(), "legacy"), &hawdb.OpenOptions{false, true})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
}
