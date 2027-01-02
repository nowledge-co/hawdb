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

package hawdb

import (
	"errors"
	"path/filepath"
	"testing"
)

func TestInMemoryIsolationAndClose(t *testing.T) {
	first, err := OpenInMemory()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { first.Close() })
	second, err := OpenInMemory()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { second.Close() })
	if err := first.Exec("CREATE (:Memory {id: 42})", nil); err != nil {
		t.Fatal(err)
	}
	rows, err := second.Query("MATCH (n:Memory) RETURN n.id AS id", nil)
	if err != nil || len(rows.Rows) != 0 {
		t.Fatalf("in-memory databases must be independent: rows=%v err=%v", rows, err)
	}
	first.Close()
	first.Close()
	if _, err := first.Query("RETURN 1", nil); err == nil {
		t.Fatal("closed in-memory database accepted a query")
	}
}

func TestInMemoryUnavailableOnOlderLibrary(t *testing.T) {
	_, err := (&Library{}).OpenInMemory()
	var typed *Error
	if !errors.As(err, &typed) || typed.Kind != "capability_unavailable" {
		t.Fatalf("expected explicit capability error: %v", err)
	}
}

// TestGraph builds a small social graph and answers a friend-of-a-friend
// query — the traversal shape a graph database exists for:
//
//	alice -[:KNOWS]-> bob -[:KNOWS]-> carol -[:KNOWS]-> dave
func TestGraph(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(filepath.Join(dir, "graph"), &OpenOptions{ReleaseMappedPagesAfterSearch: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { db.Close() })

	for _, stmt := range []string{
		"CREATE (:Person {name: 'alice'})",
		"CREATE (:Person {name: 'bob'})",
		"CREATE (:Person {name: 'carol'})",
		"CREATE (:Person {name: 'dave'})",
		`MATCH (a:Person {name: 'alice'}), (b:Person {name: 'bob'}) CREATE (a)-[:KNOWS]->(b)`,
		`MATCH (b:Person {name: 'bob'}), (c:Person {name: 'carol'}) CREATE (b)-[:KNOWS]->(c)`,
		`MATCH (c:Person {name: 'carol'}), (d:Person {name: 'dave'}) CREATE (c)-[:KNOWS]->(d)`,
	} {
		if _, err := db.Query(stmt, nil); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}

	// Friends of alice's friends: two hops out.
	res, err := db.Query(
		`MATCH (:Person {name: 'alice'})-[:KNOWS]->()-[:KNOWS]->(fof) RETURN fof.name AS name`,
		nil,
	)
	if err != nil {
		t.Fatalf("MATCH two-hop: %v", err)
	}
	if len(res.Rows) != 1 {
		t.Fatalf("expected 1 friend-of-friend, got %v", res.Rows)
	}
	if name := res.Dicts()[0]["name"]; name != "carol" {
		t.Fatalf("expected carol, got %v", name)
	}
}

func TestSmoke(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(filepath.Join(dir, "smoke"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { db.Close() })

	if _, err := db.Query(
		"CREATE (n:Person {name: $name, age: $age, avatar: $avatar, uid: $uid})",
		map[string]any{
			"name":   "alice",
			"age":    30,
			"avatar": []byte{0xDE, 0xAD, 0xBE, 0xEF},
			"uid":    UUID("550e8400-e29b-41d4-a716-446655440000"),
		},
	); err != nil {
		t.Fatalf("CREATE: %v", err)
	}

	res, err := db.Query(
		"MATCH (n:Person) RETURN n.name AS name, n.age AS age, n.avatar AS avatar, n.uid AS uid",
		nil,
	)
	if err != nil {
		t.Fatalf("MATCH: %v", err)
	}
	if len(res.Rows) != 1 {
		t.Fatalf("expected 1 row, got %d (columns=%v)", len(res.Rows), res.Columns)
	}
	dicts := res.Dicts()
	if dicts[0]["name"] != "alice" || dicts[0]["age"] != int64(30) {
		t.Fatalf("unexpected row: %v", dicts[0])
	}
	if avatar, ok := dicts[0]["avatar"].([]byte); !ok || len(avatar) != 4 || avatar[0] != 0xDE {
		t.Fatalf("binary round-trip failed: %v", dicts[0]["avatar"])
	}
	if uid, ok := dicts[0]["uid"].(UUID); !ok || uid != "550e8400-e29b-41d4-a716-446655440000" {
		t.Fatalf("uuid round-trip failed: %v", dicts[0]["uid"])
	}
}

func TestTemporalValuesRoundTrip(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(filepath.Join(dir, "temporal"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { db.Close() })

	want := map[string]any{
		"d":   Date("2026-10-30"),
		"t":   LocalTime("12:30:00.000000001"),
		"ldt": LocalDateTime("2026-10-30T12:30:00"),
		"dt":  DateTime("2026-10-30T12:00:00+02:00"),
		"dur": Duration("P1M2DT3.5S"),
	}
	if _, err := db.Query("CREATE (:E {d: $d, t: $t, ldt: $ldt, dt: $dt, dur: $dur})", want); err != nil {
		t.Fatalf("CREATE: %v", err)
	}
	res, err := db.Query(
		"MATCH (e:E) RETURN e.d AS d, e.t AS t, e.ldt AS ldt, e.dt AS dt, e.dur AS dur, e.d.year AS year",
		nil,
	)
	if err != nil {
		t.Fatalf("MATCH: %v", err)
	}
	row := res.Dicts()[0]
	for key, value := range want {
		if row[key] != value {
			t.Fatalf("%s: got %#v, want %#v", key, row[key], value)
		}
	}
	if row["year"] != int64(2026) {
		t.Fatalf("year: got %#v", row["year"])
	}
	if _, err := db.Query("CREATE (:E {d: $d})", map[string]any{"d": Date("2026-02-30")}); err == nil {
		t.Fatalf("invalid date was accepted")
	}
}

func TestShortestPath(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(filepath.Join(dir, "path"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { db.Close() })

	for _, stmt := range []string{
		"CREATE (:Person {id: 'alice', name: 'Alice'})",
		"CREATE (:Person {id: 'bob', name: 'Bob'})",
		"CREATE (:Person {id: 'carol', name: 'Carol'})",
		`MATCH (a:Person {id: 'alice'}), (b:Person {id: 'bob'}) CREATE (a)-[:KNOWS]->(b)`,
		`MATCH (b:Person {id: 'bob'}), (c:Person {id: 'carol'}) CREATE (b)-[:KNOWS]->(c)`,
	} {
		if _, err := db.Query(stmt, nil); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}

	// HawDB's ALL SHORTEST syntax requires endpoint ids in WHERE.
	res, err := db.Query(
		`MATCH p = (a:Person)-[:KNOWS* ALL SHORTEST 1..3]->(b:Person)
		 WHERE a.id = $from AND b.id = $to
		 RETURN length(p) AS hops`,
		map[string]any{"from": "alice", "to": "carol"},
	)
	if err != nil {
		t.Fatalf("shortest path: %v", err)
	}
	dicts := res.Dicts()
	if len(dicts) != 1 || dicts[0]["hops"] != int64(2) {
		t.Fatalf("expected 2 hops, got %v", dicts)
	}
}

func TestSQL(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(filepath.Join(dir, "sql"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { db.Close() })

	res, err := db.QuerySQL("SELECT 1")
	if err != nil {
		t.Fatalf("QuerySQL: %v", err)
	}
	if len(res.Rows) != 1 || len(res.Rows[0]) != 1 {
		t.Fatalf("unexpected result: %+v", res)
	}
}

func TestQueryCounters(t *testing.T) {
	db, err := OpenInMemory()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	counters := func(cypher string) QueryCounters {
		t.Helper()
		res, err := db.Query(cypher, nil)
		if err != nil {
			t.Fatalf("%s: %v", cypher, err)
		}
		if res.Counters == nil {
			t.Fatalf("%s: the library reported no counters", cypher)
		}
		return *res.Counters
	}

	created := counters("CREATE (:A {k: 1, v: 5})-[:R]->(:B)")
	want := QueryCounters{NodesCreated: 2, RelationshipsCreated: 1, LabelsAdded: 2, PropertiesSet: 2}
	if created != want || !created.ContainsUpdates() {
		t.Fatalf("CREATE counters = %+v, want %+v", created, want)
	}
	// A same-value SET still executes, and counts, one property write.
	if got := counters("MATCH (n:A {k: 1}) SET n.v = 5"); got != (QueryCounters{PropertiesSet: 1}) {
		t.Fatalf("same-value SET counters = %+v", got)
	}
	// A pattern that matches nothing and a read report all zeros.
	for _, cypher := range []string{"MATCH (n:A {k: 2}) SET n.v = 5", "MATCH (n:A) RETURN n.v AS v"} {
		if got := counters(cypher); got.ContainsUpdates() {
			t.Fatalf("%s counters = %+v, want zero", cypher, got)
		}
	}
	deleted := counters("MATCH (n:A) DETACH DELETE n")
	if deleted != (QueryCounters{NodesDeleted: 1, RelationshipsDeleted: 1}) {
		t.Fatalf("DETACH DELETE counters = %+v", deleted)
	}
	res, err := db.QuerySQL("SELECT 1")
	if err != nil || res.Counters == nil || res.Counters.ContainsUpdates() {
		t.Fatalf("SQL counters = %+v, err = %v", res, err)
	}
}

func TestErrors(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(filepath.Join(dir, "err"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { db.Close() })

	if _, err := db.Query("NOT VALID CYPHER AT ALL", nil); err == nil {
		t.Fatal("expected error for invalid cypher")
	} else {
		var herr *Error
		if !errors.As(err, &herr) {
			t.Fatalf("expected *hawdb.Error, got %T", err)
		}
		if herr.Message == "" {
			t.Fatal("empty error message")
		}
		if herr.Kind == "" {
			t.Fatal("empty error kind")
		}
	}
	if _, err := db.Query("RETURN 1", map[string]any{"x": func() {}}); err == nil {
		t.Fatal("expected marshal error")
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := db.Query("RETURN 1", nil); err == nil {
		t.Fatal("expected error after Close")
	}
	if Version() == "" {
		t.Fatal("empty version")
	}
}

// TestLoadLibrary exercises the explicit library handle: same dylib,
// registered independently of the package-level default.
func TestLoadLibrary(t *testing.T) {
	path, err := findLibrary()
	if err != nil {
		t.Skipf("no library to load: %v", err)
	}
	lib, err := LoadLibrary(path)
	if err != nil {
		t.Fatalf("LoadLibrary: %v", err)
	}
	if lib.Version() == "" {
		t.Fatal("empty version")
	}
	db, err := lib.Open(filepath.Join(t.TempDir(), "via-lib"))
	if err != nil {
		t.Fatalf("lib.Open: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	if err := db.Exec("CREATE (:Person {name: 'eleanor'})", nil); err != nil {
		t.Fatalf("Exec: %v", err)
	}
	res, err := db.Query("MATCH (n:Person) RETURN n.name AS name", nil)
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if name := res.Dicts()[0]["name"]; name != "eleanor" {
		t.Fatalf("expected eleanor, got %v", name)
	}
}

func TestLoadLibraryMissing(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "libhawdb_ffi_missing.dylib")
	if _, err := LoadLibrary(missing); err == nil {
		t.Fatal("expected error loading a nonexistent library")
	}
}

func TestOpenOptionsProfileAndAnchor(t *testing.T) {
	dir := t.TempDir()
	db, err := OpenWithDeployment(filepath.Join(dir, "anchored"), DeploymentOptions{
		DeploymentProfile:         "mobile_embedded",
		NamespaceDurabilityAnchor: dir,
	})
	if err != nil {
		t.Fatalf("Open with profile and anchor: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	if _, err := db.QuerySQL("CREATE TABLE items (id BIGINT PRIMARY KEY)"); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.QuerySQL("INSERT INTO items (id) VALUES (9)"); err != nil {
		t.Fatalf("INSERT: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := OpenWithDeployment(filepath.Join(dir, "anchored"), DeploymentOptions{
		OpenOptions:               OpenOptions{ReadOnly: true},
		NamespaceDurabilityAnchor: dir,
	})
	if err != nil {
		t.Fatalf("reopen anchored: %v", err)
	}
	defer reopened.Close()
	if _, err := reopened.QuerySQL("INSERT INTO items (id) VALUES (10)"); err == nil {
		t.Fatal("read-only deployment accepted a write")
	}
	res, err := reopened.QuerySQL("SELECT id FROM items")
	if err != nil {
		t.Fatalf("SELECT: %v", err)
	}
	if len(res.Rows) != 1 || res.Rows[0][0] != int64(9) {
		t.Fatalf("unexpected rows: %v", res.Rows)
	}

	if _, err := OpenWithDeployment(filepath.Join(dir, "bad-profile"), DeploymentOptions{DeploymentProfile: "desktop"}); err == nil {
		t.Fatal("expected invalid deployment profile to fail")
	}
}
