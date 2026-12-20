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

// Package hawdb is a native Go binding for the HawDB embedded database.
//
// It calls libhawdb_ffi (the C ABI built from bindings/ffi) through purego,
// so it works with CGO_ENABLED=0 and needs no cgo toolchain. The shared
// library can be loaded explicitly with LoadLibrary; the package-level
// Open and Version lazily resolve a process-wide default from the
// HAWDB_LIBRARY environment variable, then the platform filename next to
// the working directory and the executable.
package hawdb

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"time"
	"unsafe"
)

// DB is an open HawDB database.
type DB struct {
	boundaryProfile boundaryProfileState
	lib             *Library
	ptr             unsafe.Pointer
	mu              sync.RWMutex
	closed          bool
}

// Error is the error type returned by this package. Kind carries the
// engine's error kind in snake_case (e.g. "capability_unavailable",
// "admission", "stopped", "storage_permission_denied" for an OS permission
// or read-only-mount refusal (the error JSON adds "reason" and, when known,
// "path"), "storage_writes_fenced" for a write on a handle that fenced its
// writes after a storage failure left its on-disk state uncertain (reads
// continue; close and reopen the database; the error JSON adds "reason"),
// "live_overlay_limit_exceeded" for a commit the bounded relational
// live overlay cannot hold (nothing was written; the error JSON adds a
// "live_overlay_limit" object whose "single_commit" is true when the commit
// must be split and false when a checkpoint that drains the overlay makes
// room), "out_of_core_delta_limit_exceeded" and "wal_limit_exceeded" for a
// write the out-of-core delta or the WAL byte limit refused (nothing was
// written; the error JSON adds an "out_of_core_delta_limit" or "wal_limit"
// object with the byte sizes, and "retryable" is true when a checkpoint makes
// room for the same write),
// "search_projection_mismatch" for a search
// projection that must be rebuilt from the graph,
// "search_projection_rebuild_refused" for a rebuild that installed nothing,
// "search_projection_rebuild_required" for an out-of-core search projection
// that must be rebuilt from the graph (its manifest reached the manifest
// limit; not storage corruption, nothing was published), or
// "search_projection_epoch_advance_refused" for a metadata-only epoch advance
// that published nothing, "search_projection_prefix_behind_source" for a
// bounded catch-up prefix that ends before the source head, or
// "search_projection_batch_budget_exceeded" for a catch-up batch larger than
// its per-batch limit; neither catch-up refusal published anything or is a
// storage failure; "search_production_qualification_graph_epoch_mismatch"
// and "search_production_qualification_refused" for a qualified out-of-core
// search open whose production qualification is stale or does not qualify
// the projection, which is not a storage failure: qualify again and reopen;
// "system_schema_upgrade_required" for a read-only open of a database with
// pending system-schema migrations, which is not a storage failure: open it
// writable to upgrade);
// "invalid_argument" marks a caller-side contract violation and "panic" a
// contained Rust panic.
type Error struct {
	Kind    string
	Message string
}

func (e *Error) Error() string {
	if e.Kind == "" {
		return e.Message
	}
	return e.Kind + ": " + e.Message
}

// OpenOptions controls how a database is opened.
type OpenOptions struct {
	// ReadOnly opens an existing database without permitting writes.
	ReadOnly bool
	// ReleaseMappedPagesAfterSearch opts into advisory release (MADV_DONTNEED on
	// Unix) of clean resident pages mapped from immutable read-only vector
	// artifacts after each vector search completes.
	ReleaseMappedPagesAfterSearch bool
}

// DeploymentOptions extends OpenOptions without changing its positional literals.
type DeploymentOptions struct {
	OpenOptions
	// DeploymentProfile selects "shared_host" (default) or "mobile_embedded".
	DeploymentProfile string
	// NamespaceDurabilityAnchor stops ancestor directory synchronization at this
	// existing directory (for example an app sandbox root).
	NamespaceDurabilityAnchor string
}

// Result is one materialized statement result: Columns in declaration
// order, and Rows as positional values aligned with Columns.
type Result struct {
	Columns []string
	Rows    [][]any
	// Counters are the write operations the statement executed; nil when
	// the loaded library predates write counters, never a substituted zero.
	Counters *QueryCounters
}

// QueryCounters reports how many write operations one Cypher statement
// executed, in the spirit of Neo4j's SummaryCounters.
//
// The counters count write operations executed, not data changed:
// SET n.p = v counts 1 in PropertiesSet even when n.p already equals v. A
// read, a pattern that matches nothing, every SQL statement and a
// transaction commit report all zeros, but PropertiesSet == 0 does not
// imply that nothing matched. LabelsRemoved, IndexesRemoved and
// ConstraintsRemoved stay 0 until the Cypher dialect parses REMOVE and DROP.
type QueryCounters struct {
	NodesCreated         uint64 `json:"nodes_created"`
	NodesDeleted         uint64 `json:"nodes_deleted"`
	RelationshipsCreated uint64 `json:"relationships_created"`
	RelationshipsDeleted uint64 `json:"relationships_deleted"`
	PropertiesSet        uint64 `json:"properties_set"`
	LabelsAdded          uint64 `json:"labels_added"`
	LabelsRemoved        uint64 `json:"labels_removed"`
	IndexesAdded         uint64 `json:"indexes_added"`
	IndexesRemoved       uint64 `json:"indexes_removed"`
	ConstraintsAdded     uint64 `json:"constraints_added"`
	ConstraintsRemoved   uint64 `json:"constraints_removed"`
}

// ContainsUpdates reports whether the statement executed any write counted
// here.
func (c QueryCounters) ContainsUpdates() bool {
	return c != QueryCounters{}
}

// Dicts returns the rows as maps keyed by column name.
func (r *Result) Dicts() []map[string]any {
	out := make([]map[string]any, len(r.Rows))
	for i, row := range r.Rows {
		m := make(map[string]any, len(r.Columns))
		for j, column := range r.Columns {
			if j < len(row) {
				m[column] = row[j]
			}
		}
		out[i] = m
	}
	return out
}

// OpenInMemory opens an independent in-memory database on the default library.
func OpenInMemory() (*DB, error) {
	lib, err := defaultLibrary()
	if err != nil {
		return nil, err
	}
	return lib.OpenInMemory()
}

// OpenInMemory uses the engine's normal in-memory configuration. Older shared
// libraries report an unavailable capability; they never substitute a file.
func (lib *Library) OpenInMemory() (*DB, error) {
	if lib.openMemory == nil {
		return nil, &Error{Kind: "capability_unavailable", Message: "hawdb_open_in_memory is unavailable"}
	}
	var errBuf ffiBuffer
	ptr := lib.openMemory(&errBuf)
	if ptr == nil {
		if err := lib.takeErr(&errBuf); err != nil {
			return nil, err
		}
		return nil, errors.New("hawdb: in-memory open failed")
	}
	db := &DB{lib: lib, ptr: ptr}
	runtime.SetFinalizer(db, (*DB).Close)
	return db, nil
}

// Open opens a HawDB database at path on the default library, creating it
// if needed. Pass an OpenOptions to override defaults, e.g.
// Open(path, &OpenOptions{ReadOnly: true}).
func Open(path string, opts ...*OpenOptions) (*DB, error) {
	lib, err := defaultLibrary()
	if err != nil {
		return nil, err
	}
	return lib.Open(path, opts...)
}

// OpenReadOnly opens an existing database on the default library without
// permitting writes.
func OpenReadOnly(path string) (*DB, error) {
	return Open(path, &OpenOptions{ReadOnly: true})
}

// OpenWithDeployment opens a database with host-specific settings on the default library.
func OpenWithDeployment(path string, opts DeploymentOptions) (*DB, error) {
	lib, err := defaultLibrary()
	if err != nil {
		return nil, err
	}
	return lib.OpenWithDeployment(path, opts)
}

// Open opens a HawDB database at path on this library.
func (lib *Library) Open(path string, opts ...*OpenOptions) (*DB, error) {
	if len(opts) == 0 || opts[0] == nil {
		return lib.openDatabase(path, nil)
	}
	return lib.openDatabase(path, &DeploymentOptions{OpenOptions: *opts[0]})
}

// OpenWithDeployment opens a database with host-specific settings on this library.
func (lib *Library) OpenWithDeployment(path string, opts DeploymentOptions) (*DB, error) {
	return lib.openDatabase(path, &opts)
}

func (lib *Library) openDatabase(path string, opts *DeploymentOptions) (*DB, error) {
	var optionsJSON string
	if opts != nil {
		payload := map[string]any{"read_only": opts.ReadOnly}
		if opts.ReleaseMappedPagesAfterSearch {
			payload["release_mapped_pages_after_search"] = true
		}
		if opts.DeploymentProfile != "" {
			payload["deployment_profile"] = opts.DeploymentProfile
		}
		if opts.NamespaceDurabilityAnchor != "" {
			payload["namespace_durability_anchor"] = opts.NamespaceDurabilityAnchor
		}
		data, err := json.Marshal(payload)
		if err != nil {
			return nil, err
		}
		optionsJSON = string(data)
	}
	var errBuf ffiBuffer
	pathPtr, pathLen := strArg(path)
	optionsPtr, optionsLen := strArg(optionsJSON)
	ptr := lib.open(pathPtr, pathLen, optionsPtr, optionsLen, &errBuf)
	if ptr == nil {
		if err := lib.takeErr(&errBuf); err != nil {
			return nil, err
		}
		return nil, errors.New("hawdb: open failed")
	}
	db := &DB{lib: lib, ptr: ptr}
	// Safety net for callers that forget Close; Close is idempotent.
	runtime.SetFinalizer(db, (*DB).Close)
	return db, nil
}

// OpenReadOnly opens an existing database on this library without
// permitting writes.
func (lib *Library) OpenReadOnly(path string) (*DB, error) {
	return lib.Open(path, &OpenOptions{ReadOnly: true})
}

// Query runs one Cypher statement. params maps $name parameters to values;
// supported types are nil, bool, integers, floats, string, []byte (stored
// as binary), []any and map[string]any.
func (db *DB) Query(cypher string, params map[string]any) (*Result, error) {
	return db.query(false, cypher, params)
}

// QuerySQL runs one SQL statement with positional parameters.
func (db *DB) QuerySQL(sql string, params ...any) (*Result, error) {
	return db.query(true, sql, params)
}

// Exec runs a statement that returns no interesting rows (CREATE, MERGE,
// SET, DDL), like database/sql's Exec.
func (db *DB) Exec(cypher string, params map[string]any) error {
	_, err := db.Query(cypher, params)
	return err
}

func (db *DB) query(sql bool, text string, params any) (*Result, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return nil, &Error{Message: "hawdb: database is closed"}
	}
	var parameterStarted time.Time
	if boundaryProfiling {
		parameterStarted = time.Now()
	}
	var paramsJSON string
	if params != nil {
		data, err := json.Marshal(prepareValue(params))
		if err != nil {
			if boundaryProfiling {
				db.boundaryProfile.recordParameter(parameterStarted)
			}
			return nil, fmt.Errorf("hawdb: cannot marshal parameters: %w", err)
		}
		// A nil map or slice marshals to "null", not an object or array:
		// treat it as no parameters at all.
		if string(data) != "null" {
			paramsJSON = string(data)
		}
	}
	textPtr, textLen := strArg(text)
	paramsPtr, paramsLen := strArg(paramsJSON)
	var ffiStarted time.Time
	if boundaryProfiling {
		db.boundaryProfile.recordParameter(parameterStarted)
		ffiStarted = time.Now()
	}
	var resultBuf, errBuf ffiBuffer
	var ok bool
	if sql {
		ok = db.lib.querySQL(db.ptr, textPtr, textLen, paramsPtr, paramsLen, &resultBuf, &errBuf)
	} else {
		ok = db.lib.query(db.ptr, textPtr, textLen, paramsPtr, paramsLen, &resultBuf, &errBuf)
	}
	var resultStarted time.Time
	if boundaryProfiling {
		db.boundaryProfile.recordFFI(ffiStarted)
		resultStarted = time.Now()
	}
	if !ok {
		err := db.lib.takeErr(&errBuf)
		if boundaryProfiling {
			db.boundaryProfile.recordResult(resultStarted)
		}
		if err != nil {
			return nil, err
		}
		return nil, errors.New("hawdb: query failed")
	}
	var result Result
	decoder := json.NewDecoder(bytes.NewReader(db.lib.takeBytes(&resultBuf)))
	decoder.UseNumber()
	if err := decoder.Decode(&result); err != nil {
		if boundaryProfiling {
			db.boundaryProfile.recordResult(resultStarted)
		}
		return nil, fmt.Errorf("hawdb: malformed result JSON: %w", err)
	}
	for _, row := range result.Rows {
		for i, value := range row {
			row[i] = normalizeValue(value)
		}
	}
	if boundaryProfiling {
		db.boundaryProfile.recordResult(resultStarted)
	}
	return &result, nil
}

// UUID is a HawDB uuid value for parameters and results. It is the
// canonical hyphenated text form; the FFI boundary carries it as the
// tagged object {"$uuid": "<text>"}.
type UUID string

// Temporal values for parameters and results, as canonical ISO 8601 text.
// The FFI boundary carries them as tagged objects such as
// {"$date": "2026-10-30"} or {"$duration": "P1M2DT3.5S"}. Text is kept
// as-is: Go's time.Time has no local-only or month-based duration forms.
type (
	// Date is an openCypher DATE, such as "2026-10-30".
	Date string
	// LocalTime is an openCypher LOCAL TIME, such as "12:30:00".
	LocalTime string
	// LocalDateTime is an openCypher LOCAL DATETIME, such as "2026-10-30T12:30:00".
	LocalDateTime string
	// DateTime is an openCypher ZONED DATETIME with a UTC offset, such as
	// "2026-10-30T12:00:00+02:00".
	DateTime string
	// Duration is an openCypher DURATION, such as "P1M2DT3.5S".
	Duration string
)

// prepareValue rewrites parameter values so types JSON cannot express
// reach the FFI boundary intact: []byte becomes {"$binary": "<base64>"}
// and UUID becomes {"$uuid": "<text>"}; the temporal types become their
// tagged objects. It recurses into lists and maps.
func prepareValue(value any) any {
	switch v := value.(type) {
	case []byte:
		return map[string]any{"$binary": base64.StdEncoding.EncodeToString(v)}
	case UUID:
		return map[string]any{"$uuid": string(v)}
	case Date:
		return map[string]any{"$date": string(v)}
	case LocalTime:
		return map[string]any{"$localtime": string(v)}
	case LocalDateTime:
		return map[string]any{"$localdatetime": string(v)}
	case DateTime:
		return map[string]any{"$datetime": string(v)}
	case Duration:
		return map[string]any{"$duration": string(v)}
	case []any:
		out := make([]any, len(v))
		for i, item := range v {
			out[i] = prepareValue(item)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(v))
		for key, item := range v {
			out[key] = prepareValue(item)
		}
		return out
	default:
		return value
	}
}

// normalizeValue turns json.Number into int64 or float64, decodes the
// {"$binary": "<base64>"} tagged object back into []byte, and recurses
// into lists and maps so callers see plain Go values.
func normalizeValue(value any) any {
	switch v := value.(type) {
	case json.Number:
		if i, err := v.Int64(); err == nil {
			return i
		}
		f, _ := v.Float64()
		return f
	case []any:
		for i, item := range v {
			v[i] = normalizeValue(item)
		}
		return v
	case map[string]any:
		if len(v) == 1 {
			if encoded, ok := v["$binary"].(string); ok {
				if decoded, err := base64.StdEncoding.DecodeString(encoded); err == nil {
					return decoded
				}
			}
			if encoded, ok := v["$uuid"].(string); ok {
				return UUID(encoded)
			}
			if encoded, ok := v["$date"].(string); ok {
				return Date(encoded)
			}
			if encoded, ok := v["$localtime"].(string); ok {
				return LocalTime(encoded)
			}
			if encoded, ok := v["$localdatetime"].(string); ok {
				return LocalDateTime(encoded)
			}
			if encoded, ok := v["$datetime"].(string); ok {
				return DateTime(encoded)
			}
			if encoded, ok := v["$duration"].(string); ok {
				return Duration(encoded)
			}
		}
		for key, item := range v {
			v[key] = normalizeValue(item)
		}
		return v
	default:
		return value
	}
}

// Close releases the database handle. It is safe to call more than once.
func (db *DB) Close() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return nil
	}
	db.closed = true
	db.lib.close(db.ptr)
	db.ptr = nil
	return nil
}

// Version returns the HawDB version string reported by this library.
func (lib *Library) Version() string {
	var out ffiBuffer
	lib.version(&out)
	return string(lib.takeBytes(&out))
}

// Version returns the HawDB version string of the default library, or an
// empty string if it cannot be loaded.
func Version() string {
	lib, err := defaultLibrary()
	if err != nil {
		return ""
	}
	return lib.Version()
}
