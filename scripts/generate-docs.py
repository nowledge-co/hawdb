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

"""Generate and verify code-backed reference documentation for the Docusaurus site."""

from __future__ import annotations

import argparse
from collections import defaultdict
import difflib
import json
from pathlib import Path
import re
import sys
import tomllib

FEATURE_DESCRIPTIONS: dict[str, tuple[str, str]] = {
    "full-text-search": (
        "Production",
        "Lexical indexing and BM25 search, gated again by the runtime capability matrix.",
    ),
    "vector-search": (
        "Production",
        "Scalar vector search and bounded 1-bit or 4-bit RaBitQ candidate projections. Final ranking reads canonical raw vectors.",
    ),
    "graph-analytics": (
        "Production",
        "Bounded CSR/CSC graph projection and analytics operators (`project_graph`, `page_rank`, `louvain`).",
    ),
    "background-maintenance": (
        "Production",
        "QoS-admitted background schema, index, projection, and maintenance work.",
    ),
    "nowledge-integration": (
        "Production",
        "Nowledge Mem integration layer (`hawdb-bootstrap`, `hawdb-compat`, `hawdb-fuzz-contracts`, `hawdb-readiness`, `hawdb-route-ownership`), `EmbeddedStore`, canonical snapshots, and CLI binaries. `hawdb-evidence` remains unconditional.",
    ),
    "tokio-runtime": (
        "Production",
        "Owned or borrowed Tokio async adapter. The synchronous facade remains available when disabled.",
    ),
    "acl": (
        "Optional",
        "Access-control types. The host must still supply fresh policy and enable the capability at runtime.",
    ),
    "opentelemetry": (
        "Nightly / Monitoring",
        "Host-injected low-cardinality metrics adapter. HawDB does not install a global provider or open an OTLP endpoint.",
    ),
    "qualification": (
        "Internal / Offline",
        "Offline qualification ingress. Not a serving capability.",
    ),
    "test-zstd": (
        "Test / Dev",
        "Test and developer Zstd fixture. Production hosts must install their own compression backend.",
    ),
    "test-support": (
        "Test / Internal",
        "Internal test and fault-injection hooks for storage and search verification. Not a production capability.",
    ),
    "loom-tests": (
        "Test / Internal",
        "Loom concurrency-model verification tests. Not an application capability.",
    ),
}

LOGICAL_TYPE_NOTES: dict[str, str] = {
    "Any": "Dynamic/untyped slot; accepts any runtime value including `NULL`.",
    "Boolean": "Logical truth value (`true` / `false`).",
    "Int64": "Signed 64-bit integer.",
    "Float64": "IEEE 754 double-precision floating-point number.",
    "Decimal": "Exact fixed-scale decimal (`DECIMAL`/`NUMERIC`).",
    "String": "A bounded application string eligible for value statistics.",
    "Text": "An unbounded UTF-8 payload excluded from value statistics.",
    "Binary": "Arbitrary byte sequence (`BYTEA`).",
    "Uuid": "128-bit universally unique identifier (UUID).",
    "Vector(VectorDimension)": "Fixed-width `Float32` vector with a nonzero declared dimension.",
    "List": "Ordered heterogeneous or homogeneous list value.",
    "Map": "Key-value map with string keys.",
    "Date": "Calendar date without time of day or time zone.",
    "LocalTime": "Time of day without date or time zone.",
    "LocalDateTime": "Calendar date and time of day without time zone.",
    "DateTime": "Timestamp with time zone / instant semantics.",
    "Duration": "Temporal span / interval value.",
}

STRING_FUNCTION_NOTES: dict[str, str] = {
    "Trim": "Removes leading and trailing whitespace from a string.",
    "RegexpReplace": (
        "Replaces regex matches in a string (`regexp_replace(text, pattern, replacement[, flags])`). "
        "Supports first-match (default) or global (`g`), `\\1`..`\\9`, `\\&`, and `\\\\`. "
        "Unsupported flags or escapes fail explicitly; `NULL` propagates."
    ),
    "Substring": (
        "Returns a substring by 0-based Unicode scalar value offset (`substring(text, start[, length])`). "
        "Out-of-bounds `start` or `length = 0` yields `''`; `length` clamps to the end of `text`; "
        "negative `start`/`length` fail explicitly; `NULL` propagates."
    ),
}

STRING_CONST_RE = re.compile(r'Self::(\w+)\s*=>\s*(?:\{\s*)?"([^"]+)"')
ARITY_ARM_RE = re.compile(r"Self::(\w+)\s*=>\s*\(\s*(\d+)\s*,\s*(\d+)\s*\)")
ARITY_WILDCARD_RE = re.compile(r"_\s*=>\s*\(\s*(\d+)\s*,\s*(\d+)\s*\)")
PUB_CONST_RE = re.compile(
    r"((?:^[ \t]*///[^\n]*\n)*)(?:^[ \t]*#\[[^\n]*\]\n)*^[ \t]*pub const (\w+):\s*([^=]+?)\s*=\s*([^;]+);",
    re.MULTILINE,
)
INTRA_DOC_LINK_RE = re.compile(r"\[`([^`]+)`\](?:\([^)]+\))?")


def clean_doc(lines: list[str]) -> str:
    """Normalize Rust `///` doc lines into a single Markdown-safe table paragraph."""
    cleaned = [line.strip() for line in lines]
    text = " ".join(part for part in cleaned if part)
    text = re.sub(r"\s+", " ", text).strip()
    text = INTRA_DOC_LINK_RE.sub(r"`\1`", text)
    return escape_table_cell(text)


def escape_table_cell(text: str) -> str:
    """Escape pipe characters so Markdown tables remain well-formed."""
    return text.replace("|", "\\|")


def extract_brace_block(source: str, open_brace_index: int) -> str:
    """Return the substring inside matching `{ ... }`, excluding outer braces."""
    depth = 0
    in_string = False
    in_line_comment = False
    i = open_brace_index
    length = len(source)
    while i < length:
        ch = source[i]
        nxt = source[i + 1] if i + 1 < length else ""
        if in_line_comment:
            if ch == "\n":
                in_line_comment = False
        elif in_string:
            if ch == "\\":
                i += 1
            elif ch == '"':
                in_string = False
        else:
            if ch == "/" and nxt == "/":
                in_line_comment = True
                i += 1
            elif ch == '"':
                in_string = True
            elif ch == "{":
                depth += 1
            elif ch == "}":
                depth -= 1
                if depth == 0:
                    return source[open_brace_index + 1 : i]
        i += 1
    raise ValueError("unterminated brace block in Rust source")


def parse_struct_fields(source: str, struct_name: str) -> list[tuple[str, str, list[str]]]:
    """Parse `pub` fields and their leading `///` doc comments from a Rust struct."""
    match = re.search(rf"\bpub struct {re.escape(struct_name)}\s*\{{", source)
    if not match:
        raise ValueError(f"struct {struct_name} not found")
    body = extract_brace_block(source, match.end() - 1)
    fields: list[tuple[str, str, list[str]]] = []
    doc_lines: list[str] = []
    pending_field: str | None = None
    pending_type: list[str] = []

    for raw_line in body.splitlines():
        stripped = raw_line.strip()
        if pending_field is not None:
            pending_type.append(stripped.rstrip(",").strip())
            if stripped.endswith(","):
                fields.append((pending_field, " ".join(pending_type).strip(), doc_lines))
                doc_lines = []
                pending_field = None
                pending_type = []
            continue

        if stripped.startswith("///"):
            doc_lines.append(stripped[3:].strip())
        elif stripped.startswith("#[") or not stripped or stripped.startswith("//"):
            continue
        elif stripped.startswith("pub "):
            rest = stripped[4:].strip()
            name, _, type_part = rest.partition(":")
            name = name.strip()
            type_part = type_part.strip()
            if type_part.endswith(","):
                fields.append((name, type_part[:-1].strip(), doc_lines))
                doc_lines = []
            else:
                pending_field = name
                pending_type = [type_part] if type_part else []
        else:
            doc_lines = []

    if pending_field is not None:
        fields.append((pending_field, " ".join(pending_type).strip(), doc_lines))
    return fields


def parse_default_impl(source: str, struct_name: str) -> dict[str, str]:
    """Parse top-level `field: expr` assignments inside `impl Default for <Struct>`."""
    match = re.search(rf"\bimpl Default for {re.escape(struct_name)}\s*\{{", source)
    if not match:
        return {}
    impl_body = extract_brace_block(source, match.end() - 1)
    fn_match = re.search(r"\bfn\s+default\s*\(\s*\)\s*->\s*Self\s*\{", impl_body)
    if not fn_match:
        return {}
    fn_body = extract_brace_block(impl_body, fn_match.end() - 1)
    self_match = re.search(r"\bSelf\s*\{", fn_body)
    if not self_match:
        return {}
    literal = extract_brace_block(fn_body, self_match.end() - 1)

    defaults: dict[str, str] = {}
    depth = 0
    in_string = False
    in_comment = False
    current: list[str] = []
    entries: list[str] = []
    i = 0
    while i < len(literal):
        ch = literal[i]
        nxt = literal[i + 1] if i + 1 < len(literal) else ""
        if in_comment:
            if ch == "\n":
                in_comment = False
                current.append(" ")
        elif in_string:
            current.append(ch)
            if ch == "\\" and i + 1 < len(literal):
                i += 1
                current.append(literal[i])
            elif ch == '"':
                in_string = False
        else:
            if ch == "/" and nxt == "/":
                in_comment = True
                i += 1
            elif ch == '"':
                in_string = True
                current.append(ch)
            elif ch in "([{":
                depth += 1
                current.append(ch)
            elif ch in ")]}":
                depth -= 1
                current.append(ch)
            elif ch == "," and depth == 0:
                entry = "".join(current).strip()
                if entry:
                    entries.append(entry)
                current = []
            else:
                current.append(ch)
        i += 1
    tail = "".join(current).strip()
    if tail:
        entries.append(tail)

    for entry in entries:
        name, sep, expr = entry.partition(":")
        if sep:
            defaults[name.strip()] = re.sub(r"\s+", " ", expr).strip()
    return defaults


def parse_enum_variants(source: str, enum_name: str) -> list[tuple[str, list[str]]]:
    """Parse variants (including multi-line tuple/struct variants) and `///` docs."""
    match = re.search(rf"\bpub enum {re.escape(enum_name)}\s*\{{", source)
    if not match:
        raise ValueError(f"enum {enum_name} not found")
    body = extract_brace_block(source, match.end() - 1)
    variants: list[tuple[str, list[str]]] = []
    doc_lines: list[str] = []
    pending: list[str] = []
    depth = 0

    for raw_line in body.splitlines():
        stripped = raw_line.strip()
        if depth > 0:
            code_part = stripped.split("//", 1)[0].strip()
            if code_part:
                pending.append(code_part)
                depth += code_part.count("{") + code_part.count("(")
                depth -= code_part.count("}") + code_part.count(")")
            if depth <= 0 and (not code_part or code_part.endswith(",") or stripped.endswith(",")):
                variant = re.sub(r"\s+", " ", " ".join(pending)).rstrip(",").strip()
                if variant:
                    variants.append((variant, doc_lines))
                pending = []
                doc_lines = []
                depth = 0
            continue

        if stripped.startswith("///"):
            doc_lines.append(stripped[3:].strip())
        elif stripped.startswith("#[") or not stripped or stripped.startswith("//"):
            continue
        else:
            code_part = stripped.split("//", 1)[0].strip()
            if not code_part:
                continue
            delta = code_part.count("{") + code_part.count("(") - code_part.count("}") - code_part.count(")")
            if delta > 0:
                pending = [code_part]
                depth = delta
            else:
                variant = code_part.rstrip(",").strip()
                if variant:
                    variants.append((variant, doc_lines))
                doc_lines = []

    if pending:
        variant = re.sub(r"\s+", " ", " ".join(pending)).rstrip(",").strip()
        if variant:
            variants.append((variant, doc_lines))
    return variants


def parse_impl_method_body(source: str, type_name: str, method_name: str) -> str:
    """Return the body of `fn <method_name>` inside `impl <type_name> { ... }`."""
    for match in re.finditer(rf"\bimpl\s+{re.escape(type_name)}\s*\{{", source):
        impl_body = extract_brace_block(source, match.end() - 1)
        body = parse_method_body(impl_body, method_name)
        if body:
            return body
    return ""


def parse_method_body(source: str, method_name: str) -> str:
    """Return the body of `pub const fn <method_name>(...) -> ... { ... }`."""
    match = re.search(
        rf"\bpub\s+(?:const\s+)?fn\s+{re.escape(method_name)}\b[^{{]*\{{", source
    )
    if not match:
        return ""
    return extract_brace_block(source, match.end() - 1)


def parse_persistent_format_lock(source: str) -> tuple[int, list[tuple[str, str]]]:
    """Parse `docs/persistent-format.lock` into version and `(path, declaration)` rows."""
    version: int | None = None
    rows: list[tuple[str, str]] = []
    for raw_line in source.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("persistent_format_version "):
            version = int(line.split(maxsplit=1)[1])
            continue
        path, sep, decl = line.partition(" ")
        if sep:
            rows.append((path.strip(), decl.strip()))
    if version is None:
        raise ValueError("persistent_format_version missing from docs/persistent-format.lock")
    return version, rows


def short_type(rust_type: str) -> str:
    """Strip noisy crate prefixes from long Rust types for compact tables."""
    return re.sub(r"\b(?:[a-z_][a-z0-9_]*::)+([A-Z]\w*)", r"\1", rust_type)


def banner(sources: list[str]) -> str:
    joined = ", ".join(f"`{src}`" for src in sources)
    return (
        f"<!-- AUTO-GENERATED by scripts/generate-docs.py from {', '.join(sources)}. Do not edit manually. -->\n\n"
        f"> **Auto-generated reference** from {joined}. "
        "Run `python3 scripts/generate-docs.py --update` after changing the source definitions.\n"
    )


def render_feature_flags(cargo: dict) -> str:
    features: dict[str, list[str]] = cargo["features"]
    defaults = set(features.get("default", []))
    lines = [
        "---",
        "title: Cargo Feature Flags",
        "description: Complete matrix of compile-time Cargo feature flags for the hawdb Rust crate, including default, optional, and test-only capabilities.",
        "sidebar_position: 2",
        "---",
        "",
        "# Cargo Feature Flags",
        "",
        "HawDB uses compile-time Cargo features as a strict upper bound on available capabilities. A capability omitted from the build cannot be re-enabled at runtime and returns `HawDBError::CapabilityUnavailable`.",
        "",
        banner(["Cargo.toml"]),
        "## Feature matrix",
        "",
        "| Feature | Default | Tier | Enables | Summary |",
        "| --- | :---: | --- | --- | --- |",
    ]
    for name in sorted(features):
        if name == "default":
            continue
        tier, summary = FEATURE_DESCRIPTIONS.get(
            name,
            ("Other", "See `Cargo.toml` for details (add an entry to `scripts/generate-docs.py`)."),
        )
        enables = ", ".join(f"`{item}`" for item in features[name]) or "—"
        is_default = "Yes" if name in defaults else "No"
        lines.append(
            f"| `{name}` | {is_default} | {tier} | {escape_table_cell(enables)} | {escape_table_cell(summary)} |"
        )
    lines.extend(
        [
            "",
            "## Production builds",
            "",
            "Avoid `--all-features` for release artifacts because it pulls in `opentelemetry`, `qualification`, `test-support`, `test-zstd`, and `loom-tests`. Select capabilities explicitly instead:",
            "",
            "```bash",
            "# Minimal embedded build (graph, SQL, WAL, transactions, Cypher)",
            "cargo build --locked --release -p hawdb --no-default-features",
            "",
            "# Explicit production allowlist",
            "cargo build --locked --release -p hawdb --no-default-features \\",
            "  --features background-maintenance,full-text-search,graph-analytics,vector-search",
            "```",
            "",
        ]
    )
    return "\n".join(lines)


def render_configuration(config_src: str) -> str:
    db_fields = parse_struct_fields(config_src, "DatabaseConfig")
    db_defaults = parse_default_impl(config_src, "DatabaseConfig")
    session_fields = parse_struct_fields(config_src, "SessionConfig")

    lines = [
        "---",
        "title: Configuration Reference",
        "description: Reference for HawDB DatabaseConfig and SessionConfig Rust options, types, defaults, and resource or durability behavior.",
        "sidebar_position: 1",
        "---",
        "",
        "# Configuration Reference",
        "",
        "`DatabaseConfig` controls durability boundaries, read/write admission budgets, caches, recovery limits, and storage policies for a `Database` instance. Pass it via `Database::open_with_durability_and_config` or `Database::open_with_config`.",
        "",
        banner(["src/api/config.rs"]),
        "## `DatabaseConfig`",
        "",
        f"Total exported fields: **{len(db_fields)}**.",
        "",
        "| Field | Type | Default | Description |",
        "| --- | --- | --- | --- |",
    ]
    for name, rust_type, doc_lines in db_fields:
        default_expr = db_defaults.get(name, "—")
        desc = clean_doc(doc_lines) or "See `src/api/config.rs`."
        lines.append(
            f"| `{name}` | `{escape_table_cell(short_type(rust_type))}` | "
            f"`{escape_table_cell(short_type(default_expr))}` | {desc} |"
        )

    lines.extend(
        [
            "",
            "## `SessionConfig`",
            "",
            "Per-session result policy applied to `Database::sql_session()`. Session ceilings may lower a positive host ceiling, but cannot raise it.",
            "",
            "| Field | Type | Default | Description |",
            "| --- | --- | --- | --- |",
        ]
    )
    for name, rust_type, doc_lines in session_fields:
        desc = clean_doc(doc_lines) or "See `src/api/config.rs`."
        lines.append(
            f"| `{name}` | `{escape_table_cell(short_type(rust_type))}` | `0` | {desc} |"
        )
    lines.append("")
    return "\n".join(lines)


def render_data_types(logical_type_src: str) -> str:
    variants = parse_enum_variants(logical_type_src, "LogicalType")
    numeric = {"Int64", "Float64", "Decimal"}
    utf8 = {"String", "Text"}
    lines = [
        "---",
        "title: Data Types",
        "description: Query-visible LogicalType value types shared across HawDB schemas, planning, Cypher, and SQL execution.",
        "sidebar_position: 3",
        "---",
        "",
        "# Data Types",
        "",
        "`LogicalType` defines the query-visible value types shared by schemas, planning, and execution across Cypher and SQL. Nullability is kept outside the type enum: `NULL` has no runtime type of its own and is accepted by every nullable slot.",
        "",
        banner(["crates/core/src/logical_type.rs"]),
        "## `LogicalType` variants",
        "",
        "| Variant | Numeric | UTF-8 | Description |",
        "| --- | :---: | :---: | --- |",
    ]
    for variant, doc_lines in variants:
        base = variant.split("(", 1)[0]
        doc = clean_doc(doc_lines) if doc_lines else escape_table_cell(LOGICAL_TYPE_NOTES.get(variant, "—"))
        lines.append(
            f"| `{variant}` | {'Yes' if base in numeric else 'No'} | {'Yes' if base in utf8 else 'No'} | {doc} |"
        )
    lines.append("")
    return "\n".join(lines)


def _format_arity(arity: tuple[int, int] | None, fixed: str) -> str:
    if arity is None:
        return fixed
    lo, hi = arity
    return str(lo) if lo == hi else f"{lo}–{hi}"


def _extract_functions(
    source: str,
    enum_name: str,
    fixed_arity: str = "1",
    fallback_notes: dict[str, str] | None = None,
) -> list[tuple[str, str, str]]:
    variants = parse_enum_variants(source, enum_name)
    name_body = parse_method_body(source, "function_name")
    names = dict(STRING_CONST_RE.findall(name_body))
    arity_body = parse_method_body(source, "arity")
    arities = {k: (int(a), int(b)) for k, a, b in ARITY_ARM_RE.findall(arity_body)}
    wildcard = ARITY_WILDCARD_RE.search(arity_body)
    default_arity = (int(wildcard.group(1)), int(wildcard.group(2))) if wildcard else None

    rows: list[tuple[str, str, str]] = []
    for variant, doc_lines in variants:
        fn_name = names.get(variant, variant)
        arity_str = _format_arity(arities.get(variant, default_arity), fixed_arity)
        if doc_lines:
            desc = clean_doc(doc_lines)
        elif fallback_notes and variant in fallback_notes:
            desc = escape_table_cell(fallback_notes[variant])
        else:
            desc = "—"
        rows.append((fn_name, arity_str, desc))
    return rows


def render_functions(root: Path) -> str:
    string_src = (root / "crates/core/src/string_function.rs").read_text(encoding="utf-8")
    numeric_src = (root / "crates/core/src/numeric_function.rs").read_text(encoding="utf-8")
    list_src = (root / "crates/core/src/list_function.rs").read_text(encoding="utf-8")
    conv_src = (root / "crates/core/src/conversion_function.rs").read_text(encoding="utf-8")

    sections = [
        (
            "String functions",
            "crates/core/src/string_function.rs",
            _extract_functions(string_src, "StringFunction", fallback_notes=STRING_FUNCTION_NOTES),
        ),
        (
            "Numeric functions",
            "crates/core/src/numeric_function.rs",
            _extract_functions(numeric_src, "NumericFunction", fixed_arity="1"),
        ),
        (
            "List and string-or-list functions",
            "crates/core/src/list_function.rs",
            _extract_functions(list_src, "ListFunction"),
        ),
        (
            "Type-conversion functions",
            "crates/core/src/conversion_function.rs",
            _extract_functions(conv_src, "ConversionFunction", fixed_arity="1"),
        ),
    ]

    list_consts = [
        (m.group(2), m.group(3).strip(), re.sub(r"\s+", " ", m.group(4)).strip(), m.group(1))
        for m in PUB_CONST_RE.finditer(list_src)
    ]

    lines = [
        "---",
        "title: Built-in Scalar Functions",
        "description: Reference of core shared scalar functions in HawDB (string, numeric, list, and type conversion), their arity, and evaluation limits.",
        "sidebar_position: 4",
        "---",
        "",
        "# Built-in Scalar Functions",
        "",
        "This page lists the core scalar functions registered in `hawdb-core`. Every scalar function propagates `NULL` unless explicitly noted otherwise, and allocations are checked against the active query memory account. For aggregate functions (`count`, `sum`, `min`, `max`, `avg`, `collect`) and graph selectors (`shortestPath`, `allShortestPaths`), see the [Cypher guide](/develop/graph-cypher/).",
        "",
        banner(
            [
                "crates/core/src/string_function.rs",
                "crates/core/src/numeric_function.rs",
                "crates/core/src/list_function.rs",
                "crates/core/src/conversion_function.rs",
            ]
        ),
    ]

    for heading, source_path, rows in sections:
        lines.extend(
            [
                f"## {heading}",
                "",
                f"Source: `{source_path}`.",
                "",
                "| Function | Arity | Semantics |",
                "| --- | :---: | --- |",
            ]
        )
        for fn_name, arity, desc in rows:
            lines.append(f"| `{fn_name}` | {arity} | {desc} |")
        lines.append("")

    if list_consts:
        lines.extend(
            [
                "## List evaluation guardrails",
                "",
                "| Constant | Type | Value | Description |",
                "| --- | --- | --- | --- |",
            ]
        )
        for name, ty, val, raw_doc in list_consts:
            doc_lines = [ln.strip()[3:].strip() for ln in raw_doc.splitlines() if ln.strip().startswith("///")]
            lines.append(f"| `{name}` | `{ty}` | `{val}` | {clean_doc(doc_lines)} |")
        lines.append("")

    return "\n".join(lines)


def render_storage_format(version: int, rows: list[tuple[str, str]]) -> str:
    grouped: dict[str, list[tuple[str, str]]] = defaultdict(list)
    for path, decl in rows:
        parts = Path(path).parts
        group = "/".join(parts[:2]) if len(parts) >= 2 and parts[0] == "crates" else parts[0]
        grouped[group].append((path, decl))

    lines = [
        "---",
        "title: Persistent Storage Format",
        "description: Current HawDB persistent format version and tracked binary codec/magic constants locked in docs/persistent-format.lock.",
        "sidebar_position: 5",
        "---",
        "",
        "# Persistent Storage Format",
        "",
        f"HawDB currently tracks persistent format version **`{version}`**. HawDB guarantees backward compatibility from v0.56.0 for supported public APIs, language bindings, query behavior and stored data. A newer release must read existing data directly or provide a tested, lossless migration. See [Backup and upgrades](/operations/backup-and-upgrade/).",
        "",
        banner(["docs/persistent-format.lock"]),
    ]

    for group in sorted(grouped):
        lines.extend(
            [
                f"## `{group}`",
                "",
                "| Source file | Constant declaration |",
                "| --- | --- |",
            ]
        )
        for path, decl in grouped[group]:
            lines.append(f"| `{path}` | `{escape_table_cell(decl)}` |")
        lines.append("")

    return "\n".join(lines)


def render_query_limits(inventory: dict) -> str:
    reports: list[dict] = inventory.get("reports", [])
    by_class: dict[str, list[dict]] = defaultdict(list)
    for entry in reports:
        by_class[entry["classification"]].append(entry)

    lines = [
        "---",
        "title: Query Limit & Truncation Inventory",
        "description: Reviewed inventory of every truncation-related field and enum in HawDB, classified as semantic, resource_failure, or diagnostic.",
        "sidebar_position: 6",
        "---",
        "",
        "# Query Limit & Truncation Inventory",
        "",
        "HawDB fails closed when a read exceeds an explicit row, payload, or memory budget instead of silently returning a partial answer. Every truncation-related symbol across the checked Rust source roots is reviewed and recorded in `docs/query-limit-reports.json`.",
        "",
        banner(["docs/query-limit-reports.json"]),
        f"- Checked source roots: {', '.join(f'`{r}`' for r in inventory.get('source_roots', []))}",
        f"- Total reviewed declarations: **{len(reports)}**",
        "",
    ]

    order = [
        ("resource_failure", "Resource failure (fail-closed)"),
        ("semantic", "Semantic (caller-selected bounds)"),
        ("diagnostic", "Diagnostic (telemetry and reporting)"),
    ]
    for key, title in order:
        items = by_class.get(key, [])
        if not items:
            continue
        lines.extend(
            [
                f"## {title}",
                "",
                "| Symbol | Kind | Stage | Source | Rationale |",
                "| --- | --- | --- | --- | --- |",
            ]
        )
        for item in items:
            lines.append(
                f"| `{item['name']}` | `{item['kind']}` | `{item.get('stage', '—')}` | "
                f"`{item['path']}` | {escape_table_cell(item.get('rationale', '—'))} |"
            )
        lines.append("")

    return "\n".join(lines)


def render_faq(faqs: list[dict[str, str]]) -> str:
    lines = [
        "---",
        "title: Frequently Asked Questions",
        "description: Answers to common questions about HawDB architecture, materialized views, AI agent branches, query languages, format compatibility, compression, and licensing.",
        "slug: /faq",
        "---",
        "",
        "# Frequently Asked Questions",
        "",
        banner(["doc/src/data/faqs.json"]),
    ]
    for item in faqs:
        lines.extend([f"## {item['question']}", "", item["answer"], ""])
    return "\n".join(lines)


SYSTEM_TABLE_NOTES: dict[str, str] = {
    "system.tables": "Registered graph labels, relationship types, and relational tables.",
    "system.vector_columns": "Declared `VECTOR(n)` columns and their dimensions.",
    "system.properties": "Schema property definitions across labels, relationship types, and tables.",
    "system.indexes": "Declared secondary, unique, search, and projection indexes and their states.",
    "system.constraints": "Declared primary-key, unique, and foreign-key constraints.",
    "system.append_tables": "Strict-append event tables and their partition/order key definitions.",
    "system.append_storage": "Storage residency and segment statistics for strict-append tables.",
    "system.runtime_status": "Current runtime status and readiness snapshot.",
    "system.runtime_capabilities": "Compiled and runtime-enabled capability flags.",
    "system.graph_statistics": "Stored graph label and relationship count statistics.",
    "system.projected_graphs": "Active in-memory CSR/CSC projected graphs for analytics.",
    "system.search_projection_changefeed": "Search projection changefeed lag and generation status.",
    "system.search_projection_relationship_changefeed": "Optional v2 relationship search projection changefeed status.",
    "system.branch_changes": "Read-only net changes between a branch head and its fork baseline across nodes, relationships, and relational rows.",
    "system.plan_cache": "Plan cache entry counts, hits, misses, bypasses, evictions, and charged bytes.",
    "system.slow_queries": "Recent queries exceeding `slow_query_log_threshold_micros`.",
    "system.statement_summary": "Aggregated execution and latency summaries by normalized statement.",
    "information_schema.tables": "SQL-standard table and materialized-view listing (omits SQL search indexes).",
    "information_schema.columns": "SQL-standard visible column listing (omits internal MV columns).",
    "pg_catalog.pg_tables": "PostgreSQL-compatible table listing (also accessible unqualified as `pg_tables`).",
    "pg_catalog.pg_indexes": "PostgreSQL-compatible index listing, including `CREATE SEARCH INDEX` definitions (also accessible as `pg_indexes`).",
}

SYS_ARM_RE = re.compile(
    r'\(\s*(?:Some\("([^"]+)"\)|None)\s*,\s*"([^"]+)"\s*\)\s*=>\s*\{?\s*Ok\(SystemTable::(\w+)\)',
)


def render_system_catalogs(system_sql_src: str) -> str:
    fn_match = re.search(r"\bfn\s+system_table\b[^{]*\{", system_sql_src)
    if not fn_match:
        raise ValueError("fn system_table not found in crates/system-sql/src/lib.rs")
    fn_body = extract_brace_block(system_sql_src, fn_match.end() - 1)

    qualified: list[tuple[str, str, str]] = []
    aliases: dict[str, list[str]] = defaultdict(list)
    for schema, name, variant in SYS_ARM_RE.findall(fn_body):
        if schema:
            qualified.append((schema, name, variant))
        else:
            aliases[variant].append(name)

    consts = {
        m.group(2): (m.group(3).strip(), re.sub(r"\s+", " ", m.group(4)).strip())
        for m in PUB_CONST_RE.finditer(system_sql_src)
    }

    lines = [
        "---",
        "title: System Catalogs & Virtual Views",
        "description: Read-only virtual SQL catalog views under system, information_schema, and pg_catalog in HawDB.",
        "sidebar_position: 7",
        "---",
        "",
        "# System Catalogs & Virtual Views",
        "",
        "HawDB exposes bounded, read-only virtual catalog views under `system`, `information_schema`, and `pg_catalog` over the live database snapshot. Query them with standard `SELECT` statements through `query_sql` or `Database::sql_session()`.",
        "",
        banner(["crates/system-sql/src/lib.rs"]),
        "## Virtual catalog tables",
        "",
        f"Total registered virtual views: **{len(qualified)}**.",
        "",
        "| Schema | View | Unqualified alias | Description |",
        "| --- | --- | --- | --- |",
    ]
    for schema, name, variant in qualified:
        full = f"{schema}.{name}"
        alias_str = ", ".join(f"`{a}`" for a in aliases.get(variant, [])) or "—"
        note = escape_table_cell(SYSTEM_TABLE_NOTES.get(full, f"`SystemTable::{variant}`."))
        lines.append(f"| `{schema}` | `{full}` | {alias_str} | {note} |")

    lines.extend(
        [
            "",
            "## Diagnostic defaults & protocol constants",
            "",
            "| Constant | Type | Value |",
            "| --- | --- | --- |",
        ]
    )
    for name in (
        "DEFAULT_SLOW_QUERY_LOG_CAPACITY",
        "DEFAULT_SLOW_QUERY_LOG_THRESHOLD_MICROS",
        "DEFAULT_STATEMENT_SUMMARY_CAPACITY",
        "SLOW_QUERY_LOG_EVENT_PROTOCOL",
    ):
        if name in consts:
            ty, val = consts[name]
            lines.append(f"| `{name}` | `{ty}` | `{escape_table_cell(val)}` |")
    lines.append("")
    return "\n".join(lines)


def render_errors(root: Path) -> str:
    error_dir = root / "crates/core/src/error"
    files = sorted(error_dir.glob("*.rs"))
    sources = [f"crates/core/src/error/{f.name}" for f in files]

    lines = [
        "---",
        "title: Error Codes & Classifications",
        "description: Structured error enums, stable snake_case binding codes, and semantics generated from crates/core/src/error/*.rs.",
        "sidebar_position: 8",
        "---",
        "",
        "# Error Codes & Classifications",
        "",
        "HawDB carries typed, structured error classifications on `HawDBError` variants so hosts and language bindings can distinguish retryable conflicts, admission refusals, budget limits, and format mismatches without parsing error strings.",
        "",
        banner(["crates/core/src/error/*.rs"]),
    ]

    enum_re = re.compile(
        r"((?:^[ \t]*///[^\n]*\n)*)(?:^[ \t]*#\[[^\n]*\]\n)*^[ \t]*pub enum (\w+)\s*\{",
        re.MULTILINE,
    )
    for path in files:
        src = path.read_text(encoding="utf-8")
        rel = f"crates/core/src/error/{path.name}"
        for match in enum_re.finditer(src):
            raw_doc = match.group(1)
            enum_name = match.group(2)
            enum_doc_lines = [
                ln.strip()[3:].strip() for ln in raw_doc.splitlines() if ln.strip().startswith("///")
            ]
            variants = parse_enum_variants(src, enum_name)
            as_str_body = parse_impl_method_body(src, enum_name, "as_str")
            codes = dict(STRING_CONST_RE.findall(as_str_body))

            lines.extend([f"## `{enum_name}`", ""])
            if enum_doc_lines:
                lines.extend([clean_doc(enum_doc_lines), ""])
            lines.extend(
                [
                    f"Source: `{rel}`.",
                    "",
                    "| Variant | Stable code (`as_str`) | Description |",
                    "| --- | --- | --- |",
                ]
            )
            for variant, vdoc in variants:
                ident = re.match(r"(\w+)", variant).group(1)
                display_variant = variant if len(variant) <= 48 else f"{ident} {{ ... }}"
                code = f"`{codes[ident]}`" if ident in codes else "—"
                desc = clean_doc(vdoc) or "—"
                lines.append(f"| `{escape_table_cell(display_variant)}` | {code} | {desc} |")
            lines.append("")

    _ = sources
    return "\n".join(lines)


def _first_c_doc_paragraph(header_src: str, decl_start: int) -> str:
    """Return the first paragraph of a `/** ... */` block directly preceding `decl_start`."""
    prefix = header_src[:decl_start].rstrip()
    if not prefix.endswith("*/"):
        return ""
    open_idx = prefix.rfind("/*")
    if open_idx < 0:
        return ""
    block = prefix[open_idx + 2 : -2]
    para: list[str] = []
    for raw in block.splitlines():
        line = re.sub(r"^\s*\*+\s?", "", raw).strip()
        if not line or line.startswith("# "):
            if para:
                break
            continue
        para.append(line)
    text = " ".join(para)
    text = INTRA_DOC_LINK_RE.sub(r"`\1`", text)
    return escape_table_cell(re.sub(r"\s+", " ", text).strip())


def _classify_c_fn(name: str) -> str:
    if name in {"hawdb_open", "hawdb_open_in_memory", "hawdb_close"}:
        return "Database lifecycle"
    if name in {
        "hawdb_query",
        "hawdb_query_sql",
        "hawdb_begin_transaction",
        "hawdb_transaction_query",
        "hawdb_transaction_query_sql",
        "hawdb_commit_transaction",
        "hawdb_rollback_transaction",
    }:
        return "Queries & transactions"
    if name.startswith("hawdb_retained_"):
        return "Retained query ABI"
    if any(k in name for k in ("export", "import", "dump", "backup", "restore", "scrub", "probe")):
        return "Backup, dump & diagnostics"
    return "Version, buffers & profiling"


C_FN_RE = re.compile(
    r"^(?:[a-zA-Z_][a-zA-Z0-9_\s\*]+?)\b(hawdb_[a-zA-Z0-9_]+)\s*\(([^;]*?)\)\s*;",
    re.MULTILINE | re.DOTALL,
)
C_TYPEDEF_RE = re.compile(
    r"^[ \t]*typedef\s+(struct|enum)\s+(\w+)(?:\s+\w+\s*;|\s*\{)",
    re.MULTILINE,
)


def render_c_abi(header_src: str) -> str:
    typedefs: list[tuple[str, str, str]] = []
    seen_types: set[str] = set()
    for match in C_TYPEDEF_RE.finditer(header_src):
        kind, name = match.group(1), match.group(2)
        if name in seen_types:
            continue
        seen_types.add(name)
        summary = _first_c_doc_paragraph(header_src, match.start()) or "—"
        typedefs.append((name, kind, summary))

    grouped: dict[str, list[tuple[str, str, str]]] = defaultdict(list)
    fn_count = 0
    for match in C_FN_RE.finditer(header_src):
        name = match.group(1)
        sig = re.sub(r"\s+", " ", match.group(0)).strip()
        summary = _first_c_doc_paragraph(header_src, match.start()) or "—"
        grouped[_classify_c_fn(name)].append((name, sig, summary))
        fn_count += 1

    lines = [
        "---",
        "title: C ABI Reference",
        "description: Exported C structs and functions from bindings/ffi/include/hawdb_ffi.h for C, C++, Go, Swift, Bun, and native integrations.",
        "sidebar_position: 11",
        "---",
        "",
        "# C ABI Reference",
        "",
        "The C ABI is the native integration boundary for C/C++, Go (`purego`), Swift, and prebuilt release archives. See [`bindings/ffi/README.md`](https://github.com/nowledge-co/hawdb/blob/main/bindings/ffi/README.md) for JSON option/error envelope contracts and buffer ownership rules.",
        "",
        banner(["bindings/ffi/include/hawdb_ffi.h"]),
        f"- Exported types: **{len(typedefs)}**",
        f"- Exported functions: **{fn_count}**",
        "",
        "## Types",
        "",
        "| Type | Kind | Summary |",
        "| --- | --- | --- |",
    ]
    for name, kind, summary in typedefs:
        lines.append(f"| `{name}` | `{kind}` | {summary} |")
    lines.append("")

    group_order = [
        "Database lifecycle",
        "Queries & transactions",
        "Backup, dump & diagnostics",
        "Retained query ABI",
        "Version, buffers & profiling",
    ]
    for group in group_order:
        items = grouped.get(group, [])
        if not items:
            continue
        lines.extend(
            [
                f"## {group}",
                "",
                "| Function | Summary |",
                "| --- | --- |",
            ]
        )
        for name, _sig, summary in items:
            lines.append(f"| `{name}` | {summary} |")
        lines.append("")
        lines.append("```c")
        for _name, sig, _summary in items:
            lines.append(sig)
        lines.extend(["```", ""])

    return "\n".join(lines)


CLI_ARM_RE = re.compile(
    r'((?:"[^"]+"\s*\|\s*)*"[^"]+")\s*=>\s*\{?\s*cli::(\w+)::(\w+)',
    re.DOTALL,
)
CLI_GROUP_TITLES: dict[str, tuple[str, str]] = {
    "explain": ("Explain & plan inspection", "Inspect Cascades physical plans and execution profiles."),
    "storage_reports": (
        "Storage & maintenance reports",
        "Inspect background maintenance, resource profiles, recovery reports, and canonical snapshots.",
    ),
    "lightning": (
        "Lightning bootstrap & import",
        "Offline bootstrap manifest, staging, verification, streaming, and export-check commands.",
    ),
    "shadow": (
        "Compatibility & shadow validation",
        "Compare against external/previous engines (requires `HAWDB_ENABLE_COMPATIBILITY_TOOLS=1` against copied data).",
    ),
    "nowledge": (
        "Nowledge Mem integration & evidence",
        "Developer readiness, fixture contract, and replacement-evidence wrappers.",
    ),
}


def render_cli(main_src: str) -> str:
    fn_match = re.search(r"\bfn\s+dispatch_command\b[^{]*\{", main_src)
    if not fn_match:
        raise ValueError("fn dispatch_command not found in src/main.rs")
    fn_body = extract_brace_block(main_src, fn_match.end() - 1)

    grouped: dict[str, list[tuple[str, str]]] = defaultdict(list)
    total = 0
    for raw_pat, module, handler in CLI_ARM_RE.findall(fn_body):
        cmds = re.findall(r'"([^"]+)"', raw_pat)
        for cmd in cmds:
            grouped[module].append((cmd, f"cli::{module}::{handler}"))
            total += 1

    lines = [
        "---",
        "title: Developer CLI Reference",
        "description: Subcommands registered in the hawdb developer CLI binary (src/main.rs).",
        "sidebar_position: 12",
        "---",
        "",
        "# Developer CLI Reference",
        "",
        ":::note Library-first integration",
        "HawDB is an embedded Rust library. The `hawdb` binary is a **developer, fixture, and preflight wrapper** over the same library path — production hosts should call Rust or language-binding APIs directly instead of shelling out to the CLI.",
        ":::",
        "",
        "For commands requiring compression, run with the test Zstd fixture:",
        "",
        "```bash",
        "cargo run --features test-zstd --bin hawdb -- <command> [args...]",
        "```",
        "",
        banner(["src/main.rs"]),
        f"Total registered subcommands: **{total}** (invoking `hawdb` with no arguments runs a built-in temporary-directory demo).",
        "",
    ]

    for module in ("explain", "storage_reports", "lightning", "shadow", "nowledge"):
        items = grouped.get(module, [])
        if not items:
            continue
        title, desc = CLI_GROUP_TITLES.get(module, (module, ""))
        lines.extend([f"## {title}", ""])
        if desc:
            lines.extend([desc, ""])
        lines.extend(["| Subcommand | Handler |", "| --- | --- |"])
        for cmd, handler in items:
            lines.append(f"| `{cmd}` | `{handler}` |")
        lines.append("")

    for module in sorted(set(grouped) - set(CLI_GROUP_TITLES)):
        lines.extend([f"## `{module}`", "", "| Subcommand | Handler |", "| --- | --- |"])
        for cmd, handler in grouped[module]:
            lines.append(f"| `{cmd}` | `{handler}` |")
        lines.append("")

    return "\n".join(lines)


def _strip_license_header(rust_src: str) -> str:
    """Drop leading `//` copyright header lines and blank lines."""
    lines = rust_src.splitlines()
    i = 0
    while i < len(lines) and (lines[i].startswith("//") and not lines[i].startswith("//!") or not lines[i].strip()):
        i += 1
    return "\n".join(lines[i:]).rstrip() + "\n"


def render_examples(open_db_src: str) -> str:
    snippet = _strip_license_header(open_db_src)
    return "\n".join(
        [
            "---",
            "title: Runnable Rust Example",
            "description: Compile-checked Rust example embedded directly from examples/open_database.rs.",
            "---",
            "",
            "# Runnable Rust Example",
            "",
            "This snippet is extracted directly from [`examples/open_database.rs`](https://github.com/nowledge-co/hawdb/blob/main/examples/open_database.rs) so it stays aligned with the compiled repository example. Run it locally with:",
            "",
            "```bash",
            "cargo run --example open_database",
            "```",
            "",
            banner(["examples/open_database.rs"]),
            "```rust title=\"examples/open_database.rs\"",
            snippet.rstrip("\n"),
            "```",
            "",
            "Additional Rust examples live under [`examples/`](https://github.com/nowledge-co/hawdb/tree/main/examples), including `component_profiles.rs`, `graph_csv_import.rs`, `optimizer_path_statistics.rs`, and `wasm_playground.rs`.",
            "",
        ]
    )


def build_outputs(root: Path) -> dict[Path, str]:
    cargo = tomllib.loads((root / "Cargo.toml").read_text(encoding="utf-8"))
    pkg = cargo["package"]
    features = cargo["features"]
    defaults = set(features.get("default", []))

    lock_src = (root / "docs/persistent-format.lock").read_text(encoding="utf-8")
    format_version, format_rows = parse_persistent_format_lock(lock_src)

    config_src = (root / "src/api/config.rs").read_text(encoding="utf-8")
    logical_type_src = (root / "crates/core/src/logical_type.rs").read_text(encoding="utf-8")
    system_sql_src = (root / "crates/system-sql/src/lib.rs").read_text(encoding="utf-8")
    ffi_header_src = (root / "bindings/ffi/include/hawdb_ffi.h").read_text(encoding="utf-8")
    main_src = (root / "src/main.rs").read_text(encoding="utf-8")
    open_db_src = (root / "examples/open_database.rs").read_text(encoding="utf-8")
    limit_inventory = json.loads(
        (root / "docs/query-limit-reports.json").read_text(encoding="utf-8")
    )
    faqs = json.loads((root / "doc/src/data/faqs.json").read_text(encoding="utf-8"))

    meta = {
        "name": pkg["name"],
        "version": pkg["version"],
        "rustVersion": pkg["rust-version"],
        "edition": pkg["edition"],
        "license": pkg["license"],
        "description": pkg["description"],
        "repository": pkg["repository"],
        "homepage": pkg["homepage"],
        "persistentFormatVersion": format_version,
        "defaultFeatures": sorted(defaults),
        "optionalFeatures": sorted(set(features) - defaults - {"default"}),
    }

    return {
        root / "doc/src/data/generated-meta.json": json.dumps(meta, indent=2) + "\n",
        root / "doc/docs/reference/configuration.md": render_configuration(config_src),
        root / "doc/docs/reference/feature-flags.md": render_feature_flags(cargo),
        root / "doc/docs/reference/data-types.md": render_data_types(logical_type_src),
        root / "doc/docs/reference/functions.md": render_functions(root),
        root / "doc/docs/reference/storage-format.md": render_storage_format(
            format_version, format_rows
        ),
        root / "doc/docs/reference/query-limits.md": render_query_limits(limit_inventory),
        root / "doc/docs/reference/system-catalogs.md": render_system_catalogs(system_sql_src),
        root / "doc/docs/reference/errors.md": render_errors(root),
        root / "doc/docs/reference/c-abi.md": render_c_abi(ffi_header_src),
        root / "doc/docs/reference/cli.md": render_cli(main_src),
        root / "doc/docs/get-started/examples.md": render_examples(open_db_src),
        root / "doc/docs/faq.md": render_faq(faqs),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--update", action="store_true", help="Write generated documentation files.")
    mode.add_argument(
        "--check",
        action="store_true",
        help="Verify generated documentation files are up to date; exit non-zero on drift.",
    )
    parser.add_argument(
        "--root",
        type=Path,
        default=Path(__file__).resolve().parent.parent,
        help="Repository root directory.",
    )
    args = parser.parse_args(argv)
    root = args.root.resolve()
    outputs = build_outputs(root)

    if args.update:
        for path, content in outputs.items():
            path.parent.mkdir(parents=True, exist_ok=True)
            if path.exists() and path.read_text(encoding="utf-8") == content:
                continue
            path.write_text(content, encoding="utf-8", newline="\n")
            print(f"updated {path.relative_to(root)}")
        return 0

    stale: list[Path] = []
    for path, expected in outputs.items():
        if not path.exists():
            stale.append(path)
            print(f"missing: {path.relative_to(root)}", file=sys.stderr)
            continue
        actual = path.read_text(encoding="utf-8")
        if actual != expected:
            stale.append(path)
            print(f"stale: {path.relative_to(root)}", file=sys.stderr)
            diff = list(
                difflib.unified_diff(
                    actual.splitlines(),
                    expected.splitlines(),
                    fromfile=str(path.relative_to(root)),
                    tofile=f"{path.relative_to(root)} (expected)",
                    n=2,
                    lineterm="",
                )
            )
            for line in diff[:40]:
                print(line, file=sys.stderr)
            if len(diff) > 40:
                print(f"... ({len(diff) - 40} more diff lines)", file=sys.stderr)

    if stale:
        print(
            "Run `python3 scripts/generate-docs.py --update` to refresh generated docs.",
            file=sys.stderr,
        )
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
