---
title: Import Data
description: Import local CSV files into HawDB using Cypher LOAD CSV, or restore versioned exports via logical dumps.
---

# Import Data

HawDB supports two built-in import mechanisms: **Cypher `LOAD CSV`** for local tabular files and **Logical Dump** for migrating or restoring full HawDB databases.

## Cypher `LOAD CSV`

`LOAD CSV` reads local regular files inside an explicitly configured root directory.

:::warning Disabled by default
`DatabaseConfig::csv_import_root` defaults to `None`, which refuses every `LOAD CSV` statement. When set, every path is resolved after `..` components and symbolic links and must stay inside that directory. Remote URLs are not supported.
:::

### Syntax

```text
LOAD CSV [WITH HEADERS] FROM <source> AS <variable> [FIELDTERMINATOR '<c>']
```

- `<source>` is a string literal or a `$parameter` containing a file path (relative paths resolve against `csv_import_root`).
- `FIELDTERMINATOR` takes one ASCII character other than `"`, CR, or LF (default `,`; escapes such as `'\t'` are supported).
- Per-file byte, record-size, and field-count ceilings are controlled by `DatabaseConfig::csv_import_limits`.

### Example

```cypher
LOAD CSV WITH HEADERS FROM $persons AS row FIELDTERMINATOR '|'
CREATE (:Person {id: toInteger(row.id), firstName: row.firstName});

LOAD CSV WITH HEADERS FROM $knows AS row FIELDTERMINATOR '|'
MATCH (a:Person {id: toInteger(row.src)}), (b:Person {id: toInteger(row.dst)})
CREATE (a)-[:KNOWS {creationDate: toInteger(row.creationDate)}]->(b);

LOAD CSV FROM $file AS line
RETURN line[0] AS first, size(line) AS fields;
```

### Row and type mapping

| Input | Without headers | With headers |
| --- | --- | --- |
| `a,b` | `['a', 'b']` | `{h1: 'a', h2: 'b'}` |
| Empty unquoted field (`a,,b`) | `NULL` element | `NULL` value |
| Quoted empty field (`""`) | `''` | `''` |
| Record shorter than header | — | Missing columns are `NULL` |
| Record longer than header | — | Extra fields are ignored |

Values are always strings or `NULL`. Convert them explicitly with `toInteger`, `toFloat`, `toBoolean`, or `toString`. Repeated header names return an error.

## Full database import (Logical Dump)

To import a full database exported from an earlier HawDB release (or restore a logical backup), use `Database::import_logical_dump` (C ABI: `hawdb_import`). See [Backup, Logical Dump & Upgrades](/operations/backup-and-upgrade/).

## Engineering reference

- [`docs/CYPHER_LOAD_CSV.md`](https://github.com/nowledge-co/hawdb/blob/main/docs/CYPHER_LOAD_CSV.md)
