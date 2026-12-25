---
title: 快速开始
description: 安装 HawDB，并在 Rust 或 Python 中运行第一条参数化 Cypher 与 PostgreSQL 方言 SQL 查询。
slug: /get-started
---

# 快速开始

本指南帮助你在几分钟内在应用进程中运行一个持久化 HawDB 数据库。

:::info 磁盘格式兼容性
HawDB v0.56.0+ 承诺磁盘格式向后兼容。当持久化格式版本变化时，请使用 [备份、逻辑导出与升级](/operations/backup-and-upgrade/) 完成数据迁移。
:::

## Rust

HawDB 要求 **Rust 1.97.1+**（MSRV）。从 crates.io 添加 `hawdb`：

```bash
cargo add hawdb
```

完整可编译示例见自动同步自仓库的 [可运行 Rust 示例（`examples/open_database.rs`）](/get-started/examples/)。也可以使用 `Database::new()` 打开内存数据库。

:::info Rust 宿主需注册压缩后端
自 `0.47.0` 起，生产版 `hawdb` Rust crate 不内置 Zstd 实现。在执行 checkpoint 或压缩读写前，请先调用一次 `hawdb::compression::install_compression_backend` 注册宿主提供的压缩后端。其他语言绑定已自动内置适配层。详情见 [构建与运行时契约](/operations/build-and-runtime/#host-provided-compression)。
:::

## Python

从 PyPI 安装（CPython 3.11+）：

```bash
python -m pip install hawdb
```

```python
import hawdb

db = hawdb.open("./knowledge")
db.execute("CREATE (s:Stock {code: $code})", {"code": "603122"})

result = db.execute("MATCH (s:Stock) RETURN s.code")
print(result.columns)     # ['s.code']
print(result.fetchall())  # [{'s.code': '603122'}]

db.execute_sql("SELECT 1")
db.close()
```

## 其他语言

请查看 [语言绑定](/bindings/) 了解 Bun（`@nowledge/hawdb-bun`）、Node.js/Electron、Go（无 cgo）、Swift 6 / iOS、C/C++ ABI、MoonBit 与 WebAssembly。
