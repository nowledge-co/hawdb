---
title: Language Bindings
description: Native in-process HawDB bindings for Rust, Python, SQLAlchemy, Bun, Node.js, Go, Swift, C/C++, MoonBit, and experimental WebAssembly.
slug: /bindings
---

# Language Bindings

All HawDB bindings embed the engine directly inside the host process — there is no separate database server. Unlike the Rust crate, language bindings automatically install their own Zstd adapter from `bindings/compression-zstd`.

| Language / runtime | Package or installation path | Source guide |
| --- | --- | --- |
| **Rust** | `cargo add hawdb` ([crates.io](https://crates.io/crates/hawdb), MSRV 1.97.1) | [API reference](https://docs.rs/hawdb) |
| **Python** | `python -m pip install hawdb` ([PyPI](https://pypi.org/project/hawdb/), CPython 3.11+) | [`bindings/python/README.md`](https://github.com/nowledge-co/hawdb/blob/main/bindings/python/README.md) |
| **Bun (JS/TS)** | `bun add @nowledge/hawdb-bun` ([npm](https://www.npmjs.com/package/@nowledge/hawdb-bun), bundles matching platform library) | [`bindings/bun/README.md`](https://github.com/nowledge-co/hawdb/blob/main/bindings/bun/README.md) |
| **Node.js / Electron** | Source build of `@nowledge/hawdb-node` (Node-API 8, Node.js 22.16+; not yet published on npm) | [`bindings/node/README.md`](https://github.com/nowledge-co/hawdb/blob/main/bindings/node/README.md) |
| **Go** | `github.com/nowledge-co/hawdb/bindings/go` (cgo-free; call `LoadLibrary(path)` with a matching C ABI library) | [`bindings/go/README.md`](https://github.com/nowledge-co/hawdb/blob/main/bindings/go/README.md) |
| **Swift** | SwiftPM `HawDB` product (Swift 6, macOS / iOS / iPadOS / Linux) + matching C ABI library or static XCFramework | [`bindings/swift/README.md`](https://github.com/nowledge-co/hawdb/blob/main/bindings/swift/README.md) |
| **C / C++** | Prebuilt [GitHub Release archives](https://github.com/nowledge-co/hawdb/releases/latest) (`hawdb_ffi.h` + native libraries) or build from source | [`bindings/ffi/README.md`](https://github.com/nowledge-co/hawdb/blob/main/bindings/ffi/README.md) |
| **MoonBit** | In-tree native binding built from checkout; binary wire fast path | [`bindings/moonbit/README.md`](https://github.com/nowledge-co/hawdb/blob/main/bindings/moonbit/README.md) |
| **WebAssembly / browser** | Experimental in-memory `wasm32` runtime; no persistent storage or published SDK | [`docs/WASM.md`](https://github.com/nowledge-co/hawdb/blob/main/docs/WASM.md) · [Playground](https://hawdb.ai/playground/) |

## Prebuilt native library matrix

Desktop C ABI release archives cover:

- macOS `arm64` and `x86-64`
- Linux `glibc` `arm64` and `x86-64`
- Windows `x86-64`

iOS/iPadOS XCFrameworks are built from source or downloaded from the Swift Apple workflow's CI artifacts. For minimum OS versions and linking details, see [`docs/PREBUILT_LIBRARIES.md`](https://github.com/nowledge-co/hawdb/blob/main/docs/PREBUILT_LIBRARIES.md).
