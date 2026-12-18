---
title: 什么是 HawDB？
description: HawDB 概览：开源（Apache-2.0）单进程嵌入式 Rust 数据库，在同一规范快照与事务边界内统一属性图（Cypher）、PostgreSQL 方言 SQL、向量与 BM25 全文检索、同步物化视图及持久化 Agent 分支。
slug: /overview
---

# 什么是 HawDB？

**HawDB** 是一个开源（Apache-2.0）、单进程嵌入式 Rust 数据库，面向 AI Agent 与本地数据平面工作负载。它将 Agent 推理所依赖的事实——实体、关系、文档与事件——保存在同一个崩溃安全的进程内，按显式预算返回有界上下文，并为每个 Agent 提供独立的持久化写时复制（Copy-on-Write）分支。

:::info 中文化进度提示
目前 `概览` 与 `快速开始` 已提供简体中文版本；其余技术指南与代码自动生成的参考手册将自动回退展示最新英文原文，确保与代码零漂移。欢迎通过 PR 补充翻译。
:::

## 核心支柱

- **统一的规范上下文层。** 属性图、关系表、BM25 全文检索与向量检索共享同一个引擎和事务边界。检索与图分析索引均为可重建的派生投影（derived projection）；实体身份与权限校验始终以规范快照为准。
- **为 Agent 负载而设计。** 应用通过参数化 Cypher 与 PostgreSQL 方言 SQL 访问 HawDB。每次读取都强制执行显式的行数、载荷字节与内存预算，超限时**快速失败（fail-closed）**而非静默截断。读事务固定在单个已发布快照上，保证多步推理看到一致状态。
- **面向 Agent 的持久化分支。** 写时复制分支共享父分支的已封装持久化根，仅写入 catalog 元数据和空的分支本地 WAL，不拷贝父分支数据。Agent 可在独立分支试探计划或暂存中间事实，不影响 `main`。
- **库优先（Library-first）集成。** 与 SQLite 类似，嵌入式库本身即产品。单个进程持有单个目录的独占写租约（writer lease）。支持 Rust、Python、Bun、Node.js/Electron、Go、Swift/iOS、C/C++、MoonBit，以及实验性的内存 WebAssembly 运行时。

## 下一步

- 阅读 [快速开始](/get-started/)，用 Rust 或 Python 打开数据库并执行首条查询。
- 浏览 [特性概览](/overview/features/)、[PostgreSQL 与 openCypher 兼容性](/overview/compatibility/) 及 [适用范围与限制](/overview/scope-and-limits/)。
- 查看由仓库源码自动生成的 [配置参考](/reference/configuration/)、[Cargo 特性开关](/reference/feature-flags/)、[系统目录](/reference/system-catalogs/)、[错误码](/reference/errors/) 与 [C ABI 参考](/reference/c-abi/)。
