# Node and Bun prepareSQL statement ergonomics and Drizzle pg-proxy adapter (#2878)

Owner: `bindings/node/tests/drizzle.test.mjs`; `bindings/node/tests/types.ts`; `bindings/bun/tests/drizzle.test.ts`; `bindings/bun/tests/npm-package.test.ts`
Lane: `Node Bindings` (`.github/workflows/node-bindings.yml`); `Native Bindings` (`.github/workflows/native-bindings.yml`)
Replay: `cd bindings/node && npm run build -- --native target/debug/libhawdb_node.so && npm run typecheck && node --test tests/drizzle.test.mjs`; `cd bindings/bun && bun test tests/drizzle.test.ts`

Protects `SQLStatement` (`Database.prepareSQL` / `Transaction.prepareSQL` with
`run`, `all`, `get`, `values`, and `pluck`, including closed-handle and
transaction-scope enforcement) and the shared zero-dependency Drizzle ORM
`pg-proxy` adapters (`createDrizzlePgProxy` and `createDrizzlePgProxyBatch`,
including `Date`/`undefined` parameter normalization, `get`/`all`/`values`/`execute`
envelopes, and atomic rollback on batch failure) across `@nowledge/hawdb-node`
and `@nowledge/hawdb-bun`.

No new CI lane, profile, or timeout override is added.
