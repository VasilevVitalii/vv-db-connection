# vv-db-connection

A single connection layer over **MSSQL**, **Oracle**, **PostgreSQL** and **Firebird**. One `DbConnection` class, one unified query interface — the rest of the application never touches driver-specific code.

```bash
npm i vv-db-connection
```

The package is **ESM-only** (`"type": "module"`) and requires **Node.js ≥ 18.19**. Load it with a static `import` (or a dynamic `import()` from CommonJS) — `require()` does not select the `import` condition even on Node.js versions with `require(esm)`.

The database drivers are **optional peer dependencies** — install only the one (or ones) you connect to. Importing an already-installed package does not load a driver; the first connection against a missing driver fails with a `connect` error. Install only the drivers you actually use:

```bash
npm i vv-db-connection mssql@^12.5.0        # MSSQL (Node.js ≥ 22)
npm i vv-db-connection pg@^8.20.0            # PostgreSQL
npm i vv-db-connection oracledb@^26.0.0      # Oracle
npm i vv-db-connection node-firebird@2.19.1  # Firebird
```

The package core and the `pg`/`oracledb`/`node-firebird` drivers stay within the Node.js 18.19 floor, but the MSSQL driver's transitive dependency (`tedious@20`) requires **Node.js ≥ 22**, so the MSSQL driver is unsupported on Node 18/20. `mssql` is also a `devDependency`, so building the package or running its test suite pulls it on any Node — under `engine-strict` that install fails on Node 18/20 even when you only use PostgreSQL. `npm` enforces the engine only under `engine-strict`; without it the install may succeed with a warning, which does not make the driver supported.

## Supported databases

| `kind`    | Driver          | Default port |
|-----------|-----------------|--------------|
| `mssql`   | `mssql`         | 1433         |
| `pg`      | `pg`            | 5432         |
| `ora`     | `oracledb`      | 1521         |
| `fb`      | `node-firebird` | 3050         |

## Initialization

```ts
import { DbConnection } from 'vv-db-connection'
import type { TConnectionParam } from 'vv-db-connection'

const connection: TConnectionParam = {
  kind: 'pg',
  host: 'localhost',
  port: 5432,
  database: 'app',
  user: 'admin',
  password: 'secret',
}

const db = new DbConnection(connection)
```

`new DbConnection(connection)` picks the adapter from `connection.kind`. The connection is passed as a plain object — its schema and types are owned by this package. Create as many connections as you need, in parallel, each with its own driver:

```ts
const src = new DbConnection(mssqlConnection) // source
const dst = new DbConnection(pgConnection)     // target
```

The connection is opened lazily — `new DbConnection(...)` only holds the config; the first query opens the driver's connection pool, which is then reused across calls. Call `await db.close()` to release it when you are done (Firebird holds nothing between calls).

### Connection fields

| `kind`    | Type         | Fields                                                                        |
|-----------|--------------|-------------------------------------------------------------------------------|
| `mssql` | `TConnMssql` | `server`, `port?`, `database?`, `auth`, `trustServerCertificate?`, `encrypt?`, `ca?`, `connectTimeout?` |
| `pg`    | `TConnPg`    | `host`, `port?`, `database`, `user`, `password`, `ssl?: boolean \| { ca?, trustServerCertificate? }`, `connectTimeout?` |
| `ora`   | `TConnOra`   | `host`, `port?`, `service`, `user`, `password`, `privilege?`, `connectTimeout?`, `poolMin?`, `poolMax?`, `poolIncrement?`, `queueTimeout?` |
| `fb`    | `TConnFb`    | `host`, `port?`, `database`, `user`, `password`, `charset?`, `numericMode?`, `connectTimeout?`  |

MSSQL `auth` is a union: `{ kind: 'mssql', user, password }` or `{ kind: 'ntlm', domain, user, password }`.

MSSQL `server` is either a plain host (with an optional `port`) or a named instance (`host\\instance`) — the two forms cannot be combined. A named instance resolves its own port through SQL Browser, so an explicit `port` alongside it would be contradictory: tedious rejects the pair (`Port and instanceName are mutually exclusive`), and this package rejects it up front with a `TypeError` before the driver is loaded. Use `server: 'host\\instance'` without a `port`, or `server: 'host'` with a `port`.

Oracle `privilege` is one of `SYSDBA | SYSOPER | SYSASM | SYSBACKUP | SYSDG | SYSKM | SYSRAC`; the connection string is assembled internally as `host:port/service`. Privileged connections are only supported by the pool in **Thin mode** (the driver default, used even when Oracle Client libraries are present). In Thick mode (after a successful `oracledb.initOracleClient()`) a pool cannot be privileged, so the adapter fails loudly instead of handing back a connection that is not actually privileged.

Oracle pool sizing defaults to a minimum of 0 and a maximum of 4; raise `poolMax` for more concurrency, and set `queueTimeout` (milliseconds) to bound how long acquiring a connection waits for a free slot instead of the driver default of 60 s. A negative, fractional or `NaN` `poolMin`/`poolMax`/`poolIncrement`/`queueTimeout` (or `poolMin > poolMax`) is a programming error: `new DbConnection(...)` throws a `TypeError` at construction, before the driver is loaded.

Firebird `charset` is `'UTF8'` (default) or `'WIN1251'`; `numericMode` is `'lossy'` (default) | `'safe'` | `'string'` and controls how `BIGINT` and fixed-point `NUMERIC`/`DECIMAL` results are decoded (see Data types).

`connectTimeout` (mssql/pg/ora/fb, milliseconds) bounds how long establishing a connection may take; without it most drivers can hang for minutes against an unreachable host — MSSQL’s Tedious driver still defaults to its own 15 s connection timeout, and waiting for a free pool slot is bounded separately (see the MSSQL adapter note). Firebird's is implemented by the adapter — node-firebird itself has no attach timeout, so the adapter rips the socket of a stuck TCP connect / handshake after the deadline. `connectTimeout: 0` is **not** a portable «no timeout» sentinel: Firebird treats it as «do not arm the attach timer at all», while MSSQL, PostgreSQL and Oracle simply omit the option and fall back to their driver defaults (for MSSQL that also leaves the pool's acquire/create timeouts at theirs). Omit `connectTimeout` rather than passing `0` unless you specifically rely on the Firebird behaviour. A negative, `NaN`, infinite, or fractional `connectTimeout` is a programming error, as is one above `2_147_483_647` ms (2³¹−1, the largest delay `setTimeout` accepts before clamping to 1 ms): `new DbConnection(...)` throws a `TypeError` at construction, before any driver is loaded.

TLS defaults are deliberately permissive for backward compatibility: the MSSQL client does not require encryption (`encrypt` defaults to `false`, so the connection is unencrypted only when the server also allows it — the server can still force TLS), and PostgreSQL `ssl: true` skips certificate verification. To verify it, pass `ssl: { trustServerCertificate: false, ca: '...' }` for PostgreSQL, or `encrypt: true`, `trustServerCertificate: false` plus `ca` for MSSQL. `trustServerCertificate: true` means «accept the server certificate without verifying it» — the same flag both adapters use.

## API

### `exec` — buffered query

```ts
const result = await db.exec('SELECT * FROM orders WHERE status = :status', [
  { name: 'status', value: 'open' },
])

if (!result.ok) {
  // result.error is a TDbError: { message, code?, kind }
  console.error(result.error.message, result.error.code)
} else {
  for (const resultSet of result.result) {
    console.log(resultSet.schema)       // TDbCol[]
    console.log(resultSet.rows)         // Record<string, unknown>[]
    console.log(resultSet.rowsAffected) // number | undefined — DML only
  }
}
```

Collects all rows into memory and returns `TResult<TDbRes[], TDbError>`. Each element of the array is one result set. On MSSQL a multi-statement query returns one element per statement that yields a `recordset` (rows) or a `rowsAffected` (DML) — a DDL statement contributes none — and on PostgreSQL *without parameters* (the simple protocol); a parameterized PostgreSQL multi-statement is rejected by the server with an error — the extended protocol used for parameterized queries runs a prepared statement, and PostgreSQL cannot execute more than one command in a prepared statement. A DML statement (INSERT/UPDATE/DELETE) without a `RETURNING`/`OUTPUT` clause produces one result set with an empty `schema`, no rows, and `rowsAffected` set to the database's affected-row count — per its own counting rules, so not necessarily rows whose stored values changed (PostgreSQL counts an `UPDATE` that assigns the same value); a `SELECT` leaves `rowsAffected` unset; on MSSQL a preceding `SET NOCOUNT ON` suppresses the count entirely, so the DML yields no `rowsAffected` at all (the adapter cannot invent a count the server did not send). A DML with a `RETURNING`/`OUTPUT` clause (Firebird `INSERT ... RETURNING`, MSSQL `INSERT ... OUTPUT`) returns its rows instead and may leave `rowsAffected` unset — except PostgreSQL, whose `INSERT ... RETURNING` returns the rows *and* a real `rowsAffected` (its DML whitelist keys off the command tag). On Oracle, a PL/SQL block that calls `DBMS_SQL.RETURN_RESULT` returns one result set per implicit result, each with its own `schema` and rows.

### `execStream` — streaming query

```ts
await db.execStream(query, params, (event) => {
  if (event.kind === 'schema')       { /* event.schema: TDbCol[] */ }
  if (event.kind === 'row')          { /* event.row: Record<string, unknown> */ }
  if (event.kind === 'rowsAffected') { /* event.count: number — DML only */ }
  if (event.kind === 'outParams')    { /* event.params: Record<string, unknown> — Oracle only */ }
  if (event.kind === 'finish')       { /* event.error?: TDbError */ }
}, { firstDataTimeoutMs: 30_000, idleTimeoutMs: 30_000 })
```

Fires the callback incrementally as data arrives — for large result sets where buffering everything is undesirable. A `SELECT` emits `schema` → `row` × N → `finish`; a DML statement (INSERT/UPDATE/DELETE) emits `schema` (empty) → `rowsAffected` → `finish` — the count is the database's affected-row count per its own rules (rows matched or updated, not necessarily rows whose values changed), never a row; on MSSQL a preceding `SET NOCOUNT ON` suppresses the count, so the DML emits `schema` (empty) → `finish` with no `rowsAffected`. A DML with a `RETURNING`/`OUTPUT` clause (Firebird `INSERT ... RETURNING`, MSSQL `INSERT ... OUTPUT`) emits its rows as `row` events and no `rowsAffected` — the returned rows are data, not an affected-row count. (PostgreSQL is the exception: its `INSERT ... RETURNING` emits the returned rows and a real `rowsAffected`, since its DML whitelist keys off the command tag.) DDL (CREATE/DROP/ALTER) emits an empty `schema` and `finish` with no `rowsAffected` on PostgreSQL, Oracle and Firebird, since the database reports no count for it; on MSSQL a DDL emits only `finish` — the adapter forms a result only on a `recordset` or an accepted `rowsAffected`, and a DDL emits neither. Incremental delivery is the common case, not a memory guarantee: PostgreSQL buffers an unparameterized query entirely (for a single statement, bind one `:name` to force the streaming protocol — a parameterized multi-statement string is rejected by PostgreSQL, so it cannot be forced to stream), and Oracle reads every implicit PL/SQL result set up front before it emits rows — see the adapter notes.

A query that goes silent is cut off on every database: no data within `firstDataTimeoutMs` after the driver is loaded (connection acquisition included — the timer is armed before the adapter connects), or no new data within `idleTimeoutMs` after the previous portion, ends it with `finish` carrying a `{ kind: 'timeout', ... }` error, and the call returns at once. The adapter is told to drop its connection (an `AbortSignal`) and is not waited for, so a driver stuck in its own teardown cannot hold the caller. `exec` goes through the same path and has the same limits. `firstDataTimeoutMs` defaults to 10 minutes (the bound against a query that never produces its first byte — a half-open socket, a frozen server); `idleTimeoutMs` defaults to 12 hours (the pause between portions of an ongoing stream is legitimately long). Both are overridable per call. Passing `0` for either option disables that phase's deadline — `firstDataTimeoutMs: 0` removes the bound before the first data, `idleTimeoutMs: 0` the bound between portions — it is **not** an «instant timeout»; a negative, `NaN`, infinite, or more-than-2_147_483_647 ms value is rejected at validation with a `TypeError` (see the options below). These timeouts apply to the data acquisition phase — connection establishment included — and not to driver loading or the liveness ping, each of which has its own bound (the liveness ping's own bound is 5 seconds).

A connection idle for more than 30 seconds is probed with a short **liveness ping** before the next query goes out: the server (or a NAT/firewall on the way) may have dropped the idle TCP socket without the client noticing — a half-open socket — and the first real query would otherwise wait out its whole `firstDataTimeoutMs`. The ping is a short dialect-specific query — `SELECT 1` on PostgreSQL and MSSQL, `SELECT 1 FROM dual` on Oracle, `SELECT 1 FROM rdb$database` on Firebird — with its own 5-second deadline; on a half-open socket it times out, the adapter requests the socket’s teardown (drop), and the real query waits for the pool to confirm that socket is no longer handed out before running on a fresh connection — if the pool cannot confirm, the call fails with a `connect` error rather than running on the half-open socket. The ping ends as soon as its `finish` arrives — a driver stuck in its own teardown after that does not hold the caller — and the 5-second deadline releases the caller on its own even if the abort is never answered; a caller's own abort cuts its wait short too (and ends the call as `aborted` without running the query). The ping's own failure (a timeout or an error) is swallowed and never becomes the caller's error directly, and queries less than 30 seconds apart skip it — but when the ping timed out on a half-open socket and the pool cannot confirm that socket's teardown, the main query does not run and the call ends with a `connect` error instead. A query that ended as `timeout`, `connect` or `aborted` — or a ping that got no answer — leaves the connection under suspicion, so the next query pings regardless of the idle clock; the suspicion is cleared by a successful query that started after it was raised (a live query is the best proof there is, and relying only on the ping would loop forever on a slow-but-healthy connection). A ping counts as alive only when its `finish` carries no error: an error on the ping — bad SQL, permissions, a dialect quirk — means the probe could not be served, so it leaves the connection suspect. A ping is never started while another query is in flight: it probes the pool's *next* socket, not the one the running query holds, so it would test the wrong thing — a concurrent query on a long-stale socket is instead bounded by its own `firstDataTimeoutMs`. A call reserves its slot before the liveness decision, so a new call can never slip in while the ping is wrapping up and start a second ping over it; the slot is released only after the adapter call settles **and** the call's outcome is published (suspicion, idle clock), so a concurrent ping can never read a stale suspicion or probe a socket a driver is still tearing down. A driver hung in cancel on a dead socket may never settle, so an orphan grace (10 s) releases the slot anyway and keeps the ping working on the pool's other idle sockets. A probe whose adapter call is still tearing the socket down past its deadline keeps its flight slot until it actually settles or the same grace — measured from the probe's logical end (its `finish` or its deadline), not its start — passes, rather than piling them up; each probe owns its slot (a counter, not a shared flag), so a probe orphaned long ago settling late cannot release a newer probe's slot. The liveness ping applies to `exec`, `execStream`, `version` and `ping` alike (anything that reaches the adapter through the stream path) and is a best-effort fast recovery — the per-query `firstDataTimeoutMs` remains the real deadline.

A synchronous throw from the consumer's callback is not allowed to reach the driver's event loop. The handler must not be `async`: a promise it returns is not awaited (the facade offers no backpressure on the stream), but a rejection of that promise is caught — and, when it lands before the terminal event, ends the request early with an error — just like a synchronous throw. A throw from an intermediate handler (`schema`, `row`, `rowsAffected`, `outParams`) is caught and delivered as the final `finish`'s error with `kind: 'query'` (a bug in the handler reads as a query failure rather than `user` — a documented choice, see `TDbErrorKind`). Whether a `query` failure is safe to retry is not decided by `kind` alone: the throw can land while a DML with `RETURNING`/`OUTPUT` is already streaming committed rows, so the retry decision belongs to the caller, based on the actual cause and on the operation's idempotency guarantees. A throw from the terminal `finish` handler itself is a different case: the finish is already delivered by then, so the throw is swallowed and the call's result is unchanged.

`exec` takes the options object as its third argument, `execStream` as its fourth:

```ts
type TExecOptions = {
  signal?: AbortSignal         // cancel the query from outside
  firstDataTimeoutMs?: number  // ms, default 10min; 0 = no deadline for this phase
  idleTimeoutMs?: number       // ms, default 12h; 0 = no deadline for this phase
}
```

An external `signal` aborts the running query — the call ends with `{ kind: 'aborted', ... }`; a silence timeout ends it with `{ kind: 'timeout', ... }`. A negative, `NaN`, infinite, fractional, or more-than-2_147_483_647 ms `firstDataTimeoutMs`/`idleTimeoutMs` is a programming error: the call rejects with a `TypeError` — `execStream` and `exec` alike, mirroring `execTxDynamic`'s `timeoutMs` — rather than timing out instantly or never. `0` is not that error: it simply disables the corresponding deadline.

### `execTxDynamic` — transaction

```ts
const result = await db.execTxDynamic<number>(async (exec, signal) => {
  if (signal.aborted) return 0
  await exec('INSERT INTO t (id) VALUES (:id)', [{ name: 'id', value: 1 }])
  return 42
}, { timeoutMs, signal })  // or a bare timeoutMs number (legacy)

if (result.ok) {
  console.log(result.result) // 42 on the success path (the INSERT branch)
} else {
  console.error(result.error) // a TDbError — read its message/code/kind
}
```

Opens a transaction, hands the callback an `exec` bound to it and an `AbortSignal`, and commits once the callback resolves. The signal aborts when the timeout expires or the external `signal` is aborted — check it between long-running steps to stop your own work early. Anything thrown inside rolls back the transaction's uncommitted changes and comes out as `{ ok: false, error }`, where `error` is a `TDbError` — the guarantee covers only work the adapter has not committed (see the adapter notes: Oracle implicitly commits DDL, and a PL/SQL block can commit explicitly, so those changes are not undone). Statements use the same `:name` parameters, and every call returns `{ rows }`, so a value generated inside the transaction can be read back before commit. The callback's own resolved value is returned as the result — `execTxDynamic<T>` resolves to `TResult<T, TDbError>` — so a scalar computed inside the transaction does not need a closure to escape. On Oracle, a PL/SQL block that calls `DBMS_SQL.RETURN_RESULT` additionally returns `implicitResults` — one `{ schema, rows }` per implicit result set, while the statement's own `rows`/`rowsAffected` stay empty/undefined.

A failed transaction reports which side failed via `error.kind`: `connect` (getting the connection), `tx` (`BEGIN`/commit), `query` (a statement — even one whose error bubbles through the callback), or `user` (the callback threw its own error) — plus `timeout` when the deadline expired and `aborted` when the external signal fired (see the timeout and cancellation notes below). Telling `user` from `query` matters for retry logic: retry a deadlock, not a bug in your code.

`execTxDynamic` takes either a legacy positional `timeoutMs` number or a `TTxOptions` object `{ timeoutMs?, signal? }` (`0` or omitted — no deadline). A negative, `NaN`, infinite, fractional, or more-than-2_147_483_647 ms `timeoutMs` is a programming error and throws a `TypeError` (the promise rejects) rather than timing out instantly or running without a deadline. On expiry the signal aborts, the connection is torn down (best-effort where the driver exposes no hard cancel — the transaction's commit is additionally blocked by a guard, so no new statement starts after the deadline; a statement already sent may keep running on the server and is only best-effort cancelled), and the call resolves as `{ ok: false, error: { message: 'TIMEOUT', kind: 'timeout', code: 'TIMEOUT' } }`; an external `signal` cancels the transaction from outside and ends it as `{ ok: false, error: { ..., kind: 'aborted' } }`, mirroring `exec`.

The timeout deadline covers the body and its statements; the final `COMMIT` is bounded by a separate **hard timer** of the same duration. If the commit does not settle before that timer, the call resolves as `{ ok: false, error: { message: 'COMMIT outcome unknown', kind: 'tx', code: 'COMMIT_TIMEOUT' } }` — an **ambiguous outcome**: the server may already have committed, so a retry after it must be idempotent. An external `signal` aborts the transaction at any point, including mid-commit, and ends it as `{ kind: 'aborted' }` (or `code: 'COMMIT_ABORTED'` once the `COMMIT` was already sent); there too the commit may already have landed. A commit failure the server reports unambiguously — for example PostgreSQL answering `COMMIT` with the `ROLLBACK` tag (a transaction already in a failed state) — resolves as `{ kind: 'tx', code: 'COMMIT_ROLLED_BACK' }`: the database rolled the transaction's changes back, but that undoes only the database — the callback's external effects (already-sent messages included) are not undone — so a retry is not safe by the rollback alone; re-run the callback only after accounting for those effects. `COMMIT_ROLLED_BACK` is one recognized unambiguous case, not the only way a commit can fail unambiguously. The same applies to `execStream`: its DML is auto-committed — Oracle and Firebird explicitly, once all result sets are read; PostgreSQL and MSSQL by the driver's default, without an adapter-managed transaction — so an abort after the statement was sent does not guarantee a rollback (see the adapter notes). A retry after an aborted or timeout commit must consider the external effects of the statement, even if the database rolled back the changes.

PostgreSQL and Oracle take a connection from the pool for the transaction and release it back afterwards, on the commit and rollback paths alike. MSSQL opens its own dedicated `ConnectionPool` per transaction and closes it when the transaction finishes, whichever way it ends. Firebird opens its own attach (it has no pool). Firebird runs with `READ COMMITTED` isolation; the other adapters use the driver default.

Statements inside one transaction are not safe to run in parallel: `exec` is bound to a single connection, and the adapters behave differently — MSSQL rejects a second concurrent request («another request in progress»), PostgreSQL queues it, Oracle serializes it. `await` each `exec` before starting the next.

### `ping`

```ts
const result = await db.ping() // TResult<null, TDbError>
```

A minimal read-only query that needs no privileges on the application's tables — only connection privileges and access to the system objects it uses; returns `{ ok: true, result: null }` on success. Useful for waiting for the database to come up — it accepts the same `options` (`signal`, `firstDataTimeoutMs`, `idleTimeoutMs`) as `exec`, so pass a bounded timeout. `firstDataTimeoutMs` bounds the first-data wait of the ping query itself, not the total call time — connection acquisition is counted within it, while driver loading and a possible liveness probe (which has its own 5-second deadline) run before it and are not covered by it; to bound the entire wait, pass an external `signal`. Firebird's driver has no attach timeout of its own, so a `ping` against an unreachable Firebird host is cut off by whichever bound comes first — the connection's `connectTimeout` (see Connection fields) or the call's `firstDataTimeoutMs` (10 minutes by default). This bound is the default, not a guarantee: with `firstDataTimeoutMs: 0` and a `connectTimeout` of `0` or unset, both deadlines are off and the `ping` can hang. The ping does not require access to tables or schemas, but may require read access to system tables or objects, such as `rdb$database` on Firebird or `dual` on Oracle.

### `version`

```ts
const result = await db.version() // TResult<string, TDbError>
```

Queries the server version string, accepting the same `options` as `exec`. On Oracle the `v$version` banner reads `SYS.V_$VERSION`, so the primary query needs read access to that view — `SELECT_CATALOG_ROLE` is one way to get it, a direct grant on the view another. If that primary query fails, the adapter falls back to `PRODUCT_COMPONENT_VERSION`, which any user can read. The fallback is a query of its own, so its `firstDataTimeoutMs`/`idleTimeoutMs` start afresh: each attempt is bounded by its own timers, but there is no single timer covering the whole call — the primary and fallback requests each get their own phase deadlines, and driver loading plus the liveness ping fall outside them. When both fail, the returned error is the primary one with the fallback's own code and message appended to `message` (the error's `code`/`kind` stay the primary's). A query for version information may require access to system tables or objects, such as `SYS.V_$VERSION` on Oracle, rather than just the presence of the role.

### `close`

```ts
await db.close()
```

Releases the driver's connection pool (mssql/pg/ora). Firebird has no pool — each attach is closed by its own query, so `close()` is a no-op there.

### `kind` / `title` / `user`

```ts
db.kind()   // 'pg' | 'mssql' | 'ora' | 'fb'
db.title()  // e.g. "localhost:5432 [mydb]"
db.user()   // e.g. "admin"
```

`kind` is the discriminator of the active connection (`TDbKind`); `title` and `user` are a human-readable description for log output.

The standalone helpers `dbTitle` and `dbUser` derive the same strings from a `TConnectionParam` without opening a connection (so they never load a driver module):

```ts
import { dbTitle, dbUser } from 'vv-db-connection'
dbTitle(connection) // "localhost:5432 [app]"
dbUser(connection)  // "admin"
```

For a connection whose `kind` this package does not know (such an object is accepted at runtime), `dbTitle` returns just the kind string and `dbUser` returns an empty string — there is no endpoint to report.

### `meta` — database catalog

`db.meta` exposes read-only catalog metadata through one bound object. Every method returns a `TResult` (`{ ok: true, result }` or `{ ok: false, error }`) — execution errors are returned as a `TDbError`, never thrown, consistently with `exec`/`version`/`ping`. The only exceptions are invalid arguments, which reject the promise with a `TypeError` before any query runs — the catalog methods are `async`, so the `TypeError` arrives as a rejection, not a synchronous throw (`await` the call, or `catch` its promise, rather than wrapping an unawaited call in `try/catch`). Results are returned in a deterministic order: by `name`, or by `schema` then `name` where the object has both. For a connection with an unknown `kind`, every method answers `{ ok: false, error: { kind: 'connect', ... } }` (there is no catalog to read), just as `exec`/`version`/`ping` do.

```ts
const db = new DbConnection(connection)

const schemas   = await db.meta.listSchemas()                       // TResult<string[], TDbError>
const tables    = await db.meta.listTables({ schema })               // TResult<TableRef[], TDbError>
const views     = await db.meta.listViews({ schema })                // TResult<TableRef[], TDbError>
const desc      = await db.meta.describeTable({ schema, table })     // TResult<TableDescription, TDbError>
const fks       = await db.meta.listForeignKeys({ schema, table })   // TResult<ForeignKey[], TDbError>
const indexes   = await db.meta.listIndexes({ schema, table })       // TResult<IndexInfo[], TDbError>
const cons      = await db.meta.listConstraints({ schema, table, type }) // TResult<ConstraintInfo[], TDbError>
const routines  = await db.meta.listRoutines({ schema, kind })       // TResult<RoutineRef[], TDbError>
const triggers  = await db.meta.listTriggers({ schema, table })      // TResult<TriggerInfo[], TDbError>
const sequences = await db.meta.listSequences({ schema })            // TResult<SequenceRef[], TDbError>
```

All options are optional except `table` in `describeTable`/`listIndexes`/`listConstraints`. `schema` filters the list to one schema (or, in `describeTable`/`listIndexes`/`listConstraints`, `null` means the default schema `dbo`/`public` for mssql/pg — the resolved schema is returned — ). On Oracle, `null` searches across owners without a filter and requires an unambiguous match — `AMBIGUOUS_OBJECT` when several owners have the same name; Firebird has no schemas, so the argument is ignored there. `type` narrows `listConstraints` to `'primary_key' | 'unique' | 'check'`; `kind` narrows `listRoutines` to `'procedure' | 'function'`. Every method accepts `{ signal }` (an `AbortSignal`), forwarded to the underlying `exec`.

`describeTable` answers `{ ok: false, error: { message: 'no such object: …', kind: 'query', code: 'NO_SUCH_TABLE' } }` when the catalog has no such table/view — a typo in the name is not silently reported as an existing object with zero columns. The list methods return an empty array for a name that matches nothing — except on Firebird, where `listIndexes`, `listConstraints`, `listForeignKeys` and `listTriggers` with a `table` filter resolve the relation name first and answer the same `NO_SUCH_TABLE` error for a table that does not exist, and on Oracle, where `describeTable`, `listIndexes` and `listConstraints` resolve the name to one catalog object first and answer `NO_SUCH_TABLE` for a missing object or `AMBIGUOUS_OBJECT` when several distinct objects match (a filter for a concrete table that is not there is a caller's typo, not an honest empty list).

The shapes (`TableRef`, `TableDescription`, `ColumnInfo`, `ForeignKey`, `IndexInfo`, `ConstraintInfo`, `RoutineRef`, `TriggerInfo`, `SequenceRef`) are exported as types. Firebird has no schemas, so `listSchemas()` returns `[]` and the schema-bearing results use `null`.

### `IDbAdapter` (low-level adapter contract)

`IDbAdapter` is exported for the rare caller that needs the adapter behind `DbConnection` — typically to mock it in tests. `DbConnection` is the intended surface: it picks the adapter from `connection.kind`, loads the driver lazily, and enforces the stream contract — exactly one `finish` per call, which carries a synchronous throw from any consumer event handler except the terminal `finish` handler (whose throw is swallowed because the finish is already delivered). Handlers must be synchronous: the facade does not await a returned promise (no backpressure), but it does catch a rejection of that promise and, when it lands before the terminal event, ends the call early with an error — the same as a synchronous throw — and it can end a valid call early on an abort during the connection check. The adapter itself catches only the `finish` handler's throw: a throw from a `row`/`schema`/`rowsAffected`/`outParams` handler on a directly-built adapter is not caught and escapes into the driver's event emitter as an uncaught exception. An adapter implements `versionQuery`, `pingQuery`, `execStream`, `execTxDynamic` and `close` (plus the optional `versionFallbackQuery`); building one directly still gets its config validated in the adapter's own constructor, exactly as `DbConnection` does (no separate manual re-validation). The one-`finish` guarantee applies to every call that passes validation — including a call aborted during the connection check, which the facade ends early with a single `finish` carrying the abort error. Calls with invalid timeouts or other parameters reject before the stream begins, so only validated calls carry the guarantee.

## Query parameters

The query methods — `exec`, `execStream` and the `exec` passed to a transaction callback — accept named parameters in `:name` syntax, regardless of the underlying driver. Each adapter translates them to the driver's native format:

| Driver     | Native format                        | Notes |
|------------|--------------------------------------|-------|
| MSSQL      | `@name` (mssql `request.input`)      | `:name` converted to `@name` |
| PostgreSQL | `$1, $2, …`                          | same `:name` used multiple times maps to the same `$N` |
| Oracle     | `:name` (native bind)                | passed as a named bind object |
| Firebird   | `?` (positional)                     | replaced in left-to-right order of appearance |

In every dialect a `:name` inside a string literal, a quoted identifier or a comment is left as plain text — placeholder scanning skips those. A backslash is an ordinary character in all four dialects (there is no backslash escaping), so `WHERE path = 'C:\' AND id = :id` keeps the string intact and still binds `:id`; only PostgreSQL `E'...'` strings treat a backslash as an escape and are parsed with their own rules — this assumes PostgreSQL's `standard_conforming_strings = on` default, under which a plain `'...'` literal keeps `\` ordinary; with `standard_conforming_strings = off` the server treats `\` inside ordinary literals as an escape and may read the example above differently — and the placeholder scanner itself can mistake an escaped quote for the end of the literal and mis-parse a following `:name`, so `standard_conforming_strings = on` is required for correct substitution in plain literals. Oracle `q'[...]'` alternative quoting is recognised too. PostgreSQL dollar-quoted strings (`$$...$$` or `$tag$...$tag$`) are recognised only by the PostgreSQL adapter — in MSSQL, Oracle and Firebird `$` is an ordinary character, so a `$` inside an identifier there stays literal. In a Firebird `EXECUTE BLOCK` only the header — everything up to the `AS` that closes it — is treated as placeholders; past that begins PSQL, where `:name` refers to a local variable or a block parameter and is passed through untouched. MSSQL's bracket-quoted identifiers (`[a:b]`) are also left untouched, but only by the MSSQL adapter — PostgreSQL, Oracle and Firebird treat brackets as ordinary SQL rather than identifier quotes, so a placeholder inside brackets still binds there. The `ARRAY[:a, :b]` constructor form is PostgreSQL-only: in PostgreSQL it binds both `:a` and `:b`; Oracle and Firebird have no such array constructor, so recognising the placeholders does not by itself make the expression valid SQL for those dialects. PostgreSQL is the exception for what a bound colon inside brackets means: there `:` is the array-slice separator (`arr[:i]` is a slice from the array's actual lower bound — not necessarily 1 — up to `i`), so binding a parameter into a subscript position (`arr[:i]` → `arr[$1]`) selects a single element, not a slice up to that bound. To bind an index unambiguously, parenthesize it — `arr[(:i)]` → `arr[($1)]` — and to bind a slice bound, keep the `:` separator literal and bind only the bound itself, separated from the `:` so it is not swallowed — `arr[: (:i)]` → `arr[: ($1)]` (the first `:` stays the slice separator, the second introduces the parameter).

A parameter's SQL type is normally inferred from its JS `value`. To pin the exact type, pass `type` with a driver-native type name:

```ts
{ name: 'at', value: new Date(), type: 'DateTime2' } // mssql: DateTime2, not the precision-losing DateTime
{ name: 'n',  value: 123,         type: 'NUMBER' }    // oracle: number (a string value would fail the bind with NJS-011)
```

`type` is honoured by MSSQL (`sql.TYPES` names) and Oracle (`VARCHAR2`, `NVARCHAR2`, `CHAR`, `NUMBER`, `DATE`, `TIMESTAMP`, `CLOB`, `BLOB`, `RAW`, `BOOLEAN`, `JSON`). PostgreSQL and Firebird infer from the JS value and ignore it. An unknown type name throws before the query is sent in MSSQL and Oracle (the adapters that map `type`); PostgreSQL and Firebird never read it, so nothing is thrown there.

`direction` makes a bind `out`/`inout`. Only Oracle supports it: `oracledb` maps it to `BIND_OUT`/`BIND_INOUT` and the returned value lands in `TDbRes.outParams` (keyed by parameter name). A pure `out` parameter omits `value` (there is nothing to send); `inout` keeps it as the input value. Both need `type` — the driver has no type to allocate the out buffer with — and the other adapters reject the direction rather than silently binding `undefined`.

A placeholder with no matching parameter is an error in every adapter: the query is rejected client-side with `param not found` before it is sent, instead of letting the server answer an opaque bind error. Extra parameters that the SQL does not mention are ignored by PostgreSQL, Oracle and Firebird; MSSQL validates and binds the whole array (it accepts native `@name` as well as `:name`), so an unused parameter with a bad `type` or an unsupported `direction` still throws before the query is sent.

Firebird uploads a `Buffer` (or string) value to a `BLOB` column automatically, so LOBs work with no extra setup on the way in. Reading a `BIGINT` beyond 2^53 back exactly needs `numericMode: 'string'` (or `'safe'`) on the connection; the default `'lossy'` decodes through `Number` and silently rounds — for `BIGINT` above 2^53 and for fractional `NUMERIC`/`DECIMAL` of any size, since JS `Number` cannot represent most decimal fractions exactly (`0.1` is not exact). The driver's `INT128` codec exists but applies to Firebird 4.x, which the package does not target (Firebird 3.x has `BIGINT` only).

## Data types

```ts
type TDbErrorKind = 'connect' | 'query' | 'tx' | 'user' | 'timeout' | 'aborted'
type TDbError = {
  message: string
  code?: string   // driver code: SQLSTATE (pg), ORA-xxxxx / NJS-xxxx (ora), SQL Server number (mssql), gdscode (fb)
                  // — or a synthetic code the library emits: 'TIMEOUT', 'ABORTED', 'COMMIT_ABORTED', 'COMMIT_TIMEOUT', 'COMMIT_ROLLED_BACK', 'FB_CONN_LOST', 'NO_SUCH_TABLE', 'AMBIGUOUS_OBJECT', 'NO_VERSION'
  kind: TDbErrorKind
  stack?: string  // the underlying Error's stack, when the failure came from a real Error (a driver throw)
}

type TDbKind = 'mssql' | 'pg' | 'ora' | 'fb' // the connection discriminator (db.kind())

type TDbCol = {
  name: string
  kind: string      // driver-specific type name
  len?: number
  scale?: number
  precision?: number
}

type TDbRes = {
  schema: TDbCol[]
  rows: Record<string, unknown>[]
  rowsAffected?: number // a DML's affected-row count per the database's rules (not necessarily rows whose values changed); unset for SELECT
  outParams?: Record<string, unknown> // Oracle out/inout bind values, keyed by param name
}

type TDbStreamEvent =
  | { kind: 'schema'; schema: TDbCol[] }
  | { kind: 'row'; row: Record<string, unknown> }
  | { kind: 'rowsAffected'; count: number }
  | { kind: 'outParams'; params: Record<string, unknown> }
  | { kind: 'finish'; error?: TDbError }

type TExecOptions = {
  signal?: AbortSignal
  firstDataTimeoutMs?: number // 0 = no deadline for this phase
  idleTimeoutMs?: number      // 0 = no deadline for this phase
}

type TDbParam = {
  name: string
  value?: unknown
  type?: string      // forces a driver-native type name; firebird and postgres infer from the value
  direction?: 'in' | 'out' | 'inout' // 'out'/'inout' are Oracle-only
}

type TTxOptions = {
  timeoutMs?: number // transaction deadline; 0 or omitted — no deadline
  signal?: AbortSignal
}

type TDbTxResult = { rows: Record<string, unknown>[]; rowsAffected?: number; outParams?: Record<string, unknown>; implicitResults?: TDbRes[] }
type TDbTxExec   = (query: string, params: TDbParam[]) => Promise<TDbTxResult>
type TDbTxCb<T = void> = (exec: TDbTxExec, signal: AbortSignal) => Promise<T>
```

Every failure returned in a `TResult` or the `finish` event is a `TDbError`: `kind` says what happened (`connect` — could not open the connection, `query` — the query failed, `tx` — `BEGIN`/commit failed or the commit's outcome is unknown, `user` — the callback threw its own error, `timeout` — no data in time or the transaction's overall deadline expired while statements were still running, `aborted` — an external `signal` fired), `code` carries the driver's own error code — or a synthetic one the library emits (`TIMEOUT`, `ABORTED`, `COMMIT_ABORTED`, `COMMIT_TIMEOUT`, `COMMIT_ROLLED_BACK`, `FB_CONN_LOST`, `NO_SUCH_TABLE`, `AMBIGUOUS_OBJECT`, `NO_VERSION`) — and `message` the human text. Argument validation is the exception: programming errors (an invalid pool size or `connectTimeout`, a negative/`NaN`/infinite deadline) throw a `TypeError` before a query runs, rather than returning a `TDbError`. Failures are told apart by `code`/`kind`, not by parsing `message`.

Unlike `exec`, a statement inside a transaction returns a single set of rows — no schema and no multi-result-set handling, apart from Oracle `implicitResults`, which arrive as separate `{ schema, rows }` sets (see `execTxDynamic`). That single set is the first result set: on a multi-result-set statement only the first recordset is kept and the rest are dropped. A DML statement reports `rowsAffected` even when 0 rows matched (`0`, not unset); a mixed batch (a DML followed by a `SELECT`) reports only the DML's count, since the `SELECT`'s returned rows are not a "rows affected" count. On MSSQL, `SET NOCOUNT ON` suppresses the per-statement count. Both `execStream` and a transaction statement (`execTxDynamic`) stream the result and tell `SELECT` from DML per statement (by the `recordset`/`row`/`rowsaffected` event order), so a NOCOUNT-suppressed `SELECT` no longer hides a following DML's `rowsAffected`. The one case that stays indistinguishable is a NOCOUNT-suppressed `SELECT` followed by a DML that changes exactly as many rows as the `SELECT` returned: it resolves to the `SELECT` — a documented edge case.

## Adapter notes

**MSSQL** — `request.stream = true`, rows delivered via events without driver-side buffering. One `ConnectionPool` per `DbConnection`, created lazily and reused across queries (a transaction opens its own pool — see `execTxDynamic`). `connectTimeout` drives tedious `connectionTimeout` and the tarn pool's `acquireTimeoutMillis`/`createTimeoutMillis`; without it, tedious still defaults to its own 15 s connectionTimeout, while a request for a slot from an exhausted pool waits for the first-data deadline (`firstDataTimeoutMs`, 10 minutes by default) or an earlier driver timeout — the slot is acquired before any data arrives, so the 12-hour `idleTimeoutMs` does not bound it. With `SET NOCOUNT ON` the per-statement affected-row count is suppressed, so `execStream` and the transaction path both tell a `SELECT` from a DML by the per-statement event order (`recordset`/`row`/`rowsaffected`) rather than by the driver's buffered `rowsAffected`/`recordsets` bookkeeping — a NOCOUNT-suppressed `SELECT` followed by a DML that changes exactly as many rows as the `SELECT` returned is indistinguishable and resolves to the `SELECT` (an edge case). A statement inside a transaction that goes silent — the driver emits no `recordset`/`row`/`rowsaffected` and no `'done'` — for longer than the transaction's `timeoutMs` (or 15 s when the transaction has no deadline) is cut off: the connection is torn down and the call reports `kind: 'query'`. The cut-off is a liveness watchdog re-armed on every such event, so a still-streaming batch never trips it. The watchdog only governs silence: it is separate from the transaction's overall `timeoutMs` deadline, which events do not extend — an active batch that outlives the deadline still ends with `kind: 'timeout'` (the watchdog's own trip reports `kind: 'query'`).

**PostgreSQL** — a `pg.Pool` per `DbConnection`. Parameterized queries stream rows via `pg.Query` (`'row'` event) without buffering. Any query with no parameters — an unparameterized `SELECT * FROM big` or a multi-statement string — goes through the simple query protocol (rows arrive as separate messages), and the adapter's current unparameterized path buffers the whole result in memory; for a single statement, bind one `:name` to a parameter to force the streaming path (a parameterized multi-statement string is rejected by PostgreSQL, so it cannot be forced to stream). A backend does not notice its client is gone until it has something to send, so an aborted query is cancelled from a connection of its own (`pg_cancel_backend`), which needs the same role and a spare connection slot. A client whose socket was ripped is dropped from the pool and keeps a no-op `'error'` listener: the torn-down socket emits `'error'` asynchronously, after the adapter removed its own listener, and the pool only listens on idle clients — without the stub that late event would be unhandled and throw.

**Oracle** — `conn.queryStream()` with `OUT_FORMAT_OBJECT` for `SELECT`/`WITH` (leading whitespace and comments are ignored when routing), rows arrive as plain objects; DML and PL/SQL go through `conn.execute()` with `autoCommit: false` and are committed explicitly once all result sets are read — an abort that lands before the commit leaves the change uncommitted, and a `COMMIT` the server rejects surfaces as a `tx` error — but the rejection alone does not confirm a rollback: the uncommitted changes may remain in the still-open transaction until an explicit `ROLLBACK` or session end. Whether a retry is then safe depends on the error's code and on any side effects the operation already had (`kind: 'tx'` itself does not say a retry is safe; a commit that times out ends as `COMMIT_TIMEOUT`, an ambiguous outcome that may have landed; see the transaction notes). This explicit commit covers only ordinary transactional DML the adapter manages: Oracle commits DDL implicitly on its own (`autoCommit: false` does not stop a `CREATE`/`DROP`/`ALTER` from committing), and a PL/SQL block can commit by itself with an explicit `COMMIT` — those commits are not undone by a later abort. Connections come from an `oracledb` pool (`createPool`, sized via `poolMin`/`poolMax`/`poolIncrement`/`queueTimeout`) and are released back in a `finally` block — on the normal and plain-error paths. On an abort (deadline or external signal) an operation that is actually running on the connection — a statement or the `COMMIT` — is interrupted (`break()`) and the connection is closed back to the pool; when the abort lands between statements (nothing in flight), the connection is released without a `break()`, since `break()` on an idle connection would leave the session cancelled and its next statement answering `ORA-01013`. A close that still fails is dropped (`close({ drop: true })`), discarding the session rather than leaking the pool slot.

**Firebird** — `node-firebird` has no streaming API; the adapter drives the low-level `Transaction`/`Statement` wire API directly, so a single prepared statement serves the column schema, the streamed rows and the affected-row count (the high-level `sequentially()` re-prepares internally and cannot do all three). The column schema comes from the statement's describe (`newStatement`), so it carries the real driver type names and is emitted even for an empty result — never inferred from the first row. DML reports `rowsAffected` from the statement's record counts (`isc_info_sql_records`). Like Oracle, a DML statement is committed explicitly (`COMMIT`) once all result sets are read — PostgreSQL and MSSQL leave a standalone statement to the driver's auto-commit, without an adapter-managed transaction. Text blobs (`SUB_TYPE 1`) are fetched as text (`blobAsText`); binary blobs (`SUB_TYPE 0`) are materialized into a `Buffer` before the connection is released, so the value stays usable after the query (an unreadable binary blob is rejected explicitly). A lost connection ends the query with `fb: connection lost`: on a closed socket the driver would quietly attach anew and leave the read waiting for an answer that never comes, so that reconnect is cancelled and the driver's `error` / `reconnect` events are taken as the same loss.

The Firebird adapter patches one `node-firebird` internal (the wire-protocol `attach`) to stop a failed attach from leaking the TCP socket — see the note block at the top of `src/db/adapters/fb.ts` for the full rationale.

## License

MIT
