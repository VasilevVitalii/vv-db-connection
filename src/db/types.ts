// A query/transaction parameter. The driver infers the SQL type from `value` unless
// `type` forces a driver-native type name (mssql: 'DateTime2', 'NVarChar', ...; oracle:
// 'NUMBER', 'VARCHAR2', 'DATE', 'CLOB', ...). Forcing it pins the exact bind type - e.g.
// a Date would otherwise arrive as mssql DateTime (which rounds to ~3.33 ms ticks and so
// loses millisecond precision) and a
// long string as NVarChar. firebird and postgres infer from the JS value and ignore `type`.
export type TDbParam =
	// The default direction is 'in': value may be omitted (e.g. a bare NULL), and type is
	// optional because the driver infers it from the value (mssql/oracle) or ignores it
	// (firebird/postgres).
	| { name: string; direction?: 'in'; value?: unknown; type?: string; maxSize?: never }
	// A pure out parameter sends no input value; type is required so the driver has a type
	// to allocate the output buffer with. value must be omitted (never on an OUT bind).
	| { name: string; direction: 'out'; type: string; value?: never; maxSize?: number }
	// inout sends the value as input and receives the result in TDbRes.outParams; both the
	// input value and the type (for the output buffer) are required. maxSize (OUT/INOUT only)
	// sizes the driver's output buffer for strings/RAW - the 200-byte default is Oracle's
	// (oracledb), so a larger result must opt in there; other drivers ignore it or size their
	// own buffers.
	| { name: string; direction: 'inout'; type: string; value: unknown; maxSize?: number }

export type TDbCol = {
	name: string
	kind: string
	len?: number
	scale?: number
	precision?: number
}

export type TDbRes = {
	schema: TDbCol[]
	rows: Record<string, unknown>[]
	// DML statements (INSERT/UPDATE/DELETE) carry how many rows the database reported as
	// affected, by that database's own counting rules (e.g. pg counts an UPDATE that assigns
	// unchanged values as affected); SELECT results leave it unset.
	rowsAffected?: number
	// Output (and input/output) parameter values, keyed by parameter name, for the drivers
	// that support them: for Oracle these come from oracledb outBinds. Statements with no
	// output parameters leave it unset.
	outParams?: Record<string, unknown>
}

// A structured error: `kind` tells what happened, `code` keeps the driver's own code
// (SQLSTATE for pg, ORA-xxxxx / NJS-xxxx for oracle, SQL Server number for mssql,
// gdscode for firebird), and `message` is the human text. Two failures are told apart by
// `code`/`kind`, not by parsing `message`. The library itself also emits a small fixed
// set of synthetic codes (never a driver code): 'TIMEOUT' (deadline/idle expiry),
// 'ABORTED' (an external abort before the COMMIT was sent), 'COMMIT_ABORTED' (an external
// abort after the COMMIT was sent - the outcome is unknown), 'COMMIT_TIMEOUT' (the commit
// deadline fired and the outcome is unknown), 'COMMIT_ROLLED_BACK' (pg answered COMMIT
// with the ROLLBACK tag: the transaction was in a failed state and nothing was applied),
// 'FB_CONN_LOST' (a firebird connection died mid-work), 'CONNECTION_LOST' (a pg
// connection died mid-transaction before COMMIT was sent, so nothing was committed),
// 'NO_SUCH_TABLE' (describeTable
// found no such table/view), 'AMBIGUOUS_OBJECT' (describeTable matched the same object
// name in several schemas) and 'NO_VERSION' (version() got no row back). In a transaction:
// 'tx' is the begin/commit itself failing, 'query' is a statement failing, 'user' is the
// transaction callback's own code throwing - so a retry loop can tell "my bug" from "the
// database said no".
// The single source for the kind literals. isDbError (helpers.ts) checks membership
// against this array, so a kind added here is recognised there automatically instead of
// the two hand-duplicated lists drifting apart (an unknown kind used to fall through to
// 'user' silently).
export const DB_ERROR_KINDS = Object.freeze(['connect', 'query', 'tx', 'user', 'timeout', 'aborted'] as const)
export type TDbErrorKind = (typeof DB_ERROR_KINDS)[number]
export type TDbError = {
	message: string
	code?: string
	kind: TDbErrorKind
	// The underlying Error's stack, when the failure came from a real Error object (a
	// driver throw). Synthetic errors (a deadline, a missing driver) carry none, so the
	// field stays optional. Read it from a narrowed error: `if (!res.ok) res.error.stack`.
	// A bare `catch (e) { e.stack }` does not compile under useUnknownInCatchVariables,
	// where the caught value is `unknown` until narrowed.
	stack?: string
}

// The uniform result envelope for exec/execTxDynamic/version/ping: `ok` discriminates,
// `result` carries the value on success, `error` is a TDbError on failure. The error
// type is generic so a caller can narrow it to a stricter shape. Defined here (not in
// tresult.ts) so types.ts and tresult.ts no longer import each other in a cycle.
export type TResult<T, E = TDbError> = { ok: true; result: T } | { ok: false; error: E }

// Per-call knobs for exec/execStream: an external AbortSignal to cancel the query, and
// how long it may stay silent before the first data and between portions (milliseconds).
export type TExecOptions = {
	signal?: AbortSignal
	firstDataTimeoutMs?: number
	idleTimeoutMs?: number
}

// Per-transaction knobs for execTxDynamic: a deadline and an external AbortSignal. The
// deadline fires the same teardown a timeout does; the signal cancels the transaction
// from outside, exactly as TExecOptions.signal cancels a query.
export type TTxOptions = {
	timeoutMs?: number
	signal?: AbortSignal
}

export type TDbStreamEvent =
	| { kind: 'schema'; schema: TDbCol[] }
	| { kind: 'row'; row: Record<string, unknown> }
	| { kind: 'rowsAffected'; count: number }
	| { kind: 'outParams'; params: Record<string, unknown> }
	| { kind: 'finish'; error?: TDbError }

export type TDbTxResult = {
	rows: Record<string, unknown>[]
	// DML only, like TDbRes.rowsAffected: a SELECT leaves this unset — its row
	// count is not a "rows affected" count.
	rowsAffected?: number
	outParams?: Record<string, unknown>
	// Oracle PL/SQL with DBMS_SQL.RETURN_RESULT returns extra result sets in
	// res.implicitResults; each surfaces as its own schema+rows. The statement's main
	// result stays in `rows`/`rowsAffected` (both empty/undefined for such a block).
	implicitResults?: TDbRes[]
}
// Runs one statement inside the transaction. After the transaction's signal is
// aborted the connection is being torn down hard, so exec() rejects with the abort
// error instead of running on a dead socket - the body can `.catch()` it and bail.
//
// The managed transaction covers only the SQL you pass to exec(): if a statement (or
// the server code it invokes - a PL/SQL block, a stored procedure) itself issues COMMIT
// or ROLLBACK, it ends the transaction on its own terms: COMMIT fixes the changes made so
// far, a full ROLLBACK undoes them, and both close the transaction the library opened. DDL
// may also end the transaction implicitly, but whether it does depends on the DBMS and the
// specific statement: Oracle commits on DDL, whereas a plain CREATE TABLE in PostgreSQL is
// transactional and rolls back with the enclosing transaction. In all these cases the
// library's later rollback cannot undo what the statement itself already ended, so there is
// no atomic-rollback guarantee for such statements.
export type TDbTxExec   = (query: string, params: TDbParam[]) => Promise<TDbTxResult>
// The transaction body. Its resolved value is carried out of execTxDynamic as the
// result's `result`, so a value computed inside the transaction (a new id, a computed
// total) does not need a closure to escape. After `signal` is aborted (deadline or
// external) the body MUST stop calling `exec()` - it rejects - and any value it
// resolves is ignored (the race is already settled).
export type TDbTxCb<T = void> = (exec: TDbTxExec, signal: AbortSignal) => Promise<T>

// The adapter contract behind DbConnection. Consumers are expected to go through
// DbConnection, which picks the adapter from connection.kind, loads the driver lazily and
// wraps the stream contract (one finish per call, and it contains a throw from ANY
// consumer event handler). The adapter itself contains only the finish handler's throw -
// row/schema/rowsAffected/outParams handlers are not contained, see execStream below. An adapter may be
// built directly only for tests/mocks or by code that re-implements those guarantees
// itself. Validation of the connection settings (connect timeout, Oracle pool sizing,
// Firebird numericMode, and any other driver-specific knob) is deliberately duplicated
// in each adapter's constructor so a directly-constructed adapter rejects bad config
// before its driver is loaded, exactly as DbConnection does.
export interface IDbAdapter {
	versionQuery(): string
	// A second query to try when versionQuery() is not reachable (Oracle: v$version is
	// not visible without SELECT_CATALOG_ROLE, but PRODUCT_COMPONENT_VERSION is public).
	versionFallbackQuery?(): string
	pingQuery(): string
	// signal: the caller has given up on the query - tear the connection down without
	// waiting for the server. Events that still come after it are not looked at.
	// Validation errors (unknown placeholders, malformed params) are reported through
	// the callback as a finish with kind 'query', BEFORE the connection is taken.
	// The stream contract is: resolve() only after the callback received exactly one
	// finish; reject() is reserved for adapter/driver crashes the caller did not cause.
	// A throw from the finish handler is swallowed by the adapter and never rejects the
	// call nor reaches the driver's EventEmitter. Throws from the row/schema/rowsAffected/outParams events
	// are NOT contained here: a directly-built adapter lets them escape into the driver's
	// event emitter (an uncaught exception), the same as the driver would on its own.
	// Containing every event is DbConnection's job - it wraps each one - not the adapter's.
	execStream(query: string, params: TDbParam[], callback: (event: TDbStreamEvent) => void, signal?: AbortSignal): Promise<void>
	// Runs cb inside a transaction. The body's exec() rejects once signal is aborted
	// (deadline or external abort), and a body result arriving after abort is ignored.
	execTxDynamic<T = void>(cb: TDbTxCb<T>, timeoutMs?: number, signal?: AbortSignal): Promise<TResult<T, TDbError>>
	close(): Promise<void>
}

// The adapter contract the facade consumes internally: IDbAdapter with an extra onCommitting
// hook on execStream. The adapter calls onCommitting() right before it sends COMMIT, so the
// facade can remap an abort/deadline during that phase to COMMIT_ABORTED / COMMIT_TIMEOUT.
// It is deliberately a separate type - consumers of the public IDbAdapter never see the hook,
// and the stream callback type stays exactly TDbStreamEvent (no internal marker leaks into the
// public event contract).
export type IDbAdapterInternal = Omit<IDbAdapter, 'execStream'> & {
	execStream(query: string, params: TDbParam[], callback: (event: TDbStreamEvent) => void, signal?: AbortSignal, onCommitting?: () => void): Promise<void>
}
