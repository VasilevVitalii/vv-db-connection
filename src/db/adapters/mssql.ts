import sql from 'mssql'
import type { ISqlType } from 'mssql'
import type { IDbAdapterInternal, TDbCol, TDbError, TDbParam, TDbStreamEvent, TDbTxCb, TDbTxResult } from '../types'
import type { TConnMssql } from '../connection'
import type { TResult } from '../../tresult'
import { mapPlaceholders, maskBlockComments, SQL_ATOM_MSSQL, lineCommentEnd } from '../placeholders'
import { toDbError, isDbError, withTxTimeout, abortError, assertTimeoutMs, awaitWithSignal, onAbort as addAbortListener } from '../helpers'

// The done-watchdog window for a transaction exec with NO deadline (a bare
// execTxDynamic). Aligns with the driver's own default requestTimeout (15s — see
// mssql/lib/tedious/connection-pool.js): a statement that has gone totally silent for
// that long is treated as dead, so a transaction can never strand forever waiting for
// 'done'. When a deadline is set it overrides this value — see the exec closure.
const MSSQL_TX_DONE_WATCHDOG_FALLBACK_MS = 15_000

// Upper bound for a rollback on the transaction's own connection: rollback should be a
// single quick round-trip, so a server that has stopped answering must not hold the
// transaction (and its caller) forever behind a graceful ROLLBACK that never completes.
const MSSQL_ROLLBACK_TIMEOUT_MS = 15_000

// Fallback for a hung BEGIN TRANSACTION in a bare execTxDynamic (no deadline, no external
// abort): the driver's requestTimeout is disabled (buildPoolConfig sets requestTimeout: 0),
// so a server that never answers BEGIN would pin the call forever. Firing tears the
// borrowed connection down (BEGIN was sent but never acknowledged, so a rollback on the
// half-begun connection is pointless).
const MSSQL_TX_BEGIN_WATCHDOG_FALLBACK_MS = 15_000

// Fallback for a hung COMMIT under the same no-deadline/no-abort conditions. An
// unacknowledged COMMIT is ambiguous (the server may already have applied it), so the
// fallback reports COMMIT_TIMEOUT - never 'timeout' - and force-releases the connection.
const MSSQL_TX_COMMIT_WATCHDOG_FALLBACK_MS = 15_000

// Upper bound for the @@TRANCOUNT read that guards COMMIT (scan-20261206-0004 #9): a probe
// SELECT on a server that has gone silent would otherwise pin a bare execTxDynamic (no
// deadline, no abort) forever BEFORE the COMMIT watchdog could bound the commit itself. A
// timed-out read means the probe SELECT is still active on the connection, so the caller
// tears the session down and fails BEFORE entering the COMMIT phase — a subsequent COMMIT
// would be refused by the driver for the active request and misreported as "COMMIT sent"
// (scan-20261206-0005 #4).
const MSSQL_TX_TRANCOUNT_READ_TIMEOUT_MS = 15_000

// Marker for the COMMIT fallback watchdog (no deadline, no answer). It must be
// distinguishable from a driver/transport error so the catch reports COMMIT_TIMEOUT
// (ambiguous) instead of COMMIT_ABORTED, and from a server error number.
class MssqlCommitFallback extends Error {
	constructor() { super('mssql: COMMIT did not finish within the fallback watchdog') }
}

// Marker for the @@TRANCOUNT probe's own timeout (the timer that bounds a hung probe SELECT
// before COMMIT). Unlike a plain failed read — which is "no evidence of nesting" and falls
// through to the bounded COMMIT — a timed-out read means the probe SELECT is STILL ACTIVE on
// the transaction's connection: a subsequent COMMIT would be refused by the driver for that
// active request and misreported as if COMMIT had been sent. The caller must tear the session
// down and fail BEFORE entering the COMMIT phase (scan-20261206-0005 #4).
class MssqlTranCountProbeTimeout extends Error {
	constructor() { super('mssql: @@TRANCOUNT read did not finish in time') }
}

// Server error numbers that unambiguously mean SQL Server refused the COMMIT: it evaluated
// the COMMIT and answered "no", so nothing was applied and a rollback is safe. A positive
// `number` NOT in this set does not prove the COMMIT itself was refused. That includes 266
// (transaction count mismatch) and 3902 (COMMIT has no matching BEGIN TRANSACTION): those
// may mean the transaction already finished inside an earlier batch or procedure, so the
// changes may already be applied — a rollback would not undo them and a retry could apply
// them twice. Their outcome stays unknown and is reported COMMIT_ABORTED with a
// force-release, exactly like a session kill or a shutdown.
const MSSQL_COMMIT_REFUSED_CODES = new Set<number>([
	3930, // the current transaction cannot be committed and cannot write to the log; roll it back — COMMIT refused
])

// Converts :name placeholders to @name for mssql named parameters. A colon inside a
// string literal, a quoted identifier or a comment is left as it is, and a bracket-quoted
// identifier ([a:b]) is one identifier - SQL_ATOM_MSSQL keeps the brackets an atom. A
// placeholder that has no matching param is rejected here - otherwise mssql would send an
// undeclared @name and the error would surface only as a server-side "must declare the
// variable".
function buildMssqlQuery(query: string, params: TDbParam[]): string {
	// SQL Server nests block comments; mask them (nesting included) before the placeholder
	// scan so a :name inside an outer comment is not rewritten, then restore after.
	const { masked, restore, skip } = maskBlockComments(query, { brackets: true })
	const rewritten = mapPlaceholders(masked, (name) => {
		if (!params.some((p) => p.name === name)) throw new Error(`mssql: param not found: ${name}`)
		return `@${name}`
	}, undefined, SQL_ATOM_MSSQL, false, true, skip)
	return restore(rewritten)
}

// Sticky copy of SQL_ATOM_MSSQL so countMssqlStatements can test "does an atom start at
// this exact offset" without a global regex scanning ahead (which would be O(n^2) over a
// long batch). The `y` flag anchors the match at lastIndex.
const SQL_ATOM_MSSQL_STICKY = new RegExp(SQL_ATOM_MSSQL.source, 'y')

// Counts top-level statements in a T-SQL batch, so the query() (sp_executesql) path can
// tell a single statement - where the LAST numeric doneInProc before doneProc is the
// statement's own count (scan-0013 #12) - from a multi-statement batch, where that last
// count is only the final statement's partial total and must NOT be published as the batch
// total (a wrong total is worse than none, see onTopLevelDone). A statement boundary is a
// top-level `;`: one outside a string literal, a quoted identifier, a bracket-quoted
// identifier, a `--` line comment and a (nested) block comment. T-SQL also accepts adjacent
// statements with no `;` at all (the server finds the boundary by grammar); that form is
// not detected here and counts as a single statement - an accepted edge, since only a
// `;`-separated batch is reliably countable without a full SQL parser.
function countMssqlStatements(sql: string): number {
	// maskBlockComments replaces every (nested) block comment with a token (so a `;` inside
	// one cannot split a statement) and copies strings / quoted / bracket identifiers and
	// `--` line comments through verbatim; `skip` recognises only this run's tokens, so a
	// comment-only run between two `;` is empty, not a statement.
	const { masked, skip } = maskBlockComments(sql, { brackets: true })
	let statements = 0
	let hasCode = false
	const closeStatement = (): void => {
		if (hasCode) { statements += 1; hasCode = false }
	}
	let i = 0
	while (i < masked.length) {
		const tokenEnd = skip(masked, i)
		if (tokenEnd !== -1) { i = tokenEnd; continue }
		const c = masked[i]
		if (c === ';') { closeStatement(); i += 1; continue }
		if (c === ' ' || c === '	' || c === '\n' || c === '\r' || c === '\f' || c === '\v') { i += 1; continue }
		SQL_ATOM_MSSQL_STICKY.lastIndex = i
		const atom = SQL_ATOM_MSSQL_STICKY.exec(masked)
		if (atom !== null) {
			// A string / quoted / bracket atom is code; a `--` (or a stray `/*`) is not.
			if (!atom[0].startsWith('--') && !atom[0].startsWith('/*')) hasCode = true
			i += atom[0].length
			continue
		}
		hasCode = true
		i += 1
	}
	closeStatement()
	return statements
}

// The only single-statement form whose doneInProc fallback is trustworthy in the
// sp_executesql (query()) path: a top-level DML command. SQL Server sends a trigger's
// DONEINPROC token BEFORE the triggering statement's own, so for a single DML statement the
// LAST numeric doneInProc before doneProc is that statement's own count. Any other
// single-statement form has no count we can attribute: a SELECT is handled by its recordset,
// and an EXEC of a stored procedure streams the procedure's own statements as doneInProc — the
// last numeric one may belong to a statement INSIDE the procedure, not the EXEC call itself
// (the `more` flag decides only WHEN to flush the saved count, not WHOSE it is). Publishing it
// would report the procedure's internal DML as the outer call's rowsAffected
// (scan-20261206-0006 #7). The leading word is read after skipping whitespace, `;` and
// comments; a string, quoted or bracket identifier in the leading position is not a DML
// keyword, so the statement is left unrecognised and no count is published.
//
// A statement may also start with a WITH clause (`WITH c AS (…) UPDATE c SET …`): there the
// first word is `WITH`, not the DML keyword. The statement's own command is the first keyword
// AFTER the comma-separated CTE list, so isSingleDmlStatement skips the list (balanced
// parentheses keep a `)`/`,` inside a CTE subquery from ending the scan) and reads the main
// keyword. WITH is deliberately NOT a DML keyword: the main statement after a CTE may be a
// SELECT, which has no DML change count to publish (scan-20261206-0007 #7).
const MSSQL_DML_KEYWORDS = new Set(['INSERT', 'UPDATE', 'DELETE', 'MERGE'])

// Reads the plain-code word starting at `i` (the caller has already ruled out a string/quoted/
// bracket atom and skipped separators). The word is returned uppercased; a non-identifier first
// character yields a single-character "word" (e.g. `(`), which matches no keyword.
function readWordAt(masked: string, i: number): string {
	let end = i + 1
	while (end < masked.length) {
		const cc = masked.charCodeAt(end)
		const ident = (cc >= 0x41 && cc <= 0x5a) || (cc >= 0x61 && cc <= 0x7a) || (cc >= 0x30 && cc <= 0x39) || cc === 0x5f
		if (!ident) break
		end += 1
	}
	return masked.slice(i, end).toUpperCase()
}

// Advances `i` past whitespace, masked block comments and `--` line comments (but not `;`,
// which is a statement boundary and never appears inside a CTE list).
function skipNoise(masked: string, skip: (s: string, i: number) => number, i: number): number {
	while (i < masked.length) {
		const tokenEnd = skip(masked, i)
		if (tokenEnd !== -1) { i = tokenEnd; continue }
		const c = masked[i]
		if (c === ' ' || c === '	' || c === '\n' || c === '\r' || c === '\f' || c === '\v') { i += 1; continue }
		// maskBlockComments leaves a `--` line comment verbatim (only block comments are
		// masked), so it must be skipped here, or a `WITH c AS -- note` CTE would read the
		// comment as the next token and fail single-DML detection (scan-20261206-0019 #1).
		if (c === '-' && masked[i + 1] === '-') { i = lineCommentEnd(masked, i); continue }
		break
	}
	return i
}

// Skips one balanced parenthesised region starting at the `(` under `i`, honouring nested
// parentheses and treating strings, quoted/bracket identifiers and comments as opaque. Returns
// the index just past the matching `)`, or -1 when unbalanced.
function skipBalancedParens(masked: string, skip: (s: string, i: number) => number, i: number): number {
	let depth = 0
	while (i < masked.length) {
		const tokenEnd = skip(masked, i)
		if (tokenEnd !== -1) { i = tokenEnd; continue }
		const c = masked[i]
		if (c === '(') { depth += 1; i += 1; continue }
		if (c === ')') { depth -= 1; i += 1; if (depth === 0) return i; continue }
		SQL_ATOM_MSSQL_STICKY.lastIndex = i
		const atom = SQL_ATOM_MSSQL_STICKY.exec(masked)
		if (atom !== null) { i += atom[0].length; continue }
		i += 1
	}
	return -1
}

// Reads a CTE name at `i` — a plain, [bracket]- or "double"-quoted identifier — and returns
// the index just past it, or -1 when `i` does not start a name. A string literal is not a
// valid name but is consumed whole so the scan stays aligned; a `--`/stray `/*` is not a name.
function readCteName(masked: string, i: number): number {
	SQL_ATOM_MSSQL_STICKY.lastIndex = i
	const atom = SQL_ATOM_MSSQL_STICKY.exec(masked)
	if (atom !== null) {
		if (atom[0].startsWith('--') || atom[0].startsWith('/*')) return -1
		return i + atom[0].length
	}
	let end = i
	while (end < masked.length) {
		const cc = masked.charCodeAt(end)
		const ident = (cc >= 0x41 && cc <= 0x5a) || (cc >= 0x61 && cc <= 0x7a) || (cc >= 0x30 && cc <= 0x39) || cc === 0x5f
		if (!ident) break
		end += 1
	}
	return end === i ? -1 : end
}

// Skips the comma-separated CTE list of a WITH clause (`WITH <name> [(cols)] AS (<subquery>)
// [, …]`) starting at `i` (just past the `WITH` keyword) and returns the index of the first
// character of the main statement that follows it, or -1 when the list is malformed. The
// subquery is matched with balanced parentheses so a `)` or `,` inside it cannot end the scan
// early, and a column list — another parenthesised region right after the name — is told apart
// from the subquery by the required `AS` between them.
function skipCteList(masked: string, skip: (s: string, i: number) => number, i: number): number {
	for (;;) {
		i = skipNoise(masked, skip, i)
		if (i >= masked.length) return -1
		i = readCteName(masked, i)
		if (i < 0) return -1
		i = skipNoise(masked, skip, i)
		// Optional parenthesised column list.
		if (i < masked.length && masked[i] === '(') {
			i = skipBalancedParens(masked, skip, i)
			if (i < 0) return -1
			i = skipNoise(masked, skip, i)
		}
		// `AS` is required before the subquery.
		if (i >= masked.length) return -1
		const keyword = readWordAt(masked, i)
		if (keyword !== 'AS') return -1
		i = skipNoise(masked, skip, i + keyword.length)
		// The subquery body.
		if (i >= masked.length || masked[i] !== '(') return -1
		i = skipBalancedParens(masked, skip, i)
		if (i < 0) return -1
		i = skipNoise(masked, skip, i)
		// A comma introduces another CTE; otherwise the main statement starts here.
		if (i < masked.length && masked[i] === ',') { i += 1; continue }
		return i
	}
}

function isSingleDmlStatement(sql: string): boolean {
	if (countMssqlStatements(sql) !== 1) return false
	const { masked, skip } = maskBlockComments(sql, { brackets: true })
	let i = 0
	for (;;) {
		// Skip whitespace, `;` and comments before the keyword (a leading `;` is the
		// conventional `;WITH` separator and must not count as a keyword).
		while (i < masked.length) {
			const tokenEnd = skip(masked, i)
			if (tokenEnd !== -1) { i = tokenEnd; continue }
			const c = masked[i]
			if (c === ';' || c === ' ' || c === '	' || c === '\n' || c === '\r' || c === '\f' || c === '\v') { i += 1; continue }
			break
		}
		if (i >= masked.length) return false
		SQL_ATOM_MSSQL_STICKY.lastIndex = i
		const atom = SQL_ATOM_MSSQL_STICKY.exec(masked)
		if (atom !== null) {
			// A `--` (or a stray `/*`) is not code; a string / quoted / bracket identifier in
			// the leading position cannot be the statement's keyword.
			if (atom[0].startsWith('--') || atom[0].startsWith('/*')) { i += atom[0].length; continue }
			return false
		}
		const word = readWordAt(masked, i)
		if (MSSQL_DML_KEYWORDS.has(word)) return true
		if (word === 'WITH') {
			// The statement's own command follows the CTE list; skip it and read the main
			// keyword on the next iteration (WITH itself is not a DML keyword — the main
			// statement may be a SELECT).
			i = skipCteList(masked, skip, i + word.length)
			if (i < 0) return false
			continue
		}
		return false
	}
}

// A forced parameter type (TDbParam.type) maps a driver-native type name ('DateTime2',
// 'NVarChar', ...) to the mssql type factory. Without it the driver infers the type from
// the JS value - a Date becomes DateTime (losing sub-second precision) and a long string
// becomes NVarChar - so a caller can pin the exact type here. Unknown names throw before
// the query is sent rather than failing server-side.
export function mssqlType(name: string): () => ISqlType {
	// sql.TYPES[name] also resolves inherited properties (e.g. 'toString' from
	// Object.prototype), so require an OWN property whose value is a function - a real
	// driver-declared type factory - rather than just `t !== undefined`.
	const types = sql.TYPES as unknown as Record<string, unknown>
	const t = types[name]
	if (typeof t !== 'function' || !Object.prototype.hasOwnProperty.call(sql.TYPES, name)) throw new Error(`mssql: unknown param type: ${name}`)
	return t as () => ISqlType
}

// Validates a param without needing a request, so execStream can reject bad params
// (out/inout bind, unknown type) before connecting - otherwise the throw inside the
// request executor would leave the abort listener dangling on a request that was never
// sent.
function assertMssqlParam(p: TDbParam): void {
	// Only Oracle supports out/inout binds; reject them here rather than silently
	// binding an undefined value and inserting NULL.
	if (p.direction !== undefined && p.direction !== 'in') throw new Error(`mssql: ${p.direction} parameters are not supported`)
	if (p.type !== undefined) mssqlType(p.type)
}

// Rejects a duplicate parameter name before any param is registered on the request.
// The check is exact: SQL Server's default collation is case-insensitive, but a
// case-sensitive collation may distinguish @Id from @id, so rejecting on case alone
// would refuse a valid query. Only exact duplicates are rejected here; case
// equivalence is left to the server's own collation. The driver's input() would
// throw mid-registration; rejecting up front keeps a bad batch from holding a pool
// slot (streaming) or from being sent mid-stream (transaction), and both paths
// share the one validator.
function assertNoDuplicateParams(params: TDbParam[]): void {
	const seen = new Set<string>()
	for (const p of params) {
		if (seen.has(p.name)) throw new Error(`mssql: duplicate param name: ${p.name}`)
		seen.add(p.name)
	}
}

export function mssqlInput(request: sql.Request, p: TDbParam): void {
	assertMssqlParam(p)
	if (p.type === undefined) request.input(p.name, p.value)
	else request.input(p.name, mssqlType(p.type), p.value)
}

export function toSchema(columns: Record<string, unknown> | unknown[]): TDbCol[] {
	const list: unknown[] = Array.isArray(columns) ? columns : Object.values(columns)
	return list.map((raw) => {
		const c = raw as {
			name?: string
			type?: { name?: string } | (() => { name?: string })
			length?: number
			scale?: number
			precision?: number
		}
		return {
			name:      c.name ?? '',
			// c.type is the type constructor (sql.Int, sql.VarChar, ...): its .name is the
			// type name. Calling it, c.type(), builds a declaration object ({ type, length })
			// that has no .name - the old code did that and reported 'unknown' for every column.
			kind:      (typeof c.type === 'function' ? c.type.name : c.type?.name) ?? 'unknown',
			len:       c.length,
			scale:     c.scale,
			precision: c.precision,
		}
	})
}

// With arrayRowMode the driver hands column metadata positionally (an array), which
// keeps two result columns that share an alias as separate entries; the object form
// (default mode) collapses them, silently hiding the collision. The row contract
// (Record<string, unknown>) cannot represent duplicate names, so the first repeated
// name is returned here and the caller must reject the statement. Object-mode metadata
// has already lost the duplicate, so it cannot reveal one and returns undefined.
export function duplicateColumnName(columns: Record<string, unknown> | unknown[]): string | undefined {
	if (!Array.isArray(columns)) return undefined
	const seen = new Set<string>()
	for (const raw of columns) {
		const name = (raw as { name?: string }).name ?? ''
		if (seen.has(name)) return name
		seen.add(name)
	}
	return undefined
}

// A named instance in `server` (host\instance) resolves its port through SQL Browser, while
// an explicit `port` pins a direct TCP endpoint. tedious rejects the pair together ('Port
// and instanceName are mutually exclusive'), and silently dropping the port would connect
// somewhere the caller did not ask for. Reject the combination up front with a clear error
// instead of letting either happen. The regex mirrors the driver's own named-server split
// (mssql/lib/base/connection-pool.js), so validation matches the driver's interpretation.
function assertServerPortCombo(p: TConnMssql): void {
	if (p.port !== undefined && /^(.*)\\(.*)$/.test(p.server)) {
		throw new TypeError(`mssql: server "${p.server}" names an instance (host\\instance) and cannot be combined with an explicit port; drop the port (the instance's port is resolved via SQL Browser) or drop the instance name and connect to the host with the port`)
	}
}

export function buildPoolConfig(p: TConnMssql): sql.config {
	assertServerPortCombo(p)
	const base: sql.config = {
		server:   p.server,
		// Set the port only when it is given explicitly. A named instance combined with an
		// explicit port is rejected up front (assertServerPortCombo) instead of reaching
		// tedious's 'Port and instanceName are mutually exclusive'. Leaving the key off lets
		// the driver apply its own 1433 default.
		...(p.port !== undefined ? { port: p.port } : {}),
		...(p.database ? { database: p.database } : {}),
		...(p.connectTimeout !== undefined ? { connectionTimeout: p.connectTimeout } : {}),
		...(p.connectTimeout !== undefined ? { pool: { acquireTimeoutMillis: p.connectTimeout, createTimeoutMillis: p.connectTimeout } } : {}),
		// The driver's own requestTimeout (tedious default 15s) cuts a long-running
		// statement off long before this package's silence deadline does. Deadlines here
		// are owned by execStream/execTxDynamic (firstDataTimeoutMs / idleTimeoutMs), so
		// the driver-level timer is disabled (0 = no timeout) and the watchdog above is
		// the only cutoff.
		requestTimeout: 0,
		options: {
			trustServerCertificate: p.trustServerCertificate ?? false,
			encrypt:                p.encrypt ?? false,
			...(p.ca ? { cryptoCredentialsDetails: { ca: p.ca } } : {}),
		},
	}
	if (p.auth.kind === 'ntlm') {
		return { ...base, authentication: { type: 'ntlm', options: { domain: p.auth.domain, userName: p.auth.user, password: p.auth.password } } }
	}
	return { ...base, user: p.auth.user, password: p.auth.password }
}

// Distinguishes a SELECT from a DML across a request's `recordset`/`row`/`rowsaffected`
// events, shared by execStream and the transaction path. mssql streams one `rowsaffected`
// per statement, in execution order: a SELECT reports the rows it returned, a DML the rows
// it changed - numerically indistinguishable. The reliable marker is the `recordset` event,
// which only a SELECT emits before its rows. The `rowsaffected` that follows a SELECT
// equals the rows it emitted (under default NOCOUNT OFF) and is dropped; one without a
// pending `recordset` is a DML. Under SET NOCOUNT ON a SELECT emits no `rowsaffected`, so
// the next DML's count arrives while the recordset is still open - comparing it against
// the emitted row count recovers the DML. A SELECT's count always equals its row count,
// so the only ambiguous case is a NOCOUNT-suppressed SELECT followed by a DML affecting
// exactly as many rows: that resolves to the SELECT (accepted edge). Under SET NOCOUNT ON
// tedious still emits a top-level `done` for the SELECT, just with `count === undefined`, so
// the tracker must close the recordset on that too - otherwise the next DML's count arrives
// while the recordset is still open and, if it numerically equals the SELECT's row count,
// is swallowed as the SELECT's own.
class MssqlStatementTracker {
	private inSelect = false
	private selectRows = 0

	// When true, the query is a recognised single top-level DML statement
	// (INSERT/UPDATE/DELETE/MERGE, see isSingleDmlStatement): any recordset it emits is either
	// an OUTPUT clause or a nested statement's result set (a trigger's SELECT) — never the
	// statement's own SELECT. The DML count must then be published even when it numerically
	// matches the recordset's row count: comparing numbers alone would swallow an
	// UPDATE/DELETE/INSERT…OUTPUT count, or the count of a single-row DML whose trigger
	// returned one row (scan-20261206-0019 #2).
	constructor(private readonly singleDml: boolean) {}

	recordset(): void {
		this.inSelect = true
		this.selectRows = 0
	}

	row(): void {
		if (this.inSelect) this.selectRows += 1
	}

	// Returns the DML count, or null when the event is the just-emitted SELECT's own row
	// count (dropped), or when there is no count at all (a NOCOUNT statement). Closing the
	// pending recordset is the tracker's job either way, with or without a count. For a known
	// single DML the recordset cannot be the statement's own SELECT, so the count is returned
	// as-is.
	rowsAffected(count: number | undefined): number | null {
		if (this.singleDml) return count ?? null
		if (this.inSelect) {
			this.inSelect = false
			if (count === undefined || count === this.selectRows) return null
			return count
		}
		return count ?? null
	}
}

// Reads TOP-LEVEL statement completion from the tedious request underneath a mssql
// Request. mssql re-emits BOTH tedious `done` (a top-level statement) and `doneInProc`
// (a statement inside a trigger or stored procedure) as one conflated `rowsaffected`
// event, so a trigger's internal DML count is indistinguishable from the statement's own
// and would be summed into rowsAffected — an UPDATE of one row on a table whose trigger
// logs one row then reports 2 instead of 1. tedious keeps the levels apart (`done` vs
// `doneInProc`), so where the driver emits a top-level `done` the adapter reads it
// directly and drops `doneInProc` entirely.
//
// The adapter submits parameterless statements via `batch()` (execSqlBatch), where
// tedious emits one top-level `done` per statement — a multi-statement batch therefore
// reports EACH statement's own count, in order, and a trigger's nested DML still arrives
// as `doneInProc` (dropped below). Parameterised statements go through `query()`
// (sp_executesql): batch() would inline each parameter as a `declare ...; select @p =`
// statement and inject a spurious recordset, so the driver keeps `:name` bindings through
// `input()` instead. Under sp_executesql tedious emits NO top-level `done` — every
// statement, and every DML inside a trigger, arrives as `doneInProc`, with the `more`
// flag always true (only the trailing `doneProc` clears it), so the levels cannot be told
// apart. SQL Server sends a trigger's DONEINPROC token *before* the triggering statement's
// own, so for a single DML statement the LAST numeric `doneInProc` count before `doneProc` is
// the statement's own count. The adapter therefore remembers the last `doneInProc` and
// flushes it exactly ONCE, on the `doneProc` that closes the OUTER call (`more === false`),
// and only when no top-level `done` was seen AND the query is a recognised single DML
// statement (`singleDml`): the trigger's counts are dropped (not summed), a nested
// procedure's `doneProc` (`more === true`) never flushes the saved count, and a `doneInProc`
// with no count (NOCOUNT) clears the saved number so a suppressed finishing statement cannot
// leak a nested statement's count out as its own. The single DML statement's own count
// survives. A multi-statement sp_executesql batch cannot be
// decomposed reliably (its `doneInProc` stream is indistinguishable from
// trigger+statement), so it is deliberately NOT reported as a batch total — an undercounted
// or wrong total is worse than reporting nothing; the last doneInProc would be only the
// final statement's partial count. Nor is every single-statement form eligible: an EXEC of a
// stored procedure streams the procedure's own statements as doneInProc, and its last numeric
// count may belong to a statement INSIDE the procedure, not the EXEC call itself — publishing
// it would report the procedure's internal DML as the outer call's rowsAffected
// (scan-20261206-0006 #7). `singleDml` is decided by isSingleDmlStatement — a single
// top-level statement whose first word is a DML keyword (INSERT/UPDATE/DELETE/MERGE), the one
// reliable-enough marker short of a full SQL parser. A `done` with `count === undefined` (a
// NOCOUNT statement) is forwarded to the tracker exactly like a numbered one: tedious still
// emits the completion, and the tracker must close the current recordset on it, or a
// NOCOUNT-suppressed SELECT leaves its recordset open and the following DML's count is
// swallowed as the SELECT's own when the counts collide.
//
// The tedious request is stored on the mssql Request under `_currentRequest` only once
// it is assigned after acquire — i.e. after the adapter has already handed query()/batch()
// to the driver — so the adapter hooks `_setCurrentRequest` and attaches the listeners at
// the exact moment the request appears, before any token streams. If `_setCurrentRequest`
// is missing (a test double, or a driver that changed shape) no count can be produced and
// `cb` is never called: the caller then reports no rowsAffected rather than a sum that
// may include nested statements.
function onTopLevelDone(request: sql.Request, cb: (count: number | undefined) => void, singleDml: boolean): void {
	const r = request as unknown as { _setCurrentRequest?: (req: unknown) => void }
	const orig = r._setCurrentRequest
	if (typeof orig !== 'function') return
	r._setCurrentRequest = (tediousReq: unknown): void => {
		// One-shot: restore the original method before the first capture runs, so a reused
		// Request goes through the driver's own method on the next query instead of stacking
		// a second wrapper (a stacked wrapper would attach a second set of listeners and
		// double the rowsAffected count).
		r._setCurrentRequest = orig
		orig.call(request, tediousReq)
		const tr = tediousReq as {
			on?: (event: string, fn: (count: number | undefined) => void) => unknown
			removeListener?: (event: string, fn: (count: number | undefined) => void) => unknown
		}
		if (typeof tr?.on !== 'function') return
		let topLevelDone = false
		let lastInProc: number | undefined
		let flushed = false
		const onDone = (count: number | undefined): void => {
			// A tedious `done` is the authoritative top-level count (batch mode): forward
			// it — even when `count` is undefined, the NOCOUNT case — and keep the
			// `doneInProc` fallback silent. Forwarding the undefined completion lets the
			// tracker close the current recordset, so a NOCOUNT-suppressed SELECT does not
			// swallow the following DML's count.
			topLevelDone = true
			cb(count)
		}
		const onDoneInProc = (count: number | undefined): void => {
			// query() path: only the last DONEINPROC is the top-level statement's own
			// count (trigger DML precedes it); remember it for the `doneProc` flush. A
			// doneInProc with NO count (a NOCOUNT-suppressed statement) must CLEAR the
			// remembered number: keeping it would let the outer `doneProc` flush a nested
			// statement's count as the suppressed one's own (scan-20261206-0004 #8).
			lastInProc = typeof count === 'number' ? count : undefined
		}
		const onDoneProc = (_count: number | undefined, more?: boolean): void => {
			// Only the OUTER completion (more === false) confirms the whole sp_executesql
			// call ended. A nested procedure's own `doneProc` (more === true) must not
			// flush the saved counter — it may still be a nested statement's count, and
			// flushing on every `doneProc` would publish it more than once (and, in a
			// transaction, add it to rowsAffected more than once). `flushed` guarantees
			// the counter goes out at most once per request (scan-20261206-0004 #8).
			if (!flushed && !topLevelDone && singleDml && !more && typeof lastInProc === 'number') {
				flushed = true
				cb(lastInProc)
			}
		}
		const removeListeners = (): void => {
			const rem = tr as { removeListener?: (event: string, fn: (count: number | undefined) => void) => unknown }
			rem.removeListener?.('done', onDone)
			rem.removeListener?.('doneInProc', onDoneInProc)
			rem.removeListener?.('doneProc', onDoneProc)
			rem.removeListener?.('requestCompleted', onRequestCompleted)
		}
		const onRequestCompleted = (): void => removeListeners()
		tr.on('done', onDone)
		tr.on('doneInProc', onDoneInProc)
		tr.on('doneProc', onDoneProc)
		// The driver always fires `requestCompleted` exactly once per execution, after the
		// token events: removing the handlers there means a reused Request does not
		// accumulate listeners, and a late event from an old tedious request cannot re-fire
		// the callback for a subsequent query.
		tr.on('requestCompleted', onRequestCompleted)
	}
}

export class MssqlAdapter implements IDbAdapterInternal {
	constructor(private readonly p: TConnMssql) {
		assertTimeoutMs('mssql: connectTimeout', p.connectTimeout)
		assertServerPortCombo(p)
	}

	// One pool per adapter, created lazily and reused across execStream calls. Building
	// a fresh ConnectionPool per query renegotiated TCP/TLS + login every time; connect()
	// is idempotent on an already-connected pool. The 'error' listener swallows the
	// pool-level re-emit of a lost connection (the request ends on its own).
	private _pool?: sql.ConnectionPool
	private _poolPromise?: Promise<sql.ConnectionPool>
	// Tracks the connection the shared pool issues to each in-flight request. The driver
	// keeps the borrowed connection in the acquire callback's closure (mssql base/request),
	// and the tedious Request's own `.connection` is only assigned once makeRequest() runs —
	// after the acquire. hardStop() therefore needs this map to tear the connection down
	// even when a request is aborted while still waiting to borrow one (see #9).
	private readonly issuedConns = new WeakMap<object, { close(): void }>()
	private pool(): Promise<sql.ConnectionPool> {
		if (!this._pool) {
			this._pool = new sql.ConnectionPool(buildPoolConfig(this.p))
			this._pool.on('error', () => {})
			// Wrap the shared pool's acquire so every connection it hands a request is
			// recorded the moment it is issued: an abort can land while the request is still
			// queued for a connection (before the driver assigns _currentRequest and its
			// .connection), and a cancel() in that window strands the slot instead of freeing
			// it. Tracking here gives hardStop() the real connection in every phase.
			// Guarded: a minimal test double for connect()/reconnect does not implement
			// acquire, and the real driver always does. Without the guard, binding a missing
			// acquire would throw before connect() even ran.
			const poolAcquire = (this._pool as unknown as { acquire?: (req: unknown, cb: (err: unknown, connection?: unknown, config?: unknown) => void) => unknown }).acquire
			if (typeof poolAcquire === 'function') {
				const rawAcquire = poolAcquire.bind(this._pool)
				;(this._pool as unknown as { acquire: unknown }).acquire = (requester: unknown, callback: (err: unknown, connection?: unknown, config?: unknown) => void): unknown => {
					return rawAcquire(requester, (err, connection, config) => {
						if (!err && connection !== undefined && (typeof requester === 'object' || typeof requester === 'function')) {
							this.issuedConns.set(requester as object, connection as { close(): void })
						}
						callback(err, connection, config)
					})
				}
			}
		}
		// Cache the connect promise so close() can observe an in-flight connect, and a
		// failed connect is retried on the next call instead of replayed forever.
		if (!this._poolPromise) {
			const p = this._pool.connect()
			this._poolPromise = p
			p.catch(() => { if (this._poolPromise === p) this._poolPromise = undefined })
		}
		return this._poolPromise
	}

	async close(): Promise<void> {
		const pool = this._pool
		if (!pool) return
		// Detach the closing pair synchronously, BEFORE the first await: a concurrent
		// query must not reconnect on this pool (whose close() would then cut a connect
		// still in flight, swallow the rejection and orphan the finishing pool) nor see
		// a half-closed pool through _pool. New queries build a fresh pool instead, and
		// close() below waits on exactly the connect attempt it captured.
		const connecting = this._poolPromise
		if (this._pool === pool) { this._pool = undefined; this._poolPromise = undefined }
		// mssql rejects pool.close() while connect() is still in flight; wait for the
		// captured attempt to settle first, so a still-connecting pool is closed only
		// once its connect has resolved.
		await connecting?.catch(() => {})
		try { await pool.close() } catch {}
	}

	versionQuery(): string { return 'SELECT @@VERSION AS ver' }
	pingQuery(): string { return 'SELECT 1 AS p' }

	async execStream(query: string, params: TDbParam[], callback: (event: TDbStreamEvent) => void, signal?: AbortSignal): Promise<void> {
		// Validate params and rewrite the query before connecting: buildMssqlQuery and
		// mssqlInput throw on a missing/out/inout/unknown-type param. Doing it here means
		// the failure never holds a pool slot, and no abort listener is left dangling on a
		// request that was never sent. Like pg and fb, a build failure ends the call with a
		// finish event rather than a rejection.
		let q: string
		try {
			q = buildMssqlQuery(query, params)
			// Validate everything that can throw BEFORE the pool is held, so a bad param
			// never strands a borrowed slot. assertMssqlParam checks direction/type;
			// request.input() additionally throws on a duplicate name, so reject those here
			// too. Only exact duplicates are rejected; whether @Id and @id collide is
			// decided by the server's own collation (see assertNoDuplicateParams).
			for (const p of params) assertMssqlParam(p)
			assertNoDuplicateParams(params)
		} catch (err) {
			try { callback({ kind: 'finish', error: toDbError(err, 'query') }) } catch { /* the consumer's finish handler threw */ }
			return
		}

		// An already-aborted caller must not even start connecting: report 'aborted' at
		// once instead of holding (and possibly failing) a connect that nobody wants.
		if (signal?.aborted) {
			try { callback({ kind: 'finish', error: abortError(signal.reason) }) } catch { /* the consumer's finish handler threw */ }
			return
		}
		let pool: sql.ConnectionPool
		try {
			// awaitWithSignal lets a caller aborting mid-connect return at once without
			// closing the shared pool (other execStream calls keep using it).
			pool = await awaitWithSignal(this.pool(), signal)
		} catch (err) {
			// The abort wins over a connect failure: if the caller cancelled while
			// connect() was still in flight, report 'aborted', not 'connect'.
			if (signal?.aborted) {
				try { callback({ kind: 'finish', error: abortError(signal.reason) }) } catch { /* the consumer's finish handler threw */ }
				return
			}
			try { callback({ kind: 'finish', error: toDbError(err, 'connect') }) } catch { /* the consumer's finish handler threw */ }
			return
		}
		if (signal?.aborted) {
			try { callback({ kind: 'finish', error: abortError(signal.reason) }) } catch { /* the consumer's finish handler threw */ }
			return
		}

		return new Promise<void>((resolve) => {
			const request = pool.request()
			request.stream = true
			// Positional rows and metadata (arrayRowMode) so two result columns sharing an
			// alias are not silently collapsed into one: object mode drops the extra column
			// from the metadata and merges its values into an array on the row. Duplicate
			// names are rejected at the recordset boundary instead of corrupting the result.
			request.arrayRowMode = true
			// mssqlInput calls request.input(), which still has its own name checks (a name
			// with `--`/quote trips the driver's injection guard). A throw here must end the
			// stream with a finish and settle the promise - not reject - so the caller's
			// execStream await resolves. Nothing was sent, so no pool slot is held.
			try {
				for (const p of params) {
					mssqlInput(request, p)
				}
			} catch (err) {
				try { callback({ kind: 'finish', error: toDbError(err, 'query') }) } catch { /* the consumer's finish handler threw */ }
				resolve()
				return
			}

			let done = false
			let disposeAbort: (() => void) | undefined

			// Hands the terminal event to the consumer and resolves the stream: the shared
			// tail of settle() and onAbort(). A throw from the consumer's finish handler must
			// not skip resolve() (the stream contract is one finish + one resolve) nor reach
			// the driver.
			const publish = (err?: TDbError): void => {
				try { callback({ kind: 'finish', error: err }) } catch { /* the consumer's finish handler threw */ }
				resolve()
			}
			// Tear the borrowed connection down hard. cancel() only sends an ATTN and
			// waits for a server response that may never come, which strands the tarn
			// slot forever (contract: "tear down without waiting"). Destroying the socket
			// completes the request locally and releases the connection at once. The
			// connection is tracked from the moment the pool issues it (see the acquire
			// wrap in pool()), because an abort can land while the request is still queued —
			// before _currentRequest (and its .connection) exist. The tedious Request's
			// .connection is only a fallback for a request already sent; cancel() is the
			// last resort.
			const hardStop = (): void => {
				try {
					const conn = this.issuedConns.get(request as object)
						?? (request as unknown as { _currentRequest?: { connection?: { close(): void } } })._currentRequest?.connection
					if (conn) conn.close()
					else request.cancel()
				} catch {}
			}
			const onAbort = (): void => {
				// Fix the abort as the single terminal outcome BEFORE tearing the connection
				// down: conn.close() can synchronously emit 'error'/'done', whose handlers
				// funnel through settle() and would otherwise report this aborted call as a
				// query error (or even success) instead of 'aborted'. settle(stop=true) tears
				// the connection down first and publishes finish only afterwards.
				settle(abortError(signal?.reason), true)
			}
			// Ends the request: the abort handler and the done/error events all funnel
			// through here. `stop` tears the borrowed connection down BEFORE publishing
			// finish: the finish handler runs consumer code that may start the next query or
			// clean up, so the old request must already be stopped, exactly like the abort
			// path.
			const settle = (err?: TDbError, stop = false): void => {
				if (done) return
				done = true
				disposeAbort?.()
				if (stop) hardStop()
				publish(err)
			}
			disposeAbort = signal ? addAbortListener(signal, onAbort) : undefined

			// The SELECT/DML boundary is tracked by MssqlStatementTracker (shared with the
			// transaction path): see the class comment for why the
			// recordset/row/rowsaffected triple is the reliable discriminator and what the
			// NOCOUNT edge case is.
			const singleDml = isSingleDmlStatement(q)
			const tracker = new MssqlStatementTracker(singleDml)

			let colNames: string[] = []
			request.on('recordset', (columns: Record<string, unknown> | unknown[]) => {
				// The done check must come BEFORE the tracker update: after the request has
				// settled, a late recordset event (a reused request, or a stream that keeps
				// emitting past 'done') must not flip the SELECT/DML boundary for the next
				// reuse and misclassify rowsAffected.
				if (done) return
				tracker.recordset()
				const dup = duplicateColumnName(columns)
				if (dup !== undefined) {
					// stop=true hard-stops through the same path as abort, so the duplicate
					// error is the single terminal outcome AND the request is stopped BEFORE
					// the finish reaches the consumer (settle() alone would publish finish
					// while the request keeps streaming and holding the pool slot).
					settle(toDbError(new Error(`mssql: duplicate column name "${dup}" in the result set`), 'query'), true)
					return
				}
				colNames = Array.isArray(columns) ? (columns as Array<{ name?: string }>).map((c) => c.name ?? '') : []
				callback({ kind: 'schema', schema: toSchema(columns) })
			})
			request.on('row', (row: object | unknown[]) => {
				// Same ordering as the recordset handler: a late row after settle must not
				// advance the tracker and corrupt the next reuse's rowsAffected reading.
				if (done) return
				tracker.row()
				const value = Array.isArray(row) && colNames.length > 0
					? Object.fromEntries(colNames.map((name, i) => [name, (row as unknown[])[i]]))
					: row as Record<string, unknown>
				callback({ kind: 'row', row: value })
			})
			onTopLevelDone(request, (count) => {
				if (done) return
				const dml = tracker.rowsAffected(count)
				if (dml !== null) {
					callback({ kind: 'schema', schema: [] })
					// The consumer may abort from the empty-schema handler; the count must
					// not follow a finish that was already published synchronously.
					if (done) return
					callback({ kind: 'rowsAffected', count: dml })
				}
			}, singleDml)
			request.on('error', (err: Error) => {
				// conn.close() inside hardStop() synchronously re-emits 'error'; the guard
				// must sit above settle() (which now also stops the request) so the
				// re-entrant emit cannot loop through close() again.
				if (done) return
				// A statement-level error (a SQL Server error token) carries a numeric
				// `number` (102, 2627, ...) and is ALWAYS followed by 'done': the request
				// completes and the driver releases the borrowed connection normally.
				// Hard-stopping it (conn.close()) would destroy a healthy socket
				// mid-response and crash tedious — its token-stream parser emits 'end'
				// after the socket error already cleared `this.request`, so
				// Parser.onEndOfMessage dereferences undefined. Only a driver/transport
				// error (socket, timeout — no numeric `number`) leaves the connection
				// unrecoverable, so only those are hard-stopped through the abort path.
				const serverErrorNumber = (err as { number?: unknown }).number
				settle(toDbError(err, 'query'), typeof serverErrorNumber !== 'number')
			})
			request.on('done', () => {
				if (done) return
				settle()
			})

			// The request is an EventEmitter, but query()/batch() also return a promise: in
			// streaming mode the driver can reject that promise without ever emitting
			// 'error', and an ignored rejection would strand the call (no finish). The
			// settle is guarded by `done`, so a later 'error'/'done' cannot double-fire.
			// Mocks using the callback-only shape return undefined - guard the chain.
			try {
				// Parameterless SQL runs as a plain batch so the driver emits one top-level
				// `done` per statement (see onTopLevelDone): a multi-statement batch reports
				// each statement's count in order, where sp_executesql (query()) would only
				// ever deliver the last doneInProc. Parameters still require query(): batch()
				// would inline them as declare/select statements that inject spurious
				// recordsets, breaking the recordset/row/rowsaffected discriminator.
				const submit = params.length === 0 ? request.batch(q) : request.query(q)
				submit?.catch((err: unknown) => {
					// The request may already have finished via 'error'/'done'/abort before this
					// rejection landed: settle() guards the finish publication (and, with
					// stop=true, the hard-stop), so skip the whole tail once settled rather than
					// re-touching a connection that is already torn down or released.
					if (done) return
					// A rejection with no 'error'/'done' event leaves the borrowed connection
					// held (the driver never releases it), stranding the pool slot; stop=true
					// hard-stops it through the same path as the 'error' handler, BEFORE the
					// finish reaches the consumer. `done` is already set by settle(), so a
					// re-emitted 'error' from conn.close() cannot loop back here.
					settle(toDbError(err, 'query'), true)
				})
			} catch (err) {
				// query() can throw synchronously (not just return a rejecting promise); the
				// catch chain above would miss that. Route it through settle() so the abort
				// listener is removed and a later abort cannot double-finish the stream. The
				// request may already have borrowed a connection before throwing - stop=true
				// hard-stops it so the slot is released, same as the rejecting-promise path.
				// query() can also finish the stream synchronously (emit 'error'/'done') and
				// only then throw: settle() guards against a double finish, but a hard-stop
				// would re-touch a connection that is already released, so skip the whole tail
				// once done.
				if (done) return
				settle(toDbError(err, 'query'), true)
			}
		})
	}

	async execTxDynamic<T = void>(cb: TDbTxCb<T>, timeoutMs?: number, external?: AbortSignal): Promise<TResult<T, TDbError>> {
		return withTxTimeout(timeoutMs, async (signal, armCommitDeadline, commitConfirmed) => {
			// A transaction owns its connection for its whole lifetime and must be torn
			// down hard on timeout (a stuck statement never answers rollback), so it gets
			// its own pool here rather than the shared one used by execStream.
			let pool: sql.ConnectionPool
			let tx: sql.Transaction | undefined
			// The exec watchdog error, set when it tears the socket down ('done' never
			// arrived). It carries the watchdog error so a later exec() and the COMMIT below
			// can surface it instead of running on a dead connection; the rollbacks in the
			// catches below must also be skipped (they would run on a dead socket and — with no
			// deadline to bound them — hang).
			let tornDown: TDbError | undefined
			// Resolved the moment the watchdog forces the teardown, so the callback can be raced
			// against it: a callback that swallows an exec() rejection and then waits on its own
			// signal (or any other never-settling promise) must not hang the transaction forever
			// after the socket is already gone.
			let onTornDown!: (error: TDbError) => void
			const tornDownPromise = new Promise<TDbError>((resolve) => { onTornDown = resolve })
			// True once the commit is acknowledged and the pool's release has been handed to
			// the background (see the success path below); the finally must not close() it a
			// second time. Declared OUTSIDE the try so it is in scope in the finally.
			let released = false
			// A deadline (timeoutMs) bounds BEGIN and COMMIT through the signal; without one the
			// signal never fires, so a hung BEGIN/COMMIT needs its own fallback watchdog (armed in
			// the begin/commit phases below).
			const hasDeadline = timeoutMs !== undefined && timeoutMs !== 0
			// A dedicated pool is created for this transaction. An already-aborted signal
			// must not even start it, and an abort mid-connect must stop the wait at once
			// and hand the still-connecting pool to a background close once the driver
			// finishes (otherwise the pool leaks until connect() resolves).
			if (signal.aborted) return { ok: false, error: abortError(signal.reason) }
			// The pool needs its 'error' handler before connect() is called: an 'error'
			// emitted while connecting would otherwise be thrown by the EventEmitter and
			// crash the process. Create the pool first, attach the handler, then connect.
			pool = new sql.ConnectionPool(buildPoolConfig(this.p))
			pool.on('error', () => {})
			const poolPromise = pool.connect()
			try {
				await awaitWithSignal(poolPromise, signal)
			} catch (err) {
				if (signal.aborted) {
					// The driver is still connecting: close it in the background once the
					// attempt settles, rather than blocking this return on connect(). The
					// close runs on BOTH outcomes — a connect that fails after the cancel
					// would otherwise be swallowed here and leak the dedicated pool, unlike
					// the plain connect-failure branch below.
					void poolPromise.then(() => pool.close(), () => pool.close()).catch(() => {})
					return { ok: false, error: abortError(signal.reason) }
				}
				// connect() already rejected: close the dedicated pool so a failed
				// connection does not leak it (the finally below only covers the
				// transaction, not this connect phase).
				void pool.close().catch(() => {})
				return { ok: false, error: toDbError(err, 'connect') }
			}
			// The transaction owns a dedicated pool so a timeout can tear the whole thing
			// down. Hard-break first: rip the tedious socket out from under a stuck statement
			// (pool.close() alone is graceful - tarn waits for the busy connection, which a
			// stuck server never releases). _acquiredConnection and socket are not public API,
			// so this is best-effort: if mssql moves them the call is a no-op and pool.close()
			// still frees the slot once the statement ends.
			let excludedConn: unknown
			let releasedConn: unknown
			// Two independent marks: the connection must be torn down (excluded) AND its
			// borrow handed back to the pool (released), exactly once each. The socket is
			// destroyed / closed FIRST so a waiting borrower never receives a live session
			// still carrying the unfinished transaction; each teardown step is retried once on
			// a throw and only then is the exclusion recorded. The borrow hand-back is a
			// SEPARATE step: pool.release() can throw even after the socket is gone, and if the
			// two were a single mark, a release() failure would leave the next call believing
			// the borrow is already returned — skipping the release and letting a background
			// pool.close() wait forever. Tracking them separately makes the next call retry the
			// release on the already-closed connection without closing it a second time.
			const forceReleaseTx = (): void => {
				const conn = (tx as { _acquiredConnection?: unknown } | undefined)?._acquiredConnection
				// The driver nulls _acquiredConnection (not undefined) once it has already
				// handed the borrow back to the pool — e.g. a BEGIN failure that returned the
				// connection before rejecting. Treating null as "absent" keeps the error
				// handler from dereferencing `c.socket` on null (which would throw before
				// teardown() could reach pool.close(), leaking the dedicated pool).
				if (conn == null || conn === releasedConn) return
				const c = conn as { socket?: { destroy(): void }; close?: () => void }
				if (conn !== excludedConn) {
					let excluded = false
					if (c.socket) {
						try { c.socket.destroy(); excluded = true } catch {
							try { c.socket.destroy(); excluded = true } catch { /* fall through to close() */ }
						}
					}
					if (!excluded && c.close) {
						try { c.close(); excluded = true } catch {
							try { c.close(); excluded = true } catch { /* best effort */ }
						}
					}
					if (!excluded) return
					excludedConn = conn
				}
				try {
					;(pool as unknown as { release(c: unknown): void }).release(conn)
					releasedConn = conn
				} catch { /* best effort: the connection is already excluded; the next call retries the release only */ }
			}
			const teardown = (): void => {
				forceReleaseTx()
				void pool.close().catch(() => {})
			}
			// A late borrow (the connection issued AFTER the abort/watchdog already fired) is
			// never captured by the transaction: the acquire wrapper hands it back and rejects
			// begin() without setting _acquiredConnection, so forceReleaseTx() cannot see it. It
			// must still be returned exactly once — a borrow the caller has already abandoned
			// would otherwise pin the background pool.close() forever. Tracked separately so a
			// refused pool.release() is retried on the begin() settle, mirroring forceReleaseTx's
			// releasedConn retry (the connection is idle — BEGIN was never sent — so there is no
			// socket to tear down here, only the borrow hand-back).
			let lateBorrowConn: unknown
			let lateBorrowReleased = false
			const releaseLateBorrow = (): void => {
				if (lateBorrowConn === undefined || lateBorrowReleased) return
				try {
					;(pool as unknown as { release(c: unknown): void }).release(lateBorrowConn)
					lateBorrowReleased = true
				} catch { /* best effort: the begin() settle retries the release */ }
			}
			// Bounds a rollback on the transaction's own connection: a graceful ROLLBACK against a
			// stalled server would hang forever. Races it against a timer; a refusal or timeout
			// force-releases (teardown) so the finally skips pool.close() on the never-released
			// connection, and the caller still gets the original transaction error.
			const boundedRollback = async (rollback: () => Promise<void>): Promise<void> => {
				if (signal.aborted || tornDown) return
				let timer: ReturnType<typeof setTimeout> | undefined
				try {
					// Race the rollback against its hard timer, and make that wait itself
					// abort-interruptible: on cancel the teardown listener has already ripped
					// the socket and handed pool.close() to the background, so this branch must
					// not also wait out the rollback or its 15s timer. awaitWithSignal lets go
					// at once and the finally below clears the timer.
					await awaitWithSignal(Promise.race([
						rollback(),
						new Promise<never>((_, reject) => {
							timer = setTimeout(() => reject(new Error(`mssql: rollback did not finish within ${MSSQL_ROLLBACK_TIMEOUT_MS}ms`)), MSSQL_ROLLBACK_TIMEOUT_MS)
							timer.unref?.()
						}),
					]), signal)
				} catch {
					// An abort wins over a rollback hang/refusal: the caller cancelled and the
					// teardown handler already owns the release, so do not force-release again
					// nor overwrite the abort outcome.
					if (signal.aborted) return
					tornDown = toDbError(new Error('mssql: forced release after rollback refused or hung on a busy connection'), 'tx')
					teardown()
				} finally {
					// Clear the timer on every exit: a rejected rollback() (or an abort that
					// interrupted the wait) must not leave the timeout alive until it fires and
					// keep the process waiting on it.
					if (timer !== undefined) clearTimeout(timer)
				}
			}
			// A caller that aborted while connect() was in flight fired the event before this
			// listener could be registered; adding it now would pin it to an already-aborted
			// signal forever ({ once: true } never fires). Check first and short-circuit.
			if (signal.aborted) {
				teardown()
				return { ok: false, error: abortError(signal.reason) }
			}
			const disposeTeardown = addAbortListener(signal, teardown)
			let beginPromise: Promise<sql.Transaction> | undefined
			try {
				tx = new sql.Transaction(pool)
				// Set when the fallback BEGIN watchdog fires (no deadline, no answer) while
				// begin() is still waiting to borrow its connection. teardown() cannot see the
				// borrow yet (tx._acquiredConnection is unset), so the acquire wrapper below
				// checks this flag together with the signal and returns the late borrow WITHOUT
				// sending BEGIN — the caller already holds the error.
				let beginTimedOut: TDbError | undefined
				// A cancel (or the fallback BEGIN watchdog) that lands while begin() is still
				// waiting to borrow its connection is invisible to teardown(): it fires once at
				// abort/timeout time, before the connection exists, so forceReleaseTx() is a
				// no-op and the re-release in the catch is tied to begin() settling — which
				// never happens if the driver then hangs waiting for a BEGIN response. Wrap the
				// pool's acquire so the cancel/timeout is re-checked at the exact moment the
				// connection is issued, BEFORE BEGIN is sent: a still-idle connection is
				// released at once and begin() rejects, so the background pool.close() never
				// waits on a connection the caller has already abandoned.
				const poolAcquire = (pool as unknown as { acquire(req: unknown, cb: (err: unknown, connection?: unknown, config?: unknown) => void): unknown }).acquire.bind(pool)
				;(pool as unknown as { acquire: unknown }).acquire = (requester: unknown, callback: (err: unknown, connection?: unknown, config?: unknown) => void): unknown => {
					return poolAcquire(requester, (err, connection, config) => {
						if (err) return callback(err)
						if (signal.aborted || beginTimedOut !== undefined) {
							// The connection is still idle (BEGIN has not been sent): hand it
							// back so the closing pool does not wait on it, and fail begin()
							// with the abort/watchdog error instead of sending a BEGIN nobody
							// wants. Record it so the begin() settle retry below can still
							// release it if this first hand-back is refused.
							lateBorrowConn = connection
							releaseLateBorrow()
							return callback(signal.aborted ? abortError(signal.reason) : beginTimedOut)
						}
						callback(null, connection, config)
					})
				}
				// begin() borrows the connection AND sends BEGIN TRANSACTION; it must be
				// abort-interruptible, otherwise a hung BEGIN (the server never answers) would
				// pin the transaction here forever while teardown already handed pool.close() to
				// the background and that close waits on the busy connection. awaitWithSignal
				// lets go on abort; the begin() promise keeps running and is released on settle.
				// With NO deadline and NO external abort the signal never fires, so a hung BEGIN
				// would pin the call forever (the driver's requestTimeout is disabled) - the
				// fallback timer below bounds it and tears the half-begun connection down.
				beginPromise = tx.begin()
				let beginWatchdog: ReturnType<typeof setTimeout> | undefined
				try {
					if (hasDeadline) {
						// The deadline already bounds the BEGIN through the signal.
						await awaitWithSignal(beginPromise, signal)
					} else {
						await awaitWithSignal(Promise.race([
							beginPromise,
							new Promise<never>((_, reject) => {
								beginWatchdog = setTimeout(() => reject(new Error(`mssql: BEGIN TRANSACTION did not finish within ${MSSQL_TX_BEGIN_WATCHDOG_FALLBACK_MS}ms`)), MSSQL_TX_BEGIN_WATCHDOG_FALLBACK_MS)
								beginWatchdog.unref?.()
							}),
						]), signal)
					}
				} catch (err) {
					// A hung BEGIN (fallback fired, not an abort) leaves the borrowed connection
					// busy waiting for a response that never came: there is nothing to roll back,
					// so force-release instead. The abort case re-throws to the outer catch, which
					// owns the release for it.
					if (!signal.aborted) {
						tornDown = toDbError(err instanceof Error ? err : new Error(String(err)), 'tx')
						// Flag the watchdog expiry BEFORE teardown(): a late acquire must see it
						// and return the borrow without sending BEGIN (see the wrapper above).
						beginTimedOut = tornDown
						teardown()
						// begin() keeps running: when it settles (the hung BEGIN fails or the
						// torn-down socket rejects it), force-release the connection it acquired so
						// the background pool.close() never waits on it. Idempotent by identity.
						void beginPromise?.then(() => { forceReleaseTx(); releaseLateBorrow() }, () => { forceReleaseTx(); releaseLateBorrow() })
						return { ok: false, error: tornDown }
					}
					throw err
				} finally {
					if (beginWatchdog !== undefined) clearTimeout(beginWatchdog)
				}
				// begin() may resolve after the deadline fired mid-acquire: teardown already
				// ripped the socket (and handed pool.close() to the background). Re-check before
				// running the callback so it does not execute side effects after the caller
				// already holds 'aborted'.
				if (signal.aborted) {
					// The connection was acquired only after teardown ran, so teardown could
					// not see it, and its background pool.close() would wait forever on a busy
					// (now acquired) connection. Release it now through the same idempotent
					// path (destroy the socket AND hand the borrow back to tarn). The pool is
					// closing anyway, so do not start a second pool.close().
					forceReleaseTx()
					return { ok: false, error: abortError(signal.reason) }
				}
				const transaction = tx
				// Unified rollback: if the deadline fired or the socket was already torn
				// down, there is nothing to roll back. If rollback() itself is refused (a
				// busy or dead connection), force the release so the finally skips
				// pool.close() and the caller still gets the original transaction error
				// instead of hanging on the close.
				const rollbackSafe = async (): Promise<void> => boundedRollback(() => transaction.rollback())
				// Reads the server-side nesting level (@@TRANCOUNT) on the transaction's own
				// connection. The adapter's begin() raised it to 1; any other value means the
				// callback opened (or closed) a level of its own through a raw batch, which the
				// driver's COMMIT/ROLLBACK cannot see — committing then would decrement the
				// counter without committing the callback's inner work, and the closing session
				// would roll the inner work back while the adapter reports success
				// (scan-20261206-0004 #9). A failed read (no live connection in a unit test, or
				// a transient driver error) or a result WITHOUT a usable value is NOT evidence
				// that the level is 1: COMMIT is then refused and the session torn down instead.
				// A successful COMMIT answer is not a substitute for the check — at nesting
				// level 2 SQL Server would decrement 2 -> 1 without committing the callback's
				// work, and the closing session would roll it back AFTER success was returned
				// (scan-20261206-0006 #8). A TIMED-OUT read is different: the probe SELECT is
				// still active on the connection and COMMIT would be refused for it, so
				// readTranCount re-throws a marker that tears the session down BEFORE the COMMIT
				// phase (scan-20261206-0005 #4). `undefined` means "unconfirmed": the caller
				// tears the session down without COMMIT.
				const readTranCount = async (): Promise<number | undefined> => {
					let timer: ReturnType<typeof setTimeout> | undefined
					try {
						const req = new sql.Request(transaction)
						const res = await awaitWithSignal(Promise.race([
							req.query('SELECT @@TRANCOUNT AS __vv_trancount'),
							new Promise<never>((_, reject) => {
								timer = setTimeout(() => reject(new MssqlTranCountProbeTimeout()), MSSQL_TX_TRANCOUNT_READ_TIMEOUT_MS)
								timer.unref?.()
							}),
						]), signal)
						const row = res?.recordset?.[0] as Record<string, unknown> | undefined
						const value = row === undefined ? undefined : row['__vv_trancount']
						if (typeof value === 'number') return value
						const parsed = typeof value === 'string' ? Number(value) : NaN
						// A value that cannot be read as a number is not "confirmed 1": return
						// undefined so the caller refuses COMMIT rather than committing over an
						// unverifiable level (scan-20261206-0006 #8).
						return Number.isNaN(parsed) ? undefined : parsed
					} catch (err) {
						// A timed-out probe SELECT is still active on the connection (the timer only
						// released this wait, not the driver's request), so it is NOT "no evidence of
						// nesting": re-throw the marker and let the caller tear the session down BEFORE
						// COMMIT (scan-20261206-0005 #4). An abort also surfaces here as a rejection,
						// but the abort handler already owns the teardown, so return undefined and let
						// the caller's signal.aborted re-check win. Any other failure (a driver error,
						// no live connection in a unit test) is NOT evidence that the level is 1:
						// return undefined so the caller tears the session down without COMMIT
						// (scan-20261206-0006 #8).
						if (err instanceof MssqlTranCountProbeTimeout && !signal.aborted) throw err
						return undefined
					} finally {
						if (timer !== undefined) clearTimeout(timer)
					}
				}
				let closed = false
				// Every exec() promise is tracked so a fire-and-forget call (exec() without
				// awaiting) is detected at COMMIT time and fails the transaction instead of
				// committing over a statement whose outcome the caller never observed.
				const inFlightExecs = new Set<Promise<unknown>>()
				// First rejection from a tracked exec(): captured so a fire-and-forget call
				// that rejected before the callback returned still fails the transaction at
				// COMMIT time (it is no longer "in flight", so inFlightExecs alone misses it).
				let firstExecError: TDbError | undefined
				const exec = async (query: string, params: TDbParam[]): Promise<TDbTxResult> => {
					// Contract (types.ts TDbTxExec): once the signal is aborted the
					// connection is being torn down, so exec() rejects rather than run
					// a statement on it (deterministic, not just via the socket teardown).
					if (closed) throw toDbError(new Error('mssql: transaction is closed; exec cannot be used after the callback returns'), 'tx')
					if (signal.aborted) throw abortError(signal.reason)
					// The watchdog already tore the socket down: a later exec must surface that
					// error instead of running a statement on a dead connection.
					if (tornDown) throw tornDown
					const req = new sql.Request(transaction)
					req.stream = true
					// See execStream: positional mode keeps duplicate column aliases visible so
					// they can be rejected rather than merged into a corrupt row.
					req.arrayRowMode = true
					let q: string
					try {
						q = buildMssqlQuery(query, params)
						assertNoDuplicateParams(params)
						for (const p of params) mssqlInput(req, p)
					} catch (err) {
						// buildMssqlQuery/mssqlInput throw synchronously on a missing/out/
						// unknown-type param; the async wrapper turns it into a rejection so
						// exec(...).catch(...) sees it, and tagging it 'query' keeps it from
						// being misreported as kind 'user' (which the same query via exec()
						// would never be).
						throw toDbError(err, 'query')
					}
					// Stream the statement (like execStream) so rowsAffected counts DML
					// correctly even under SET NOCOUNT ON: the non-streaming
					// res.rowsAffected/res.recordsets bookkeeping lost a NOCOUNT-suppressed
					// SELECT's slot and misread the following DML as a SELECT (see
					// MssqlStatementTracker). In streaming mode res.recordset stays empty, so
					// rows are collected from the row events and only the first recordset is
					// returned — the res.recordset equivalent.
					const tracker = new MssqlStatementTracker(isSingleDmlStatement(q))
					let recordsetIndex = -1
					let colNames: string[] = []
					let dupError: Error | undefined
					const rows: Record<string, unknown>[] = []
					let dmlTotal = 0
					let hasDml = false
					// Settled by the abort/watchdog/done paths below. The data handlers check it so
					// a late recordset/row arriving after the promise already settled cannot rewrite
					// colNames/rows/dupError under a result the caller already holds (rows is shared
					// by reference with the resolved value). The 'error' listener below stays armed:
					// a late failure is still captured, it just cannot re-open a settled promise.
					let settled = false
					req.on('recordset', (columns: Record<string, unknown> | unknown[]) => {
						if (settled) return
						tracker.recordset()
						recordsetIndex += 1
						colNames = Array.isArray(columns) ? (columns as Array<{ name?: string }>).map((c) => c.name ?? '') : []
						const dup = duplicateColumnName(columns)
						if (dup !== undefined) dupError = new Error(`mssql: duplicate column name "${dup}" in the result set`)
					})
					req.on('row', (row: object | unknown[]) => {
						if (settled) return
						tracker.row()
						if (recordsetIndex !== 0) return
						const value = Array.isArray(row) && colNames.length > 0
							? Object.fromEntries(colNames.map((name, i) => [name, (row as unknown[])[i]]))
							: row as Record<string, unknown>
						rows.push(value)
					})
					onTopLevelDone(req, (count) => {
						if (settled) return
						const dml = tracker.rowsAffected(count)
						if (dml !== null) { hasDml = true; dmlTotal += dml }
					}, isSingleDmlStatement(q))
					// stream: true routes success to the 'done' event and failures to the
					// 'error' event (the query() promise alone does not carry a stream
					// error). But the 'error' event fires while the connection is still
					// borrowed, and 'done' only after mssql releases it back to the
					// transaction — so reject on 'done' (once the connection is free), not
					// on 'error', or the rollback in the catch below would deadlock on a
					// connection the failed request still holds. The 'error' listener just
					// captures the failure (and stops it being an unhandled event).
					return await new Promise<TDbTxResult>((resolve, reject) => {
						const error: { err: Error | null } = { err: null }
						let watchdog: ReturnType<typeof setTimeout> | undefined
						// An abort tears the socket down (the transaction's teardown), but this
						// exec's watchdog would otherwise outlive it — up to windowMs — if
						// 'done' never follows the teardown, keeping the event loop alive after
						// withTxTimeout has already returned (the same leak review9 2.2 fixed
						// for armCommitDeadline). Settle on abort so the timer is cleared and the
						// promise does not hang; reject with the abort error, matching the exec
						// contract (once the signal is aborted, exec rejects rather than run).
						const onAbort = (): void => {
							if (settled) return
							settled = true
							if (watchdog !== undefined) { clearTimeout(watchdog); watchdog = undefined }
							reject(abortError(signal.reason))
						}
						const disposeOnAbort = addAbortListener(signal, onAbort)
						const settleDone = (): void => {
							if (settled) return
							settled = true
							disposeOnAbort()
							if (watchdog !== undefined) { clearTimeout(watchdog); watchdog = undefined }
							if (dupError) reject(toDbError(dupError, 'query'))
							else if (error.err) reject(toDbError(error.err, 'query'))
							else resolve({ rows, ...(hasDml ? { rowsAffected: dmlTotal } : {}) })
						}
						// 'done' is not guaranteed to follow every failure in every mssql
						// release, but mssql also emits 'error' for every statement-level
						// failure (constraint, RAISERROR) while the batch keeps running — so a
						// fixed timer armed on 'error' alone would rip the socket out from under
						// a still-running batch. This is a liveness watchdog instead: armed and
						// re-armed on every event that proves the batch is alive
						// (recordset/row/rowsaffected) — including on a fully successful batch,
						// where it still guards a driver that silently stops mid-stream — it
						// fires only after `windowMs` of total silence — the one reliable
						// symptom of "done will never arrive" (a silently dead socket). The window
						// is the transaction's own deadline when one is set; without one the
						// fallback constant still bounds a bare execTxDynamic. Firing tears the
						// socket down (the same teardown an abort performs, so the finally's
						// pool.close() does not wait on a connection the driver never releases)
						// and rejects as 'query'.
						const windowMs = timeoutMs !== undefined && timeoutMs > 0 ? timeoutMs : MSSQL_TX_DONE_WATCHDOG_FALLBACK_MS
						const armWatchdog = (): void => {
							if (settled) return
							if (watchdog !== undefined) { clearTimeout(watchdog); watchdog = undefined }
							watchdog = setTimeout(() => {
								watchdog = undefined
								if (settled) return
								settled = true
								disposeOnAbort()
								tornDown = toDbError(error.err ?? new Error(`mssql: no activity from the driver within ${windowMs}ms`), 'query')
								onTornDown(tornDown)
								teardown()
								reject(tornDown)
							}, windowMs)
						}
						req.on('recordset', armWatchdog)
						req.on('row', armWatchdog)
						req.on('rowsaffected', armWatchdog)
						req.on('error', (err: Error) => { error.err = err; armWatchdog() })
						req.on('done', () => settleDone())
						// Some mssql releases reject the query() promise on a stream error
						// (before 'done' frees the connection); rejecting here would run the
						// rollback below on a connection the failed request still holds. Record
						// it and let the 'done' listener reject once the connection is free.
						// Parameterless SQL runs as a plain batch so the driver emits one
						// top-level `done` per statement (see onTopLevelDone): a multi-statement
						// batch reports each statement's count, where sp_executesql (query())
						// would only deliver the last doneInProc. Parameters still require
						// query(): batch() would inline them as declare/select statements that
						// inject spurious recordsets, breaking the tracker.
						try {
							(params.length === 0 ? req.batch(q) : req.query(q)).catch((err) => { error.err = err; armWatchdog() })
						} catch (err) {
							// A synchronous throw from query() means the request never started (a
							// driver validation error before send): no 'done' will ever arrive, so
							// settle now with the query error - remove onAbort, clear the watchdog,
							// reject immediately - instead of arming a watchdog that would only
							// delay the error and then rip the socket out from under an unstarted
							// request.
							error.err = err instanceof Error ? err : new Error(String(err))
							settleDone()
						}
						// Arm the watchdog for the statement's whole lifetime, not just after the
						// first event: a statement silent from the very first moment (a dead
						// socket right after send, a WAITFOR with nothing to stream) must be cut
						// too, not only one that goes silent after it already started emitting.
						armWatchdog()
					})
				}
				// Pass a tracking wrapper (not exec itself) so a fire-and-forget call is
				// caught at COMMIT time: the promise is added to inFlightExecs and removed
				// when it settles.
				const trackedExec = (query: string, params: TDbParam[]): Promise<TDbTxResult> => {
					const p = exec(query, params)
					inFlightExecs.add(p)
					p.then(
						() => { inFlightExecs.delete(p) },
						(err) => {
							inFlightExecs.delete(p)
							if (firstExecError === undefined) firstExecError = isDbError(err) ? err : toDbError(err, 'query')
						},
					)
					return p
				}
				// The callback's resolved value is the transaction's result: it is only
				// assigned on success (the catch below always returns), so the `!` is the
				// "assigned before every fall-through" assertion, not a suppressed init bug.
				let result!: T
				try {
					// Race the callback against the forced teardown AND the abort signal: a callback
					// that swallows an exec() rejection and then waits on its own signal (or any
					// never-settling promise) must not hang the transaction after the watchdog already
					// tore the socket down. awaitWithSignal also rejects on abort, so a callback that
					// ignores the signal still lets the body reach its finally (disposeTeardown +
					// pool.close) instead of leaking the await forever. The race keeps a rejection
					// handler on the loser, so a late callback rejection is still observed (no
					// unhandledRejection).
					result = await awaitWithSignal(
						Promise.race([
							Promise.resolve().then(() => {
								// A cancel can land between the earlier signal checks (connect, begin,
								// exec) and this microtask: the callback must not run — and must not see
								// an already-aborted signal — for a call the caller already abandoned.
								// Re-check right before invoking it; on abort the race rejects with the
								// abort error and the callback is never called.
								if (signal.aborted) throw abortError(signal.reason)
								return cb(trackedExec, signal)
							}),
							tornDownPromise.then((error: TDbError): never => { throw error }),
						]),
						signal,
					)
				} catch (err) {
					closed = true
					// The watchdog forced the teardown while cb was still running: surface that error
					// instead of the callback's own (this return skips the COMMIT below; a late callback
					// exec() observes tornDown and rejects).
					if (tornDown) return { ok: false, error: tornDown }
					if (!signal.aborted && !tornDown) {
						// A callback throw while exec()s are still streaming: rollback() would
						// race the active requests and reject, and pool.close() in the finally
						// would then hang on the still-borrowed connection. Let the in-flight
						// requests settle (their watchdogs bound the wait), then roll back; if
						// the connection still cannot be released, tear it down so the finally
						// skips pool.close().
						if (inFlightExecs.size > 0) await Promise.allSettled([...inFlightExecs])
						// The watchdog may have forced the teardown while the requests were settling:
						// surface that, not the callback's own error (same re-check as the
						// fire-and-forget branch below).
						if (tornDown) return { ok: false, error: tornDown }
						await rollbackSafe()
					}
					return { ok: false, error: isDbError(err) ? err : toDbError(err, 'user') }
				}
				closed = true
				// Forbid fire-and-forget: the callback returned while an exec() was still in
				// flight. Committing over it would fixate work the caller never observed. Wait
				// for the abandoned statement (bounded by the transaction deadline / external
				// abort), roll back, and fail without COMMIT.
				if (inFlightExecs.size > 0) {
					await Promise.allSettled([...inFlightExecs])
					// An abort (or the watchdog) during the settle wait tore the socket down and
					// teardown already handed pool.close() to the background: surface that, not
					// UNFINISHED_EXEC, so a cancelled transaction never reports a fire-and-forget
					// error for work the caller deliberately abandoned.
					if (signal.aborted) return { ok: false, error: abortError(signal.reason) }
					if (tornDown) return { ok: false, error: tornDown }
					await rollbackSafe()
					// An abort landing during rollbackSafe() (which is now abort-interruptible)
					// must not fall through to UNFINISHED_EXEC: the caller already holds the
					// abort outcome and the teardown handler owns the connection release.
					if (signal.aborted) return { ok: false, error: abortError(signal.reason) }
					return { ok: false, error: { message: 'mssql: the callback returned while an exec() was still in flight; await every exec before returning', kind: 'tx', code: 'UNFINISHED_EXEC' } }
				}
				// A tracked exec() rejected and the callback returned without surfacing it
				// (the rejection settled before the callback returned, so it was no longer
				// "in flight"): fail the transaction rather than commit over a statement
				// that never ran. The aborted/tornDown cases fall through to the checks
				// inside the try, so those always win over this.
				if (firstExecError !== undefined && !signal.aborted && !tornDown) {
					await rollbackSafe()
					return { ok: false, error: firstExecError }
				}
				try {
					// If the watchdog fired while cb was running (and cb swallowed the error and
					// returned normally), the connection is torn down: surface that error instead
					// of committing on a dead socket.
					if (tornDown) return { ok: false, error: tornDown }
					// The deadline may already have fired while cb was still running: if
					// the signal is aborted, do NOT commit - the caller already holds
					// 'timeout'/'aborted' and a commit now would double-apply on retry.
					// This is the deterministic backstop (teardown is best-effort).
					if (signal.aborted) return { ok: false, error: abortError(signal.reason) }
					// The callback may have changed the nesting level through a raw batch
					// (its own BEGIN TRANSACTION / COMMIT), which the driver's COMMIT/ROLLBACK
					// cannot see: committing now would decrement @@TRANCOUNT from 2 to 1 WITHOUT
					// committing the callback's inner work, and the closing session would then
					// roll it back while the adapter reports success. Read @@TRANCOUNT on the
					// same connection right before COMMIT and refuse success on any level the
					// adapter's own begin() did not produce (scan-20261206-0004 #9).
					let tranCount: number | undefined
					try {
						tranCount = await readTranCount()
					} catch (err) {
						// A timed-out @@TRANCOUNT probe still has its SELECT active on the connection,
						// so COMMIT would be refused by the driver for that active request and
						// misreported as "COMMIT sent". Tear the session down and fail BEFORE the
						// COMMIT phase — do not arm the commit deadline and do not send COMMIT
						// (scan-20261206-0005 #4).
						if (err instanceof MssqlTranCountProbeTimeout) {
							tornDown = toDbError(err, 'tx')
							disposeTeardown()
							teardown()
							return { ok: false, error: tornDown }
						}
						throw err
					}
					// The read can outlive the deadline (the probe SELECT raced against the
					// signal): re-check so an abort landing mid-read still wins.
					if (signal.aborted) return { ok: false, error: abortError(signal.reason) }
					if (tranCount !== 1) {
						// Tear the whole session down, not rollback(): the driver's rollback() issues
						// a single ROLLBACK that only decrements the counter one level, leaving the
						// callback's inner transaction uncommitted. Destroying the socket rolls back
						// every level and closes the connection. `undefined` means the probe did not
						// confirm level 1 — the transaction still ends WITHOUT COMMIT, because a
						// successful COMMIT over an unverified level could decrement 2 -> 1 and leave
						// the work to be rolled back by the session close after success was reported
						// (scan-20261206-0006 #8).
						tornDown = toDbError(new Error(
							tranCount === undefined
								? 'mssql: refused COMMIT - the @@TRANCOUNT check did not confirm nesting level 1; the session was torn down so the uncommitted work rolls back'
								: `mssql: refused COMMIT - the callback left the transaction at nesting level ${tranCount} (expected 1); the session was torn down so the uncommitted work rolls back`
						), 'tx')
						disposeTeardown()
						teardown()
						return { ok: false, error: tornDown }
					}
					// The COMMIT phase is bounded by a hard timer (armCommitDeadline) that
					// reports an ambiguous outcome (COMMIT_TIMEOUT) rather than 'timeout': the
					// server may already have committed, so a plain timeout would make a
					// retry double-apply. The external abort still applies.
					armCommitDeadline()
					// With NO deadline and NO external abort the signal never fires and
					// armCommitDeadline is a no-op, so a hung COMMIT would pin the call forever
					// (the driver's requestTimeout is disabled). The fallback timer below bounds it
					// and reports the same ambiguous COMMIT_TIMEOUT (no answer does not mean the
					// transaction was not committed).
					const commitPromise = transaction.commit()
					let commitWatchdog: ReturnType<typeof setTimeout> | undefined
					try {
						if (hasDeadline) {
							await awaitWithSignal(commitPromise, signal)
						} else {
							await awaitWithSignal(Promise.race([
								commitPromise,
								new Promise<never>((_, reject) => {
									commitWatchdog = setTimeout(() => reject(new MssqlCommitFallback()), MSSQL_TX_COMMIT_WATCHDOG_FALLBACK_MS)
									commitWatchdog.unref?.()
								}),
							]), signal)
						}
					} finally {
						if (commitWatchdog !== undefined) clearTimeout(commitWatchdog)
					}
					// The abort can land while COMMIT is in flight: teardown then owns the pool
					// and the commit was never acknowledged, so the success path below must not
					// run (no commitConfirmed, no double close).
					if (signal.aborted) return { ok: false, error: abortError(signal.reason) }
					// Acknowledged: deliver the committed result now (commitConfirmed) so the
					// caller's result no longer waits on the pool release below.
					commitConfirmed(result)
				} catch (err) {
					// The fallback COMMIT watchdog fired (no deadline, no answer): the transaction
					// may already have committed, so report the ambiguous COMMIT_TIMEOUT and
					// force-release - never a plain 'timeout' (a retry would double-apply).
					if (err instanceof MssqlCommitFallback) {
						tornDown = toDbError(new Error(`mssql: COMMIT did not finish within ${MSSQL_TX_COMMIT_WATCHDOG_FALLBACK_MS}ms`), 'tx')
						// Remove the abort listener BEFORE handing pool.close() to the background:
						// an external abort landing between teardown() and the finally would
						// otherwise re-run teardown() and close the pool a second time.
						disposeTeardown()
						teardown()
						return { ok: false, error: { message: 'mssql: COMMIT outcome unknown (no answer within the fallback watchdog); the transaction may or may not have been committed', kind: 'tx', code: 'COMMIT_TIMEOUT' } }
					}
					// Distinguish a server-acknowledged COMMIT refusal from a lost connection:
					// only a whitelisted server error number proves the server evaluated the COMMIT
					// and answered "no" (nothing applied, rollback safe). Any other positive number
					// is a server error that does not confirm the COMMIT itself was refused (a
					// session kill or a shutdown), so the outcome stays unknown — report
					// COMMIT_ABORTED and force-release. A transport failure (socket closed, reset)
					// carries no server number at all.
					const num = (err as { number?: unknown }).number
					const confirmedRefusal = typeof num === 'number' && MSSQL_COMMIT_REFUSED_CODES.has(num)
					if (confirmedRefusal) {
						await rollbackSafe()
						return { ok: false, error: toDbError(err, 'tx') }
					}
					const msg = err instanceof Error ? err.message : String(err)
					// The connection's state is unknown (COMMIT may have applied): a graceful
					// pool.close() would wait on a connection the driver never returns.
					// Force-release it (rip the socket) so the finally skips the close and
					// the caller is not blocked behind a hang.
					tornDown = toDbError(new Error(`mssql: connection lost during COMMIT (${msg})`), 'tx')
					// Same as the COMMIT_TIMEOUT branch: drop the abort listener before the
					// background pool.close() so a later external abort cannot close twice.
					disposeTeardown()
					teardown()
					return { ok: false, error: { message: `mssql: COMMIT sent but the connection was lost before the server answered; the transaction may or may not have been committed (${msg})`, kind: 'tx', code: 'COMMIT_ABORTED' } }
				}
				// COMMIT acknowledged: deliver success now and release the pool in the
				// background so a hang in pool.close() can neither report COMMIT_TIMEOUT nor
				// block the caller's result.
				disposeTeardown()
				released = true
				void pool.close().catch(() => {})
				return { ok: true, result }
			} catch (err) {
				// begin() failing (or an abort landing mid-begin) is the only thing that reaches
				// here now. If the abort fired mid-acquire and begin() rejected on the torn-down
				// socket, the abort wins.
				if (signal.aborted) {
					// The connection may have been acquired only after teardown ran, so teardown
					// could not see it and its background pool.close() would wait forever on the
					// still-borrowed connection. Release it now through the same idempotent path
					// (destroy the socket AND hand the borrow back to tarn); the pool is closing
					// anyway, so do not start a second pool.close(). If begin() had not yet
					// acquired its connection when the abort fired (the borrow was still in
					// flight), release it again once begin() settles so the background close never
					// waits forever on a connection that arrives after the teardown; the release
					// is idempotent by identity, so a double release is a no-op. A borrow the
					// transaction never captured (the acquire wrapper handed it back without
					// setting _acquiredConnection) is covered by releaseLateBorrow on the same
					// settle retry, so a refused hand-back is still retried rather than leaked.
					forceReleaseTx()
					void beginPromise?.then(() => { forceReleaseTx(); releaseLateBorrow() }, () => { forceReleaseTx(); releaseLateBorrow() })
					return { ok: false, error: abortError(signal.reason) }
				}
				if (tx) { await boundedRollback(tx.rollback.bind(tx)) }
				return { ok: false, error: toDbError(err, 'tx') }
			} finally {
				disposeTeardown()
				// teardown() (abort or watchdog) already handed pool.close() to the background;
				// do not close a second time, and do not wait for a graceful close that may never
				// finish on a connection the driver never releases (the watchdog path has no
				// abort to gate on, so without tornDown this would hang a bare execTxDynamic).
				if (!signal.aborted && !released && !tornDown) {
					try { await pool.close() } catch {}
				}
			}
		}, external)
	}
}
