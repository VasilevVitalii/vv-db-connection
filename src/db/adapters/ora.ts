import oracledb from 'oracledb'
import type { IDbAdapterInternal, TDbCol, TDbError, TDbParam, TDbRes, TDbStreamEvent, TDbTxCb, TDbTxResult } from '../types'
import type { TConnOra } from '../connection'
import type { TResult } from '../../tresult'
import { mapPlaceholders, SQL_ATOM_ORA } from '../placeholders'
import { toDbError, isDbError, withTxTimeout, abortError, assertTimeoutMs, assertOraPool, awaitWithSignal, onAbort as addAbortListener, commitAbortedError } from '../helpers'

type OraMetadata = { name: string; dbTypeName: string; byteSize?: number; scale?: number; precision?: number }
type OraBindValue = oracledb.BindParameter | string | number | bigint | Date | Buffer | null | undefined

// A forced parameter type (TDbParam.type) maps a driver-native type name ('NUMBER',
// 'VARCHAR2', 'DATE', 'CLOB', ...) to the oracledb DbType. Without it the driver infers
// the type from the JS value; forcing it pins the exact bind type. Unknown names throw
// before the query is sent rather than failing server-side.
const ORA_IN_TYPES: Record<string, oracledb.DbType> = {
	VARCHAR2:  oracledb.DB_TYPE_VARCHAR,
	NVARCHAR2: oracledb.DB_TYPE_NVARCHAR,
	CHAR:      oracledb.DB_TYPE_CHAR,
	NUMBER:    oracledb.DB_TYPE_NUMBER,
	DATE:      oracledb.DB_TYPE_DATE,
	TIMESTAMP: oracledb.DB_TYPE_TIMESTAMP,
	CLOB:      oracledb.DB_TYPE_CLOB,
	BLOB:      oracledb.DB_TYPE_BLOB,
	RAW:       oracledb.DB_TYPE_RAW,
	BOOLEAN:   oracledb.DB_TYPE_BOOLEAN,
	JSON:      oracledb.DB_TYPE_JSON,
}

export function oraBind(p: TDbParam): OraBindValue {
	const dir = p.direction === 'out' ? oracledb.BIND_OUT : p.direction === 'inout' ? oracledb.BIND_INOUT : oracledb.BIND_IN
	if (p.type === undefined) {
		// OUT/INOUT have no server-side type to allocate the out buffer from - the caller
		// must force one, or the driver answers NJS-0058 for the missing type at execute time.
		if (dir !== oracledb.BIND_IN) throw new Error(`ora: ${p.direction} parameter ${p.name} needs a type`)
		return p.value as OraBindValue
	}
	// ORA_IN_TYPES[p.type] also resolves Object.prototype members ('toString', 'constructor',
	// ...), which pass a plain undefined check and would be bound as a bogus DbType. Require an
	// own property (as the mssql adapter does) so unknown names throw before the query is sent.
	if (!Object.prototype.hasOwnProperty.call(ORA_IN_TYPES, p.type)) throw new Error(`ora: unknown param type: ${p.type}`)
	const t = ORA_IN_TYPES[p.type]
	// An OUT bind carries no input value; INOUT keeps the caller's value as its in value.
	// OUT/INOUT allocates the driver's default output buffer (200 bytes for strings/RAW) -
	// maxSize overrides it. A result larger than the buffer raises an error (the driver does
	// not truncate silently), so callers must size the buffer for the real result.
	const maxSize = p.direction === 'out' || p.direction === 'inout' ? p.maxSize : undefined
	return { dir, type: t, val: dir === oracledb.BIND_OUT ? undefined : p.value, ...(maxSize !== undefined ? { maxSize } : {}) } as OraBindValue
}

function toSchema(meta: OraMetadata[]): TDbCol[] {
	return meta.map((m) => ({
		name:      m.name,
		kind:      m.dbTypeName,
		len:       m.byteSize,
		scale:     m.scale,
		precision: m.precision,
	}))
}

// How long close() waits for an in-flight statement/stream/fetch to settle before it
// gives up and proceeds. If close() races a still-running statement the driver answers
// NJS-032 and drops the connection out of the pool instead of returning it, so this is a
// bound on a genuinely stuck statement, not a normal wait.
const ORA_CLOSE_WAIT_FALLBACK_MS = 1000

// ORA codes that unambiguously mean the server refused the COMMIT (it evaluated the COMMIT
// and answered "no", so nothing was applied and a rollback is safe). A positive errorNum NOT
// in this set does not prove the server rejected the COMMIT itself — a killed session
// (ORA-00028), a shutdown, or any other server error leaves the outcome unknown — so it is
// reported COMMIT_ABORTED and the connection dropped, never rolled back.
const COMMIT_REFUSED_ORA_CODES = new Set<number>([
	2091, // ORA-02091: transaction rolled back (a deferred constraint failed at COMMIT)
	2089, // ORA-02089: COMMIT not allowed in a subordinate session
])

// Await a promise that must settle before close() (an interrupted statement, a stream's
// 'close', a DML/PL-SQL fetch), bounded by ORA_CLOSE_WAIT_FALLBACK_MS so a truly stuck
// promise cannot hang connection release. Resolves true when the promise settled within
// the bound, false when it timed out - callers use the false result to drop (rather than
// pool) a connection whose break()/statement never landed. The timer is cleared in a
// finally, on both exits: a fast settle must not leave a 1s timer holding the event loop
// (short-lived scripts and tests would exit ~1s late), and a rejecting promise must not
// leave it either - the caller's own outcome (and its finally) would otherwise be
// pre-empted by a dangling timer or by the rejection escaping from a cleanup block.
async function boundedWait(p: Promise<unknown>): Promise<boolean> {
	let timer: ReturnType<typeof setTimeout> | undefined
	const fallback = new Promise<boolean>((res) => { timer = setTimeout(() => res(false), ORA_CLOSE_WAIT_FALLBACK_MS) })
	try {
		return await Promise.race([p.then(() => true), fallback])
	} finally {
		if (timer !== undefined) clearTimeout(timer)
	}
}

// res.implicitResults, with resultSet:true, is an array of ResultSets - one per
// DBMS_SQL.RETURN_RESULT in a PL/SQL block - each carrying its own metadata. Read and
// close every one (an unclosed ResultSet keeps its cursor open and the connection busy,
// and oracledb does not auto-close the resultSet:true form) and return one { schema, rows }
// per result set, so the caller can emit them as their own results instead of dropping
// the rows silently.
//
// Returns { results, cleanupFailed, error } instead of throwing directly: when a cursor
// close fails (and its retry below also fails) the cursor is still open server-side and
// the session cannot be pooled cleanly, so the caller must drop it - but a cleanup
// failure must not mask the original read error. cleanupFailed carries that signal;
// error carries the first failure (a failed getRows(), or a close that failed after a
// successful read) for the caller to rethrow.
interface OraImplicitResults {
	results: TDbRes[]
	cleanupFailed: boolean
	error?: unknown
}

async function readImplicitResults(res: oracledb.Result<Record<string, unknown>>, signal?: AbortSignal): Promise<OraImplicitResults> {
	const results: TDbRes[] = []
	const items = res.implicitResults ?? []
	let cleanupFailed = false
	for (let i = 0; i < items.length; i++) {
		const item = items[i]
		// With resultSet:false each element would be a plain row array (no metadata);
		// the adapter always executes with resultSet:true, so skip that shape defensively.
		if (item === undefined || Array.isArray(item)) continue
		// An abort means the connection is being torn down (break + close in flight): start
		// no NEW cursor read (finding #18). Close this and every ResultSet still open WITHOUT
		// reading them, and report the abort so the caller stops before materializing OUT.
		if (signal?.aborted) {
			for (let j = i; j < items.length; j++) {
				const rest = items[j]
				if (rest !== undefined && !Array.isArray(rest)) { try { await rest.close() } catch { cleanupFailed = true } }
			}
			return { results, cleanupFailed, error: abortError(signal.reason) }
		}
		try {
			const fetched = await item.getRows()
			// An abort that landed during getRows() must still release the fetched rows'
			// Lob descriptors (destroy-without-read: a read is its own round-trip and must
			// not run on a torn-down call) before the abort surfaces. The catch below closes
			// this and every remaining set without reading them (finding #4).
			if (signal?.aborted) {
				if (await destroyLobs(fetched)) throw markLobCleanupFailed(abortError(signal.reason))
				throw abortError(signal.reason)
			}
			results.push({ schema: toSchema(item.metaData as unknown as OraMetadata[]), rows: await materializeRows(fetched, signal) })
			await item.close()
		} catch (err) {
			// getRows() threw mid-way, or close() failed after a successful read: close
			// this and every ResultSet still open behind it, or their cursors stay open
			// and the connection stays busy. A close that ALSO fails means the cursor is
			// still open server-side: flag cleanupFailed so the caller drops the session
			// instead of pooling it, while the original error (read or close) still
			// propagates unmasked.
			for (let j = i; j < items.length; j++) {
				const rest = items[j]
				if (rest !== undefined && !Array.isArray(rest)) { try { await rest.close() } catch { cleanupFailed = true } }
			}
			return { results, cleanupFailed, error: err }
		}
	}
	return { results, cleanupFailed }
}

// A CLOB/BLOB/NCLOB value (an OUT/INOUT bind or a result column) returns as a driver Lob
// object that lives only as long as the connection: its data is fetched lazily over the same
// session, so it cannot be read once the connection is released (stream path) or handed back
// after COMMIT (transaction path). Materialize every Lob into a plain string (CLOB/NCLOB) or
// Buffer (BLOB) BEFORE the value is surfaced, so it stays usable after the connection is gone.
// Non-Lob values pass through untouched. The oracledb types declare Lob as an interface (not a
// runtime value), so it cannot be used with instanceof here; a Lob is the only value that
// carries a getData() reader - the same discriminator the driver itself keys on when
// materializing an OUT-LOB bound with a maxSize (see its outConverter).
//
// A Lob teardown (destroy()/'close') that fails leaks the descriptor and makes the session
// unpoolable: the caller must drop it. The failure is surfaced through materializeLob, and a
// symbol marks the thrown error so every materialization call site can tell a failed teardown
// apart from a plain read failure BEFORE mapping the error to a TDbError (which would drop the
// marker). When the read also failed, the read error stays the surfaced failure and only gets
// marked; the teardown error never replaces it.
const LOB_CLEANUP_FAILED = Symbol('ora lob cleanup failed')

const markLobCleanupFailed = (err: unknown): unknown => {
	if (err !== null && (typeof err === 'object' || typeof err === 'function')) {
		try { (err as Record<symbol, unknown>)[LOB_CLEANUP_FAILED] = true } catch { /* frozen error: marker lost, still surfaced as a plain read error */ }
	}
	return err
}

const isLobCleanupFailed = (err: unknown): boolean =>
	err !== null && (typeof err === 'object' || typeof err === 'function') &&
	(err as Record<symbol, unknown>)[LOB_CLEANUP_FAILED] === true

// The first error of a multi-value materialization is what the caller sees, but if ANY value in
// the batch failed its Lob teardown the descriptor leaked and the session is unpoolable: mark
// the surfaced (first) error so the caller drops the session even though a different error is
// what it reports.
const finalizeMaterializeError = (firstErr: unknown, anyCleanupFailed: boolean): unknown => {
	if (firstErr === undefined) return undefined
	return anyCleanupFailed ? markLobCleanupFailed(firstErr) : firstErr
}

export async function materializeLob(value: unknown, signal?: AbortSignal): Promise<unknown> {
	const lob = value as { getData?: unknown; destroy?: unknown; on?: unknown } | null
	if (value !== null && typeof value === 'object' && typeof lob?.getData === 'function') {
		// An abort during materialization must stop the read: skip getData() (no fresh
		// round-trip on a dead call) but still release the descriptor (destroy) so the
		// session is not returned to the pool with an open Lob. The remaining Lobs in the
		// row/batch are each destroyed the same way, but never read (finding #14).
		if (signal?.aborted) {
			// The abort wins over the read, but the descriptor must still be released
			// (destroy) before the session is handed back, or it leaks into the pool. A
			// FAILED teardown leaves the descriptor open and the session unpoolable: mark
			// the abort error (never swallow the close failure as a clean release), so the
			// caller drops the session instead of pooling it (finding #14). The marker
			// travels on the abort error, separate from the abort itself.
			try {
				await closeLob(lob)
			} catch {
				throw markLobCleanupFailed(abortError(signal.reason))
			}
			throw abortError(signal.reason)
		}
		let readErr: unknown
		let readFailed = false
		let result: string | Buffer | undefined
		try {
			// getData()/on()/destroy() must be invoked on the Lob itself: a detached method
			// has no receiver and a real Lob (a Duplex keyed on `this`) throws, so the read
			// never happens and the descriptor leaks.
			result = await (lob.getData as () => Promise<string | Buffer>).call(lob)
		} catch (err) {
			readErr = err
			readFailed = true
		}
		try {
			await closeLob(lob)
		} catch (err) {
			// A failed teardown leaves the descriptor open and the session unpoolable: surface it
			// so the caller drops the session. When the read also failed, the read error stays the
			// surfaced failure (only marked), never replaced by the teardown error.
			if (!readFailed) throw markLobCleanupFailed(err)
			readErr = markLobCleanupFailed(readErr)
		}
		if (readFailed) throw readErr
		return result
	}
	return value
}

// getData() reads a Lob but leaves its descriptor open; destroy() releases it and its
// server-side resources, and the teardown is asynchronous (the Lob is a Duplex). Methods are
// invoked on the Lob itself. The promise settles on the 'close' event (teardown succeeded) or
// on the 'error' event / a throwing destroy() (teardown failed): a failed release must reach
// the caller so the session is dropped, not be swallowed as a clean close that pools a session
// with a leaked descriptor. The 'error' listener is registered before destroy() so an error
// emitted during the teardown does not surface as an unhandled 'error' (which would crash the
// process).
async function closeLob(lob: { destroy?: unknown; on?: unknown } | null): Promise<void> {
	const destroy = lob?.destroy
	const on = lob?.on
	if (typeof destroy !== 'function' || typeof on !== 'function') return
	await new Promise<void>((resolve, reject) => {
		let settled = false
		const ok = (): void => { if (!settled) { settled = true; resolve() } }
		const fail = (err: unknown): void => { if (!settled) { settled = true; reject(err instanceof Error ? err : new Error(String(err))) } }
		try { (on as (event: string, listener: (err: unknown) => void) => unknown).call(lob, 'error', fail) } catch (err) { fail(err); return }
		try { (on as (event: string, listener: () => void) => unknown).call(lob, 'close', ok) } catch (err) { fail(err); return }
		try { (destroy as () => unknown).call(lob) } catch (err) { fail(err) }
	})
}

// Destroys every Lob reachable through a value WITHOUT reading it: getData() is its own
// network round-trip and must not run on a failing/dead call, but the descriptor must
// still be released before the session is pooled or dropped. Walks rows, row arrays and
// out-bind records (nested arrays included) - the same shapes materializeRows/materializeLobs
// consume. Returns true if ANY destroy failed: the session is then unpoolable, so the caller
// marks the original error and drops it (finding #4).
export async function destroyLobs(value: unknown): Promise<boolean> {
	let failed = false
	if (Array.isArray(value)) {
		for (const el of value) if (await destroyLobs(el)) failed = true
	} else if (value instanceof ArrayBuffer || ArrayBuffer.isView(value)) {
		// A Buffer/typed-array value (e.g. a RAW column) cannot contain a Lob: skip it instead
		// of walking every byte index with an await each, which on a large RAW delays the cleanup
		// past the release deadline and drops a healthy session (finding scan-0030 #1).
		return false
	} else if (value !== null && typeof value === 'object') {
		if (typeof (value as { getData?: unknown }).getData === 'function') {
			try { await closeLob(value as { destroy?: unknown; on?: unknown } | null) } catch { failed = true }
		} else {
			for (const key of Object.keys(value)) {
				if (await destroyLobs((value as Record<string, unknown>)[key])) failed = true
			}
		}
	}
	return failed
}

// Materializes every Lob column in a result row into a string/Buffer. With OUT_FORMAT_OBJECT
// the driver returns CLOB/BLOB/NCLOB columns as Lob objects whose data is fetched lazily over
// the connection, so a row handed to the caller after the connection is released (stream path)
// or after COMMIT (transaction path) would be unreadable. Keys are rebuilt via
// Object.fromEntries so a column literally named '__proto__' stays an own property instead of
// mutating Object.prototype. Lobs are read SEQUENTIALLY on the connection (not in a
// Promise.all): a single connection serializes its round-trips, and Promise.all short-circuits
// on the first failure, leaving the other Lobs still being read/destroyed while the caller
// closes the cursor or releases the connection. Every column is still processed (so every Lob
// is read AND destroyed) and the FIRST failure is rethrown afterwards.
export async function materializeRow(row: Record<string, unknown>, signal?: AbortSignal): Promise<Record<string, unknown>> {
	const entries: [string, unknown][] = []
	let firstErr: unknown
	let anyCleanupFailed = false
	for (const key of Object.keys(row)) {
		try {
			entries.push([key, await materializeLob(row[key], signal)])
		} catch (err) {
			if (firstErr === undefined) firstErr = err
			if (isLobCleanupFailed(err)) anyCleanupFailed = true
		}
	}
	const err = finalizeMaterializeError(firstErr, anyCleanupFailed)
	if (err !== undefined) throw err
	return Object.fromEntries(entries)
}

// Materializes every Lob in each row of a buffered result (a ResultSet read whole, or
// res.rows), preserving row order. Rows are processed sequentially for the same reason as
// materializeRow: no Lob operation is left in flight when the materialization returns.
export async function materializeRows(rows: Record<string, unknown>[], signal?: AbortSignal): Promise<Record<string, unknown>[]> {
	const out: Record<string, unknown>[] = []
	let firstErr: unknown
	let anyCleanupFailed = false
	for (const row of rows) {
		try {
			out.push(await materializeRow(row, signal))
		} catch (err) {
			if (firstErr === undefined) firstErr = err
			if (isLobCleanupFailed(err)) anyCleanupFailed = true
		}
	}
	const err = finalizeMaterializeError(firstErr, anyCleanupFailed)
	if (err !== undefined) throw err
	return out
}

// Materializes one OUT/INOUT value: a Lob is read+destroyed; an array (a DML
// `RETURNING ... INTO` returns its values in an array even for one row) is materialized element
// by element, preserving shape and order.
async function materializeOutValue(value: unknown, signal?: AbortSignal): Promise<unknown> {
	if (Array.isArray(value)) {
		const out: unknown[] = []
		let firstErr: unknown
		let anyCleanupFailed = false
		for (const el of value) {
			try {
				out.push(await materializeLob(el, signal))
			} catch (err) {
				if (firstErr === undefined) firstErr = err
				if (isLobCleanupFailed(err)) anyCleanupFailed = true
			}
		}
		const err = finalizeMaterializeError(firstErr, anyCleanupFailed)
		if (err !== undefined) throw err
		return out
	}
	return materializeLob(value, signal)
}

// An OUT/INOUT CLOB/BLOB/NCLOB bind returns a driver Lob object that lives only as long as
// the connection: its data is fetched lazily over the same session, so it cannot be read once
// the connection is released (stream path) or handed back after COMMIT (transaction path).
// Materialize every Lob in the out-binds into a plain string (CLOB/NCLOB) or Buffer (BLOB)
// BEFORE the result is surfaced and before COMMIT, so the value stays usable after the
// connection is gone. Non-Lob values pass through untouched (see materializeLob). Sequential
// like materializeRow, and arrays are materialized element-wise (RETURNING ... INTO returns
// arrays even for a single row).
export async function materializeLobs(outBinds: Record<string, unknown> | undefined, signal?: AbortSignal): Promise<Record<string, unknown> | undefined> {
	if (outBinds === undefined) return undefined
	// Object.fromEntries builds a fresh object from own key/value pairs, so a bind named
	// '__proto__' stays an own property instead of mutating Object.prototype (the old
	// `out[key] = value` assignment was a silent prototype write for that name).
	const entries: [string, unknown][] = []
	let firstErr: unknown
	let anyCleanupFailed = false
	for (const key of Object.keys(outBinds)) {
		try {
			entries.push([key, await materializeOutValue(outBinds[key], signal)])
		} catch (err) {
			if (firstErr === undefined) firstErr = err
			if (isLobCleanupFailed(err)) anyCleanupFailed = true
		}
	}
	const err = finalizeMaterializeError(firstErr, anyCleanupFailed)
	if (err !== undefined) throw err
	return Object.fromEntries(entries)
}

// Reads one ResultSet in bounded chunks (ORA_READ_CHUNK rows per getRows) and emits each
// row as it arrives, instead of materializing the whole set before the first event - a
// large implicit result set would otherwise exhaust memory or trip the first-event
// deadline while rows are already streaming in (review finding #26). setInFlight toggles
// the caller's operationInFlight flag around each getRows so an abort that lands between
// chunks (connection idle) does not issue a break(): break() on an idle session cancels it
// and poisons the pooled connection. A getRows() error propagates to the caller, which
// closes the cursor; emitRow returning false (consumer aborted) stops the fetch early.
const ORA_READ_CHUNK = 100

async function streamResultSet(
	rs: oracledb.ResultSet<Record<string, unknown>>,
	emitRow: (row: Record<string, unknown>) => boolean,
	setInFlight: (v: boolean) => void,
	shouldStop: () => boolean,
	signal?: AbortSignal,
): Promise<void> {
	for (;;) {
		setInFlight(true)
		let rows: Record<string, unknown>[]
		try {
			rows = await rs.getRows(ORA_READ_CHUNK)
		} finally {
			setInFlight(false)
		}
		if (rows.length === 0) return
		for (let i = 0; i < rows.length; i++) {
			const row = rows[i] as Record<string, unknown>
			// Materialize any LOB column before the row leaves this connection: a CLOB/BLOB
			// column arrives as a driver Lob whose data is fetched lazily over the session, so
			// it must be read into a string/Buffer while the connection is still held (see
			// materializeRow). A Lob read is its own network round-trip, so it is marked in
			// flight (an abort landing during getData() must break() the read), and the abort
			// state is re-checked before starting the read: a getRows() that settled after an
			// abort must not launch a fresh network read on a dead call.
			// An abort that already published finish() (shouldStop) or fired from a previous
			// row's handler (emitRow false) still leaves live Lob descriptors on this and the
			// remaining fetched rows: materializeRows with an aborted signal destroys every Lob
			// WITHOUT reading it (then rethrows the abort, marked if a teardown failed), so no
			// descriptor leaks into the released session (finding #14).
			if (shouldStop()) {
				if (signal?.aborted) await materializeRows(rows.slice(i), signal)
				return
			}
			setInFlight(true)
			let materialized: Record<string, unknown>
			try {
				materialized = await materializeRow(row, signal)
			} catch (err) {
				// A failed read (abort or a genuine Lob error) leaves the remaining fetched rows'
				// descriptors live: destroy them WITHOUT reading, then rethrow the original error
				// marked if any teardown failed so the session is dropped instead of pooled (finding #4).
				if (i + 1 < rows.length) {
					if (await destroyLobs(rows.slice(i + 1))) err = markLobCleanupFailed(err)
				}
				throw err
			} finally {
				setInFlight(false)
			}
			if (!emitRow(materialized)) {
				if (signal?.aborted) await materializeRows(rows.slice(i + 1), signal)
				return
			}
		}
	}
}

// :name stays :name for the driver, but only the bindings the SQL actually mentions are
// passed: the other adapters ignore extra parameters, and so must Oracle, or the driver
// answers NJS-098 on a bind that has no placeholder. A placeholder with no matching
// parameter is rejected here - otherwise Oracle would answer ORA-01008 from the server
// instead of a clear client-side "param not found" like pg and fb give.
// SQL_ATOM_ORA matches every non-code token (string literal, quoted identifier, line and
// block comment, q-quote). A global copy reduces a header to code tokens alone, so a
// comment before CREATE or between keywords, or a REFERENCING/OLD/NEW word inside a
// string or comment, cannot be mistaken for trigger header syntax.
const ORA_ATOM_ALL = new RegExp(SQL_ATOM_ORA.source, 'g')

// Correlation names a trigger's REFERENCING clause renames (OLD/NEW/PARENT [AS] name).
// Unquoted names are folded to upper case (Oracle folds unquoted identifiers), quoted names
// keep their exact case: buildQuery matches an unquoted :name placeholder by folding it, so a
// quoted "Foo" is never confused with an unquoted :foo bind. Scanned token by token on the
// header where strings, q-quotes and comments are masked but quoted identifiers are kept
// whole: a quoted correlation name (REFERENCING NEW AS "new value") is one token, and a quoted
// trigger/table name containing REFERENCING is skipped instead of faking the clause. The clause
// ends at the first FOR/WHEN/BEGIN/DECLARE/CALL/COMPOUND keyword. Exported for its unit test.
export function oracleReferencingNames(header: string): { quoted: string[]; unquoted: string[] } {
	const quoted: string[] = []
	const unquoted: string[] = []
	// Oracle unquoted identifiers may contain '$' and '#' after the first letter; the \w
	// shorthand stops at both and would read the name short.
	const ident = /^[A-Za-z_][A-Za-z0-9_$#]*/
	// The REFERENCING clause always precedes FOR EACH ROW, so the search for REFERENCING
	// must NOT stop on FOR: a compound trigger opens its event list with FOR (FOR INSERT OR
	// UPDATE ON t) BEFORE the REFERENCING clause, and stopping there would miss the renaming
	// and leave the renamed correlation names bound as bind parameters (finding #15). FOR only
	// ends the clause once REFERENCING was already found - the name-scan loop below stops on
	// FOR EACH ROW. The other body-start keywords (WHEN, BEGIN, DECLARE, CALL, COMPOUND)
	// always come after REFERENCING, so they end the search.
	const searchStop = new Set(['WHEN', 'BEGIN', 'DECLARE', 'CALL', 'COMPOUND'])
	// Ends the REFERENCING clause while scanning its correlation names: FOR EACH ROW comes
	// right after REFERENCING in a non-compound row trigger, and the rest are the trigger
	// body / compound-trigger keywords.
	const clauseEnd = new Set(['FOR', 'WHEN', 'BEGIN', 'DECLARE', 'CALL', 'COMPOUND'])
	const stop = (): { quoted: string[]; unquoted: string[] } => ({ quoted, unquoted })
	// Index of the closing quote of a quoted identifier opened at `from`. A doubled ""
	// inside the identifier is an escaped quote, not the end - skipping it keeps
	// OLD AS "A""B" as ONE name instead of splitting it into 'A' + an unterminated ""B".
	const quotedEnd = (s: string, from: number): number => {
		for (let j = from; j < s.length; j++) {
			if (s[j] === '"') {
				if (s[j + 1] === '"') { j++; continue }
				return j
			}
		}
		return -1
	}
	let i = 0
	// Find the REFERENCING keyword, scanning token by token: an unanchored
	// /\bREFERENCING\b/ would match inside a quoted identifier that merely contains the
	// word (a table "tbl REFERENCING NEW AS fake"), faking the clause and swallowing its
	// contents as correlation names. Quoted identifiers are skipped whole.
	let found = false
	while (i < header.length) {
		if (header[i] === '"') {
			const end = quotedEnd(header, i + 1)
			i = end < 0 ? header.length : end + 1
			continue
		}
		const kw = ident.exec(header.slice(i))
		if (!kw) { i++; continue }
		const upper = kw[0].toUpperCase()
		if (upper === 'REFERENCING') { i += kw[0].length; found = true; break }
		if (searchStop.has(upper)) return stop()
		i += kw[0].length
	}
	if (!found) return stop()
	for (;;) {
		while (i < header.length && /\s/.test(header.charAt(i))) i++
		if (i >= header.length) return stop()
		if (header[i] === '"') {
			const end = quotedEnd(header, i + 1)
			i = end < 0 ? header.length : end + 1
			continue
		}
		// Anchored at the slice start: an unanchored exec would match a word later in the
		// slice and w.index would be non-zero, so `i += w[0].length` would skip past the
		// intervening punctuation and corrupt the token position.
		const w = ident.exec(header.slice(i))
		if (!w) { i++; continue }
		const upper = w[0].toUpperCase()
		i += w[0].length
		if (upper !== 'OLD' && upper !== 'NEW' && upper !== 'PARENT') {
			if (clauseEnd.has(upper)) return stop()
			continue
		}
		// Optional AS, then the correlation name - a quoted identifier or a plain word.
		let j = i
		while (j < header.length && /\s/.test(header.charAt(j))) j++
		if (header.slice(j, j + 2).toUpperCase() === 'AS' && !/[\w$#]/.test(header[j + 2] ?? '')) {
			j += 2
			while (j < header.length && /\s/.test(header.charAt(j))) j++
		}
		if (header[j] === '"') {
			const end = quotedEnd(header, j + 1)
			if (end < 0) return stop()
			// A quoted identifier decodes doubled quotes (\"A\"\"B\" -> A\"B); the bind name
			// side does the same decode, so the two must agree or the correlation name never
			// matches its :\"A\"\"B\" placeholder and the reference is wrongly bound (ORA-01008).
			quoted.push(header.slice(j + 1, end).replace(/""/g, '"'))
			i = end + 1
			continue
		}
		const nm = ident.exec(header.slice(j))
		if (!nm) return stop()
		unquoted.push(nm[0].toUpperCase())
		i = j + nm[0].length
	}
}

export function buildQuery(query: string, params: TDbParam[]): { sql: string; binds: Record<string, OraBindValue> } {
	// A quoted :"Name" is case-sensitive (Oracle keeps its exact case and treats :"Foo" and
	// :"foo" as distinct variables); an unquoted :name folds to upper. Track the two kinds
	// separately - quoted names by exact spelling, unquoted names by both their raw spelling
	// (the bind key must match the SQL text) and their folded upper form - so :foo and :"foo"
	// stay distinct and each is resolved by its own rule.
	const usedQuoted = new Set<string>()        // exact, case-preserved names
	const usedUnquoted = new Set<string>()      // raw, case-preserved names (bind keys)
	const usedUnquotedUpper = new Set<string>() // upper-cased names
	// SQL_ATOM_ORA additionally treats q'[...]' alternative quoting as one string, so a
	// :name inside it is plain text. :new/:old are trigger correlation names, but only
	// inside a CREATE [OR REPLACE] [EDITIONABLE|NONEDITIONABLE] TRIGGER, and without
	// regard to case (:NEW, :Old, ...). A REFERENCING clause renames them (REFERENCING
	// NEW AS n OLD AS o, AS optional) and those custom names are correlation names too.
	// Outside a trigger they are ordinary bind names, so UPDATE ... WHERE ver = :old must
	// still bind instead of being silently skipped (the server would answer ORA-01008).
	// The header is recognized on the masked text, not the raw SQL: a comment or string
	// literal must not be able to fake (or hide) the CREATE ... TRIGGER / REFERENCING.
	// Quoted identifiers are kept whole (not masked): a quoted correlation name in
	// REFERENCING (NEW AS "new value") must survive to be collected, and the tokenizer
	// skips quoted identifiers so a quoted trigger/table name containing REFERENCING
	// cannot fake the clause either.
	const header = query.replace(ORA_ATOM_ALL, (m) => (m[0] === '"' ? m : ' '.repeat(m.length)))
	const isTrigger = /^\s*CREATE\s+(?:OR\s+REPLACE\s+)?(?:EDITIONABLE\s+|NONEDITIONABLE\s+)?TRIGGER\b/i.test(header)
	// One set for all correlation names: quoted tokens are stored case-preserved, unquoted
	// tokens folded to upper (Oracle folds unquoted identifiers). A single set is what makes
	// REFERENCING NEW AS "FOO" match an unquoted :foo (folded to FOO), while a quoted "Foo"
	// stays a distinct value only :"Foo" can reach.
	// NEW/OLD are the standard trigger correlation names; PARENT is the implicit name of
	// the parent row in a nested-table trigger (no REFERENCING PARENT AS ... clause).
	const correlationNames = new Set<string>(['NEW', 'OLD', 'PARENT'])
	if (isTrigger) {
		const ref = oracleReferencingNames(header)
		for (const name of ref.quoted) correlationNames.add(name)
		for (const name of ref.unquoted) correlationNames.add(name.toUpperCase())
	}
	const sql = mapPlaceholders(query, (raw) => {
		// A quoted bind name (:"name") keeps its exact case; an unquoted :name folds to
		// upper case (Oracle folds unquoted identifiers). A correlation reference is left
		// verbatim and not bound: quoted names match case-preserved, unquoted names after
		// folding - so "new value" is never confused with an unquoted :NEW.
		const quoted = raw.charCodeAt(0) === 0x22
		const name = quoted ? raw.slice(1, -1).replace(/""/g, '"') : raw
		// Quoted :"name" matches only quoted correlation names (case-preserved); an
		// unquoted :name folds to upper and matches only unquoted correlation names - a
		// quoted "Foo" is never hit by an unquoted :Foo, which Oracle reads as FOO.
		const isCorrelation = isTrigger && correlationNames.has(quoted ? name : name.toUpperCase())
		if (!isCorrelation) {
			if (quoted) usedQuoted.add(name)
			else { usedUnquoted.add(name); usedUnquotedUpper.add(name.toUpperCase()) }
		}
		return `:${raw}`
	}, undefined, SQL_ATOM_ORA, true)
	// One identity per placeholder: a quoted :"name" is the exact decoded name, an unquoted
	// :name folds to upper (Oracle folds unquoted names). So :foo and :"FOO" are the SAME
	// variable and must resolve to one param/bind, while :"foo" stays a distinct variable.
	// A param serves an unquoted name folded to `upper` when its own name folds to `upper`,
	// UNLESS it exactly matches a DIFFERENT quoted variable (then that quoted placeholder owns
	// it and it does not double as the unquoted binding).
	const servesUnquoted = (p: TDbParam, upper: string): boolean => {
		if (p.name.toUpperCase() !== upper) return false
		return !usedQuoted.has(p.name) || p.name === upper
	}
	for (const name of usedQuoted) {
		// A quoted name that is also an unquoted upper form (:\"FOO\" + :foo) is the SAME variable:
		// it is served by any param whose name folds to it, not only an exact match (oracledb sends
		// the folded name and :\"FOO\" matches it). Exact match stays the only path when the quoted
		// name is not an unquoted variable (:\"foo\"), which the folded name never reaches.
		const served = params.some((p) => p.name === name || (usedUnquotedUpper.has(name) && servesUnquoted(p, name)))
		if (!served) throw new Error(`ora: param not found: ${name}`)
	}
	for (const name of usedUnquoted) {
		if (!params.some((p) => servesUnquoted(p, name.toUpperCase()))) throw new Error(`ora: param not found: ${name}`)
	}
	// Oracle folds unquoted bind names, so two params serving the same used variable (:v vs
	// :V, or :foo + :"FOO") would silently overwrite each other's bind - reject the conflict
	// up front. A quoted :"foo" is a distinct variable, so a param exactly matching it is
	// spoken for by that placeholder and is not a duplicate of an unquoted param that merely
	// folds the same way (:foo + :"foo" with FOO + foo: FOO binds :foo, foo binds :"foo").
	// Only params the SQL actually uses can collide: unused params are ignored (README:215).
	const seen = new Set<string>()
	for (const p of params) {
		const upper = p.name.toUpperCase()
		if (!usedUnquotedUpper.has(upper)) continue
		if (!servesUnquoted(p, upper)) continue
		if (seen.has(upper)) throw new Error(`ora: duplicate param (case-insensitive): ${p.name}`)
		seen.add(upper)
	}
	// A quoted :"Name" resolves by exact spelling, so two params with the SAME exact name
	// would overwrite each other's bind (the loop writes one key and the last value wins) -
	// reject it up front. Separate from the unquoted check above (quoted names are
	// case-sensitive, :\"Name\" vs :\"name\") except when the quoted name itself is a folded
	// unquoted name (:foo + :\"FOO\"), where the unquoted check above already covers it.
	const seenQuoted = new Set<string>()
	for (const p of params) {
		if (!usedQuoted.has(p.name)) continue
		if (seenQuoted.has(p.name)) throw new Error(`ora: duplicate param (quoted): ${p.name}`)
		seenQuoted.add(p.name)
	}
	// A bind name of "__proto__" (a legal Oracle identifier) must not walk into
	// Object.prototype: on a plain object binds['__proto__'] = v mutates the prototype (or is a
	// silent no-op for null/undefined) instead of creating an own bind entry. A null-prototype
	// object makes every name an own property.
	const binds: Record<string, OraBindValue> = Object.create(null) as Record<string, OraBindValue>
	// Oracle folds unquoted bind names to upper, so two raw spellings of one variable
	// (:foo and :FOO) must produce ONE bind entry: the driver normalizes both keys to the
	// same name, and sending both hands one logical bind to the driver twice, which it may
	// reject (finding #15). The first raw spelling encountered serves as the key (the driver
	// folds it anyway); later spellings of the same folded name are skipped. Separate entries
	// remain only for genuinely distinct names (a quoted :"foo" vs the folded :foo).
	const boundUnquoted = new Set<string>()
	for (const p of params) {
		// Bind every spelling the query uses. A quoted :"Q" that folds to the same name as an
		// unquoted placeholder is already reached by that unquoted key (the driver folds both
		// to one name), so the quoted key is skipped - sending both would let the driver
		// collapse them and one value silently win. A quoted :"Name" otherwise needs its
		// quoted key (a stripped key folds to upper and raises NJS-097). A param that exactly
		// matches a quoted name is spoken for by that placeholder and must not also bind the
		// case-insensitive unquoted spelling - unless the quoted name IS the same variable
		// (:\"FOO\" and :foo share FOO), in which case the unquoted key is the single bind.
		for (const usedName of usedQuoted) {
			if (p.name !== usedName) continue
			if (usedUnquotedUpper.has(usedName)) continue
			binds[`"${usedName.replace(/"/g, '""')}"`] = oraBind(p)
		}
		for (const usedName of usedUnquoted) {
			if (p.name.toUpperCase() !== usedName.toUpperCase()) continue
			if (usedQuoted.has(p.name) && p.name !== usedName.toUpperCase()) continue
			const upper = usedName.toUpperCase()
			if (boundUnquoted.has(upper)) continue
			boundUnquoted.add(upper)
			binds[usedName] = oraBind(p)
		}
	}
	return { sql, binds }
}

// Whether the statement returns rows (SELECT / WITH), ignoring any leading whitespace and
// comments (/* hint */, -- comment). queryStream() only runs a query that returns rows;
// DML and PL/SQL go through execute(), which discards rows - a SELECT hidden behind a
// leading comment used to be misrouted there and return an empty result silently.
export function isRowQuery(sql: string): boolean {
	let i = 0
	const n = sql.length
	// Skips whitespace and SQL comments (both /* block */ and -- line). An unterminated
	// comment swallows the rest of the text, which cannot start a row query.
	const skipWsAndComments = (): void => {
		for (;;) {
			while (i < n && /\s/.test(sql.charAt(i))) i++
			if (sql.startsWith('--', i)) {
				// A line comment ends at the first CR or LF; checking only LF would let a
				// CR-separated comment cover the next SELECT and misclassify the query.
				let nl = sql.indexOf('\n', i)
				const cr = sql.indexOf('\r', i)
				if (cr >= 0 && (nl < 0 || cr < nl)) nl = cr
				if (nl < 0) { i = n; return }
				i = nl + 1
				continue
			}
			if (sql.startsWith('/*', i)) {
				const end = sql.indexOf('*/', i + 2)
				if (end < 0) { i = n; return }
				i = end + 2
				continue
			}
			break
		}
	}
	// A parenthesised subquery - (SELECT ...) or (WITH ...) - still returns rows; skip
	// the leading parens (and any whitespace/comments between them) before deciding, or
	// it is misrouted to execute() and the rows are discarded.
	for (;;) {
		skipWsAndComments()
		if (i < n && sql.charAt(i) === '(') { i++; continue }
		break
	}
	return /^(select|with)\b/i.test(sql.slice(i))
}

// A statement that would end the managed transaction or implicitly commit it. Oracle
// implicitly commits around DDL and on COMMIT, so a callback that runs one through exec()
// would commit work that the adapter then tries to roll back - the reported error would no
// longer match what the server did. Matched on the leading keyword only (a keyword inside a
// string or comment is never the leading token), on the rewritten text. ROLLBACK TO
// [SAVEPOINT] keeps the transaction open and is allowed; ALTER SESSION/SYSTEM are session
// or system commands, not DDL, so they do not implicitly commit and stay allowed.
// Whitespace AND comments are skipped both before the first keyword and BETWEEN tokens: a
// comment between keywords must not change the verdict - ROLLBACK /* why */ TO sp is still a
// ROLLBACK TO (allowed), and ALTER /* why */ SESSION is still ALTER SESSION (not DDL).
// LIMIT (the managed-transaction contract): only the LEADING keyword is inspected. A
// COMMIT/full ROLLBACK/DDL hidden inside a PL/SQL block (BEGIN ... COMMIT; ... END;) or
// inside a called procedure is NOT detected - this guarantee covers only the SQL the adapter
// executes itself, not code the server runs on its behalf. The contract that forbids such
// statements is already documented on TDbTxExec in src/db/types.ts. Exported for its unit test.
export function txTerminatingKeyword(sql: string): string | undefined {
	let i = 0
	const n = sql.length
	// Skips whitespace and SQL comments (both /* block */ and -- line), before the first
	// keyword AND between tokens (see the ROLLBACK TO / ALTER SESSION comment above). An
	// unterminated comment swallows the rest of the text, so nothing after it can be a keyword.
	const skip = (): void => {
		for (;;) {
			while (i < n && /\s/.test(sql.charAt(i))) i++
			if (sql.startsWith('--', i)) {
				// A line comment ends at the first CR or LF; checking only LF would let a
				// CR-separated comment cover the next token and misclassify the statement.
				let nl = sql.indexOf('\n', i)
				const cr = sql.indexOf('\r', i)
				if (cr >= 0 && (nl < 0 || cr < nl)) nl = cr
				if (nl < 0) { i = n; return }
				i = nl + 1
				continue
			}
			if (sql.startsWith('/*', i)) {
				const end = sql.indexOf('*/', i + 2)
				if (end < 0) { i = n; return }
				i = end + 2
				continue
			}
			break
		}
	}
	// Reads the next keyword (a maximal run of identifier characters), skipping whitespace and
	// comments first. Returns '' when the next non-skipped text is not a word, so a keyword
	// fragment like `CREATE` in `CREATEX` is one word and never matches.
	const nextWord = (): string => {
		skip()
		const m = /^[A-Za-z][A-Za-z0-9_$#]*/.exec(sql.slice(i))
		if (m === null) return ''
		i += m[0].length
		return m[0]
	}
	const first = nextWord()
	const firstUpper = first.toUpperCase()
	if (firstUpper === 'COMMIT') return 'COMMIT'
	if (firstUpper === 'ROLLBACK') {
		// ROLLBACK [ WORK | TRANSACTION ] TO [ SAVEPOINT ] keeps the transaction open -
		// not a terminating statement; only a bare ROLLBACK (full rollback) is.
		const second = nextWord().toUpperCase()
		if (second === 'TO') return undefined
		if (second === 'WORK' || second === 'TRANSACTION') {
			if (nextWord().toUpperCase() === 'TO') return undefined
		}
		return 'ROLLBACK'
	}
	if (firstUpper === 'ALTER') {
		// ALTER SESSION/SYSTEM are session or system commands, not DDL, and stay
		// allowed - except ALTER SESSION ENABLE|DISABLE RESUMABLE, which implicitly
		// commits the transaction and must be rejected like any other terminating
		// statement (finding #15). The token after ENABLE/DISABLE must be RESUMABLE:
		// ENABLE COMMIT IN PROCEDURE / ENABLE PARALLEL DML etc. do not commit and
		// stay allowed.
		const second = nextWord().toUpperCase()
		if (second === 'SESSION') {
			const third = nextWord().toUpperCase()
			if (third === 'ENABLE' || third === 'DISABLE') {
				if (nextWord().toUpperCase() === 'RESUMABLE') return 'ALTER SESSION'
			}
			return undefined
		}
		if (second === 'SYSTEM') return undefined
		return 'ALTER'
	}
	// ASSOCIATE STATISTICS / DISASSOCIATE STATISTICS are two-word DDL that implicitly
	// commit; the leading keyword alone is not in the single-keyword DDL set, so match the
	// pair explicitly (the second keyword must be STATISTICS for it to be that DDL, not an
	// unrelated ASSOCIATE/DISASSOCIATE statement).
	if (firstUpper === 'ASSOCIATE' || firstUpper === 'DISASSOCIATE') {
		if (nextWord().toUpperCase() === 'STATISTICS') return `${firstUpper} STATISTICS`
		return undefined
	}
	const ddl = new Set(['CREATE', 'DROP', 'TRUNCATE', 'RENAME', 'GRANT', 'REVOKE', 'COMMENT', 'ANALYZE', 'AUDIT', 'NOAUDIT', 'FLASHBACK', 'PURGE'])
	if (ddl.has(firstUpper)) return firstUpper
	return undefined
}

// Easy Connect syntax is host:port/service, so an unbracketed IPv6 literal makes the
// host:port split ambiguous (`2001:db8::1:1521`). An IPv6 literal (contains ':') must be
// wrapped in brackets; a host already bracketed keeps its own pair instead of gaining a
// second one. Hostnames and IPv4 literals (no ':') are left verbatim.
function easyConnectHost(host: string): string {
	if (host.includes(':')) {
		return host.startsWith('[') && host.endsWith(']') ? host : `[${host}]`
	}
	return host
}

export class OraAdapter implements IDbAdapterInternal {
	constructor(private readonly p: TConnOra) {
		assertTimeoutMs('ora: connectTimeout', p.connectTimeout)
		assertOraPool(p)
	}

	versionQuery(): string { return 'SELECT banner AS ver FROM v$version WHERE rownum = 1' }
	// v$version is hidden from users without SELECT_CATALOG_ROLE; this view is public.
	versionFallbackQuery(): string { return 'SELECT version AS ver FROM PRODUCT_COMPONENT_VERSION WHERE rownum = 1' }
	pingQuery(): string { return 'SELECT 1 AS p FROM dual' }

	private _connParams(): {
		connectString: string
		user: string
		password: string
		privilege?: number
	} {
		const privilegeMap: Record<string, number> = {
			SYSDBA:    oracledb.SYSDBA,
			SYSOPER:   oracledb.SYSOPER,
			SYSASM:    oracledb.SYSASM,
			SYSBACKUP: oracledb.SYSBACKUP,
			SYSDG:     oracledb.SYSDG,
			SYSKM:     oracledb.SYSKM,
			SYSRAC:    oracledb.SYSRAC,
		}
		// connectTimeout bounds the PHYSICAL connection establishment, not the pool
		// slot wait, so it belongs on the Oracle Net connect string (Easy Connect Plus
		// `?connect_timeout=<seconds>`), not as a top-level createPool property: oracledb
		// ignores an unknown top-level connectTimeout, which left a stuck physical
		// connect unbounded (finding #16). 0 means "omit" (driver default).
		const connectString = `${easyConnectHost(this.p.host)}:${this.p.port ?? 1521}/${this.p.service}`
		const connectTimeoutSec = this.p.connectTimeout ? Math.ceil(this.p.connectTimeout / 1000) : undefined
		return {
			connectString: connectTimeoutSec !== undefined ? `${connectString}?connect_timeout=${connectTimeoutSec}` : connectString,
			user:      this.p.user,
			password:  this.p.password,
			...(this.p.privilege && { privilege: privilegeMap[this.p.privilege] }),
		}
	}

	private _pool?: Promise<oracledb.Pool>
	private pool(): Promise<oracledb.Pool> {
		if (!this._pool) {
			const creating = (async () => {
				// Privileged connections (SYSDBA & co) are only supported by the pool in
				// Thin mode; a Thick-mode pool silently drops the privilege. Fail loudly
				// instead of handing back a connection that is not actually privileged.
				if (this.p.privilege && !oracledb.thin) {
					throw new Error('ora: privileged connections need Thin mode; a Thick-mode pool cannot be privileged')
				}
				return oracledb.createPool({
					...this._connParams(),
					poolMin:       this.p.poolMin ?? 0,
					poolMax:       this.p.poolMax ?? 4,
					poolIncrement: this.p.poolIncrement ?? 1,
					...(this.p.queueTimeout !== undefined ? { queueTimeout: this.p.queueTimeout } : {}),
				})
			})()
			this._pool = creating
			// A transient createPool failure (network down, misconfiguration, the
			// Thick-mode check above) must not be cached forever: clear the promise so
			// the next call retries instead of replaying the same stale rejection until
			// close(). Mirrors DbConnection._adapter's non-caching failure. Only clear it
			// while the field still points at this attempt: a close() during the
			// createPool's flight resets the field and a new pool may be created since, so
			// clearing then would drop the new pool's reference and leak it.
			creating.then(
				() => {},
				() => {
					if (this._pool === creating) this._pool = undefined
				},
			)
		}
		return this._pool
	}

	async close(): Promise<void> {
		// The pool is created lazily behind a promise; close() must wait for an in-flight
		// createPool rather than leaving the eventual pool to leak, and reset the field so
		// a later call creates a fresh one.
		const inFlight = this._pool
		this._pool = undefined
		if (inFlight) {
			try { await (await inFlight).close(0) } catch {}
		}
	}

	async execStream(query: string, params: TDbParam[], callback: (event: TDbStreamEvent) => void, signal?: AbortSignal, onCommitting?: () => void): Promise<void> {
		// Rewrite and validate the query before touching the pool: a "param not found" (or
		// any other build error) must never hold a pool slot, matching fb validating before
		// its attach. Like pg and fb, a build failure ends the call with a finish event
		// rather than a rejection.
		let sql: string
		let binds: Record<string, OraBindValue>
		try {
			({ sql, binds } = buildQuery(query, params))
		} catch (err) {
			try { callback({ kind: 'finish', error: toDbError(err, 'query') }) } catch { /* the consumer's finish handler threw */ }
			return
		}
		const rowQuery = isRowQuery(sql)
		let conn: oracledb.Connection
		// A caller that aborted before the pool connect must not occupy a slot at all.
		if (signal?.aborted) {
			try { callback({ kind: 'finish', error: abortError(signal.reason) }) } catch { /* the consumer's finish handler threw */ }
			return
		}
		// Race the slot wait against the signal: a connection that arrives after the
		// deadline is returned to the pool (close()) without running SQL, mirroring the
		// pg adapter's late-connect handling.
		const connectP = (async () => (await this.pool()).getConnection())()
		try {
			conn = await awaitWithSignal(connectP, signal)
		} catch (err) {
			if (signal?.aborted) {
				void connectP.then((c) => c.close()).catch(() => {})
				try { callback({ kind: 'finish', error: abortError(signal.reason) }) } catch { /* the consumer's finish handler threw */ }
				return
			}
			try { callback({ kind: 'finish', error: toDbError(err, 'connect') }) } catch { /* the consumer's finish handler threw */ }
			return
		}
		// break() interrupts the statement on the server; close() must wait for it, or the
		// driver answers NJS-032 and the connection never returns to the pool. The interrupt
		// promise is remembered here so the finally can await it before closing.
		let interrupt: Promise<void> | undefined
		let stream: oracledb.QueryStream<Record<string, unknown>> | undefined
		let streamClosed: Promise<void> | undefined
		let dmlDone: Promise<void> | undefined
		// The Lob read currently in flight (getData is its own round-trip on the connection,
		// separate from the stream's fetch). Tracked apart from the stream so an abort can
		// break() it and the finally can wait for it before close() (finding #16).
		let activeRead: Promise<unknown> | undefined
		// Cursors the DML handler could not close before it finished (an abort or error stopped
		// the stream mid-cursor). Collected by the inner finally WITHOUT awaiting: a stuck
		// close() must not delay finish() (which publishes the original error) nor the release.
		// The outer finally closes them with a bounded wait, the same guarantee streamClosed and
		// dmlDone already provide.
		let leftoverCursors: oracledb.ResultSet<Record<string, unknown>>[] = []
		// True while a driver operation (execute, a result-set fetch, or COMMIT) is in flight on
		// this connection. break() only interrupts an operation that is actually running; issuing
		// it on an idle connection leaves the session cancelled and its next statement answering
		// ORA-01013 (the same rule execTxDynamic's operationsInFlight follows). Set around each
		// driver call, cleared once its rows are read / it settles, so an abort from a consumer
		// callback between operations does not poison the pooled session.
		let operationInFlight = false
		// True once COMMIT is about to be sent / has been sent but not yet acknowledged: an abort
		// from here on has an ambiguous outcome, so onAbort reports COMMIT_ABORTED instead of a
		// plain ABORTED (which a caller might retry).
		let committing = false
		// Set when the COMMIT outcome is ambiguous (the server may or may not have applied the
		// block): the session must be dropped, not returned to the pool. The commit error path
		// sets it regardless of whether an abort already published finish(), and the outer
		// finally reads it to release the connection exactly once.
		let dropped = false
		try {
			await new Promise<void>((resolve) => {
				let done = false
				let disposeAbort: (() => void) | undefined
				const finish = (error?: TDbError): void => {
				if (done) return
				done = true
				disposeAbort?.()
					// A throw from the consumer's finish handler must not skip resolve()
					// (the stream contract is one finish + one resolve) nor reach the driver.
					try { callback({ kind: 'finish', error }) } catch { /* the consumer's finish handler threw */ }
					resolve()
				}
				// break() interrupts the statement running on the server, whether it is a
				// query being streamed or a long DML/PL-SQL call; the stream (if any) is
				// destroyed in case the server does not answer even that. The DML branch used
				// to skip this, so a slow UPDATE/PL-SQL block kept its connection past the
				// abort until it finished on its own.
				const onAbort = (): void => {
					// A row-query stream is cancelled with destroy(), which interrupts the statement's
					// fetch without breaking the pooled session. break() is only for the DML/PL-SQL path
					// (no stream to destroy) and only while a statement is actually running: an abort from
					// a schema/row/rowsAffected handler lands after the rows are read and before COMMIT is
					// sent, when the connection is idle, and a break() then would leave the pooled session
					// cancelled for its next statement. The flag spans the whole stream lifetime (including
					// between chunks), so the stream path must never break() - a handler aborting synchronously
					// between chunks would poison the idle session (ORA-01013 on its next statement).
					if (stream) {
						stream.destroy()
						// destroy() interrupts the fetch but NOT a Lob read (getData is its own
						// round-trip on the connection): break() the active read too, and drop the
						// session - break() cancels it, so it can never return to the pool cleanly.
						if (activeRead !== undefined) {
							if (interrupt === undefined) interrupt = conn.break().catch(() => {})
							dropped = true
						}
					} else if (operationInFlight) interrupt = conn.break().catch(() => {})
					// After COMMIT is sent the outcome is ambiguous (the server may already have applied
					// the block), so an abort from here on reports COMMIT_ABORTED, not a plain ABORTED a
					// caller might retry.
					finish(committing ? commitAbortedError(signal?.reason) : abortError(signal?.reason))
					}
				// getConnection() may have resolved after the deadline already fired (the
				// listener above was never registered in time). Nothing is executing on this
				// connection yet, so there is nothing to break - finish without break(); the
				// finally below closes the connection back to the pool. break() on an idle
				// connection leaves the session cancelled and its next statement answering
				// ORA-01013 (same rule as execTxDynamic's early-abort branch).
				if (signal?.aborted) {
					finish(abortError(signal?.reason))
					return
				}
				if (signal) disposeAbort = addAbortListener(signal, onAbort)

				// queryStream only runs a query that returns rows; DML and PL/SQL have to go
				// through execute(). execStream is not a transaction, but the block's work is
				// committed explicitly (NOT autoCommit) only after its rows are read - see below.
				if (!rowQuery) {
					// resultSet:true makes res.implicitResults an array of ResultSets - one per
					// DBMS_SQL.RETURN_RESULT - each carrying its own metadata; a plain DML is
					// unaffected and still reports rowsAffected. The handler is remembered as
					// dmlDone so the finally below can wait for its in-flight fetch before
					// close() (see the finally comment). autoCommit is OFF: the block's changes
					// are committed only after every result set is read, so a read that hangs
					// or fails leaves nothing applied and a retry is safe (review finding #6).
					operationInFlight = true
					dmlDone = conn.execute<Record<string, unknown>>(sql, binds, { autoCommit: false, outFormat: oracledb.OUT_FORMAT_OBJECT, resultSet: true })
						.then(async (res) => {
							// Cursors closed in the streaming path are recorded here so the
							// post-finish safety-net finally does not close() them again: an
							// already-closed ResultSet still issues a round-trip on the pooled
							// connection, and a close() landing between finish() (which resolves
							// db.exec) and the connection's return makes pool.close(0) hang.
							const closedCursors = new Set<oracledb.ResultSet<Record<string, unknown>>>()
							try {
								// execute() has settled; the result-set fetches below are each
								// guarded individually by operationInFlight (streamResultSet toggles
								// it per chunk), so an abort between chunks lands on an idle
								// connection and does not poison the pooled session.
								// If the abort finished the stream while execute() was still in
								// flight, nothing may be emitted after the terminal finish - but the
								// finally below must still close whatever cursors came back, AND the
								// OUT/INOUT Lobs execute() already returned must still be released
								// (destroy, no read) or their descriptors leak into the pool
								// (finding #14). materializeLobs with an aborted signal destroys
								// every Lob without getData() and throws the abort (marked if a
								// teardown failed, so the catch below drops the session).
								// Materialize any OUT/INOUT LOB while the connection is still marked in
								// flight (a Lob read is its own round-trip, so an abort landing during it
								// must break() the read): the driver returns CLOB/BLOB out-binds as Lob
								// objects whose data is only readable while the connection is held. Convert
								// to string/Buffer before the result is surfaced below and before COMMIT, or
								// the value is unusable after the connection is released.
								const outBinds = await materializeLobs(res.outBinds, signal)
								// An abort can land during the Lob read above (the connection was in
								// flight, so onAbort break()s it): nothing may be emitted after the
								// terminal finish.
								if (done) return
								operationInFlight = false
								// The block's own result (affected count and out-parameters)
								// comes BEFORE the implicit sets: exec() attaches outParams to
								// the current result, and if they fired after the sets they would
								// stick to the last implicit one instead of the block itself.
								const emitOwn = (): void => {
									// An abort from the schema handler publishes the finish synchronously; the
									// count/outParams must not follow a finish that was already delivered.
									callback({ kind: 'schema', schema: [] })
									if (done) return
									if (typeof res.rowsAffected === 'number') callback({ kind: 'rowsAffected', count: res.rowsAffected })
									if (done) return
									if (outBinds) callback({ kind: 'outParams', params: outBinds })
								}
								// Emits one row and reports whether to keep going: false once the
								// consumer aborted mid-stream (its handler called abort() or threw),
								// so streamResultSet stops fetching instead of draining a cancelled set.
								const emitRow = (row: Record<string, unknown>): boolean => {
									// Check before delivering too: an abort during getRows() already
									// published finish; a late non-empty chunk must not push another row.
									if (done) return false
									callback({ kind: 'row', row })
									return !done
								}
								const setInFlight = (v: boolean): void => { operationInFlight = v }
								if (res.resultSet) {
									// isRowQuery misjudged a SELECT: the primary result is an
									// unread cursor. Stream its schema and rows in chunks
									// (finding #26) instead of buffering the whole set before
									// the first event.
									callback({ kind: 'schema', schema: toSchema(res.resultSet.metaData as unknown as OraMetadata[]) })
									if (!done) await streamResultSet(res.resultSet, emitRow, setInFlight, () => done, signal)
									// Close the primary cursor before commit (finding #26): a cursor
									// still open when the caller's close() drains the pool races
									// pool.close() and hangs it, so it must not be left to the
									// post-finish finally.
									if (!done) {
										try {
											await res.resultSet.close()
											closedCursors.add(res.resultSet)
										} catch (err) {
											// A cursor that cannot be closed must not be committed over:
											// COMMIT would report success with the cursor still open and
											// hang pool.close() later. Report the failure and let the
											// finally below retry the close as best-effort cleanup.
											finish(toDbError(err, 'query'))
											return
										}
									}
								} else {
									// A PL/SQL block with DBMS_SQL.RETURN_RESULT returns its result
									// sets in res.implicitResults; stream each as its own schema+rows
									// in chunks (finding #26) so exec() reports one result per result
									// set instead of dropping the rows, and a large set does not sit
									// fully materialized before its first row.
									const implicit: oracledb.ResultSet<Record<string, unknown>>[] = []
									for (const item of res.implicitResults ?? []) {
										// With resultSet:false each element would be a plain row array
										// (no metadata); the adapter always executes with resultSet:true,
										// so skip that shape defensively.
										if (Array.isArray(item)) continue
										implicit.push(item)
									}
									// A plain DML (no implicit sets) still gets its empty-schema result;
									// with sets, emitOwn only if there is a count/outParams to surface
									// (the sets' own schemas cover the no-count case).
									if (typeof res.rowsAffected === 'number' || outBinds !== undefined || implicit.length === 0) emitOwn()
									for (const item of implicit) {
										if (done) return
										callback({ kind: 'schema', schema: toSchema(item.metaData as unknown as OraMetadata[]) })
										if (done) return
										await streamResultSet(item, emitRow, setInFlight, () => done, signal)
										// Close each implicit cursor right after it is drained, before
										// commit (finding #26): leaving it to the post-finish finally
										// lets the cursor outlive db.exec and hang pool.close() in the
										// caller's close().
										if (!done) {
											try {
												await item.close()
												closedCursors.add(item)
											} catch (err) {
												finish(toDbError(err, 'query'))
												return
											}
										}
									}
								}
								// All rows are read and emitted: make the block's work durable now.
								// A commit failure is ambiguous (the server may already have applied it),
								// so it is reported as a non-retriable tx error, not a retriable query error.
								// An abort fired from a consumer callback (schema/row/rowsAffected) must not
								// commit the block: the caller already abandoned the call and the teardown
								// reported the outcome, so nothing more is emitted here.
								if (done) return
								// Tell the facade the COMMIT is about to be sent: an abort or a silence deadline
								// from here on has an ambiguous outcome (the server may already apply the block),
								// so the facade reports COMMIT_ABORTED / COMMIT_TIMEOUT instead of a plain ABORTED
								// or TIMEOUT that a caller might retry.
								onCommitting?.()
								// The committing handler may itself abort synchronously (finish() published
								// the outcome and onAbort may have broken the session); do not issue COMMIT
								// on a cancelled call. The phase flag is set only after this guard: an abort
								// during onCommitting() means the COMMIT was never sent, so the outcome is a
								// clean rollback, not an ambiguous COMMIT_ABORTED.
								if (done) return
								committing = true
								operationInFlight = true
								try {
									await conn.commit()
								} catch (err) {
									// Only a whitelisted COMMIT-refusal code proves the server evaluated the COMMIT
									// and answered "no"; any other positive errorNum (a killed session, a shutdown,
									// or any other server error) leaves the outcome unknown. The ambiguous case is
									// reported as COMMIT_ABORTED and the session dropped (no rollback over a dead
									// socket). The drop flag is set regardless of `done` (an abort may already have
									// published finish()) and the close happens once in the outer finally.
									const errorNum = (err as { errorNum?: unknown }).errorNum
									if (typeof errorNum === 'number' && COMMIT_REFUSED_ORA_CODES.has(errorNum)) {
										if (!done) finish(toDbError(err, 'tx'))
									} else {
										dropped = true
										if (!done) finish({ message: `ora: COMMIT lost the connection before the server answered; the transaction may or may not have been committed (${err instanceof Error ? err.message : String(err)})`, kind: 'tx', code: 'COMMIT_ABORTED' })
									}
									return
								} finally {
									operationInFlight = false
								}
								finish()
							} finally {
								// Safety net for the abort/error paths where streaming stopped
								// mid-cursor. Cursors closed on the success path above are
								// recorded in closedCursors and skipped here: close() on an
								// already-closed ResultSet still issues a round-trip, and one
								// landing after finish() hangs pool.close(0). The still-open
								// cursors are collected WITHOUT awaiting - a stuck close() must
								// not delay finish() (publishing the original error) - and the
								// outer finally closes them with a bounded wait.
								if (res.resultSet && !closedCursors.has(res.resultSet)) leftoverCursors.push(res.resultSet)
								for (const item of res.implicitResults ?? []) {
									if (Array.isArray(item) || closedCursors.has(item)) continue
									leftoverCursors.push(item)
								}
							}
						})
						.catch((err) => {
						// A Lob teardown failure leaks its descriptor and must not be pooled
						// (finding #12).
						if (isLobCleanupFailed(err)) dropped = true
						finish(toDbError(err, 'query'))
					})
					return
				}
				try {
					operationInFlight = true
					stream = conn.queryStream(sql, binds, { outFormat: oracledb.OUT_FORMAT_OBJECT })
					// Remember when the driver releases the slot, so finally can wait for it
					// (not just break()) before close() - on abort/error the stream's 'close'
					// fires after destroy/error, and close() before it would NJS-032 and drop
					// the connection instead of returning it to the pool.
					streamClosed = new Promise<void>((res) => { stream!.once('close', () => res()) })
				} catch (err) {
					finish(toDbError(err, 'query'))
					return
				}
				stream.on('metadata', (meta: OraMetadata[]) => {
					if (done) return
					callback({ kind: 'schema', schema: toSchema(meta) })
				})
				// Rows are materialized through a promise chain rather than a bare async 'data'
				// handler: a Lob column's getData() is its own round-trip on the connection, so an
				// async handler would let a later chunk overtake a slow Lob read and reorder rows.
				// The chain emits each row only after the previous one settled, preserving order;
				// a real Readable delivers one 'data' event per tick, so the chain keeps up.
				let rowChain: Promise<void> = Promise.resolve()
				stream.on('data', (row: object) => {
					if (done) return
					// Backpressure: pause the stream while this row is materialized, so a
					// large result set cannot pile up unprocessed rows (and their Lobs) in the
					// chain's closures while a slow getData() awaits. The chain resumes the
					// stream after the row settles (or never, once the call is done). Guarded:
					// the driver's QueryStream is a Readable, but a mock stream (tests) may be
					// a bare EventEmitter without pause/resume.
					const active = stream!
					const pause = (active as { pause?: unknown }).pause
					if (typeof pause === 'function') (pause as () => void).call(active)
					rowChain = rowChain.then(async () => {
						if (done) return
						// Track the Lob read in flight so an abort can break() it and the finally can
						// wait for it before close(): a Lob read (getData) is its own round-trip on the
						// connection, independent of the stream's fetch.
						const read = materializeRow(row as Record<string, unknown>, signal)
						activeRead = read
						try {
							const materialized = await read
							// Clear the active-read marker BEFORE the row handler: the read has already
							// settled, so an abort the handler fires synchronously must not break() a
							// finished read and needlessly drop the session (finding #16). A settled
							// read needs no interrupt.
							if (activeRead === read) activeRead = undefined
							// Re-check after the await: an abort or error during getData()
							// already published finish(); the row must not be delivered after
							// the terminal event.
							if (done) return
							callback({ kind: 'row', row: materialized })
						} catch (err) {
							// A Lob teardown failure leaks its descriptor and must not be pooled
							// (finding #12).
							if (isLobCleanupFailed(err)) dropped = true
							// A Lob materialization failure is unrecoverable for this stream:
							// destroy it explicitly so the server-side cursor is released (and
							// 'close' fires) rather than waiting for 'end', which may never
							// come, then publish the error.
							const destroy = (active as { destroy?: unknown }).destroy
							if (typeof destroy === 'function') { try { (destroy as () => void).call(active) } catch { /* best-effort */ } }
							finish(toDbError(err, 'query'))
						} finally {
							if (activeRead === read) activeRead = undefined
						}
					}).finally(() => {
						// Resume only while the call is live: after finish() the stream is
						// being destroyed by the abort/error path and must not be resumed.
						if (!done) {
							const resume = (active as { resume?: unknown }).resume
							if (typeof resume === 'function') (resume as () => void).call(active)
						}
					})
				})
				stream.on('error', (err: Error) => finish(toDbError(err, 'query')))
				// node-oracledb's QueryStream does not auto-close after 'end': the server-side
				// cursor stays open until destroy() is called, which is what finally releases it
				// and emits 'close'. destroy() on 'end' therefore makes the successful finish land
				// on 'close' below, as the release logic expects. destroy() must not race the last
				// row's Lob materialization, so wait for the row chain first.
				stream.on('end', async () => { await rowChain; stream!.destroy() })
				// node-oracledb requires waiting for the stream's 'close' (after 'end') before
				// closing the connection, otherwise close() races the in-flight statement and
				// throws NJS-032. finish() resolves the interrupt awaited in finally, so doing
				// it on 'close' guarantees close() runs after the driver released the slot.
				stream.on('close', () => { operationInFlight = false; finish() })
			})
		} finally {
			// Wait for the interrupt before closing, so close() does not race the in-flight
			// statement and get NJS-032 (which would drop the connection out of the pool).
			// The wait is bounded: a break() that never lands means the statement may still
			// be running server-side, so the connection is dropped below rather than pooled
			// (repeated cancels of a stuck statement would otherwise exhaust poolMax).
			// Drops the connection with a retry keyed off the ACTUAL rejection of the close
			// promise (not a boundedWait timeout): the driver can refuse close({drop:true})
			// while a blocking operation (a break, the stream close, the DML handler, a Lob
			// read, a cursor close) is still running, and the refusal may land before or
			// after any bounded wait. Keep the blocking promises and, when the drop rejects
			// (busy), retry it in the BACKGROUND after they settle - never a second close
			// while the first is still pending, and never delaying execStream()'s release
			// (finding #17/#18). A drop that resolves needs no retry; one that never settles
			// leaves the slot (unavoidably) as before.
			const dropConnection = (blocking: Array<Promise<unknown>>): void => {
				const dropP = conn.close({ drop: true })
				dropP.catch(() => {
					void (async () => {
						await Promise.allSettled(blocking)
						conn.close({ drop: true }).catch(() => {})
					})()
				})
			}
			// The statement-level operations still potentially in flight when a bounded wait
			// times out: these are what keep the connection busy and block a drop, so the
			// retry waits for them (the break promise itself is NOT a blocker - the statement
			// it interrupts is).
			const pendingOps = (): Array<Promise<unknown>> => {
				const ops: Array<Promise<unknown>> = []
				if (streamClosed !== undefined) ops.push(streamClosed)
				if (dmlDone !== undefined) ops.push(dmlDone)
				if (activeRead !== undefined) ops.push(activeRead)
				return ops
			}
			let interruptTimedOut = false
			if (interrupt) interruptTimedOut = !(await boundedWait(interrupt))
			if (interruptTimedOut) {
				// break() never landed: the statement may still run server-side, so drop
				// the session rather than return a busy connection to the pool.
				dropConnection(pendingOps())
				return
			}
			// On abort/error the stream's 'close' fires after destroy/error; wait for it (bounded
			// so a stuck stream cannot hang release) before close(), or the driver answers
			// NJS-032 and the connection is dropped instead of pooled. A boundedWait that times
			// out means the stream is still open (the statement still running server-side): drop
			// the connection at once instead of waiting for a graceful close() that would race it
			// into NJS-032.
			if (streamClosed && !(await boundedWait(streamClosed))) {
				dropConnection(pendingOps())
				return
			}
			// The DML/PL-SQL path keeps fetching implicit rows (streamResultSet) after
			// execute() settles. An abort tears the connection down while that fetch is
			// still in flight; close() before the fetch settles answers NJS-032 and drops
			// the connection out of the pool instead of returning it - the same race the
			// the row path guards against via streamClosed. Wait for the DML handler, bounded
			// like streamClosed so a truly stuck fetch cannot hang release; a timeout means
			// the fetch is still running, so drop instead of a graceful close.
			if (dmlDone && !(await boundedWait(dmlDone))) {
				dropConnection(pendingOps())
				return
			}
			// A Lob read (getData) is its own round-trip on the connection, separate from the
			// stream's fetch: an abort breaks it, but close() must still wait for the read to
			// settle (it rejects once the break lands) or the close races the in-flight getData
			// into NJS-032. Bounded like streamClosed; a timeout means the read never settled,
			// so drop the session.
			if (activeRead !== undefined && !(await boundedWait(activeRead.catch(() => {})))) {
				dropConnection(pendingOps())
				return
			}
			// Close any cursor the abort/error path left open, bounded so a stuck close() cannot
			// hang release. Every cursor gets its best-effort close attempt (an unclosed
			// ResultSet keeps its cursor and the connection busy, so a failure on one must not
			// skip the ones behind it); only after all are attempted is the connection dropped
			// if any close refused or timed out (a refusal means the cursor is still open
			// server-side, so the session cannot be returned to the pool cleanly).
			// The bound is a SINGLE shared budget across all cursors, not one second per cursor:
			// the old per-cursor boundedWait let N stuck cursors on the same connection hold
			// release for N seconds. One deadline caps the whole pass; once it is exhausted the
			// remaining cursors are abandoned and the session dropped.
			let closeFailed = false
			// Close promises that did not finish before the shared budget was exhausted. The
			// driver can refuse conn.close({drop:true}) while one of these is still running
			// (the connection is busy); the drop is then retried after they settle, so the
			// pool slot is not leaked when the cursor close finishes late (finding #16).
			const pendingCloses: Promise<unknown>[] = []
			const cleanupDeadline = Date.now() + ORA_CLOSE_WAIT_FALLBACK_MS
			for (const cursor of leftoverCursors) {
				const remaining = cleanupDeadline - Date.now()
				if (remaining <= 0) { closeFailed = true; break }
				// Track the outcome so a refusal is not swallowed into a "closed" result: the
				// tracked promise settles on success or refusal alike, and closeOk tells them apart.
				let closeOk = false
				const closeP = cursor.close()
				const tracked = closeP.then(() => { closeOk = true }, () => {})
				let timer: ReturnType<typeof setTimeout> | undefined
				const fallback = new Promise<boolean>((res) => { timer = setTimeout(() => res(false), remaining) })
				let settled = false
				try {
					settled = await Promise.race([tracked.then(() => true), fallback])
				} finally {
					if (timer !== undefined) clearTimeout(timer)
				}
				// A close that hangs until the shared budget is gone means the cursor is still
				// open server-side and the session cannot be pooled cleanly: stop trying further
				// cursors on the same connection and drop it. A quick refusal also fails the pass,
				// but there is still budget to try the remaining cursors (best-effort, as before).
				if (!settled) { pendingCloses.push(closeP); closeFailed = true; break }
				if (!closeOk) closeFailed = true
			}
			if (closeFailed) {
				// The drop must not race a cursor close still in flight. dropConnection
				// issues one close({drop:true}) and, only if the driver refuses it (busy
				// with one of those closes), retries in the background AFTER the pending
				// closes settle - keyed off the actual rejection of the close promise, not
				// a boundedWait timeout, so a late refusal still gets its retry and the pool
				// slot is never leaked (finding #18). The retry does not delay release.
				dropConnection([...pendingCloses])
				return
			}
			// An ambiguous COMMIT outcome poisons the session (its transaction state is unknown):
			// drop it rather than return it to the pool, exactly once.
			if (dropped) {
				try { await boundedWait(conn.close({ drop: true })) } catch {}
				return
			}
			// close() can itself throw (connection in use after a stream failure) or hang; either
			// way drop the connection rather than leak the pool slot silently. A drop discards the
			// session and any uncommitted work without surfacing it - an accepted trade-off (a lost
			// session is cheaper than a permanently leaked pool slot), and there is no logging channel
			// in this library to report it through. Both branches are bounded so a stuck close()
			// cannot hang execStream()'s release.
			const closeP = conn.close()
			try {
				if (await boundedWait(closeP)) return
				// boundedWait returned false: close() timed out and is STILL in flight. One close
				// operation per connection - issuing close({drop:true}) here would race that pending
				// close on the same connection. If the pending close LATER rejects (the driver
				// refused a busy close), the slot must still be dropped: key the drop off that
				// actual rejection, never a second close in parallel (finding #3).
				void closeP.catch(() => { conn.close({ drop: true }).catch(() => {}) })
				return
			} catch { /* close() rejected (confirmed refusal) - drop below */ }
			try { await boundedWait(conn.close({ drop: true })) } catch {}
		}
	}

	async execTxDynamic<T = void>(cb: TDbTxCb<T>, timeoutMs?: number, external?: AbortSignal): Promise<TResult<T, TDbError>> {
		return withTxTimeout(timeoutMs, async (signal, armCommitDeadline, commitConfirmed) => {
			let conn: oracledb.Connection
			// A caller that aborted before the pool was consulted must not reserve a pool
			// slot: getConnection() may queue behind the pool's max and hand a connection to
			// an already-dead call. Check the signal first; the race below still resolves with a
			// connection that arrives only after the abort, so close it in the background rather
			// than run a transaction on a dead call.
			if (signal.aborted) return { ok: false, error: abortError(signal.reason) }
			// Race the slot wait against the signal: a connection that arrives after the abort
			// must be closed (returned to the pool), not handed to a transaction that will not
			// run. awaitWithSignal lets this waiter go early while getConnection() keeps queueing.
			const connectP = (async () => (await this.pool()).getConnection())()
			try {
				conn = await awaitWithSignal(connectP, signal)
			} catch (err) {
				// If the abort fired while getConnection() was in flight (and broke the wait),
				// report the abort, not a connect error that would mask the caller's reason.
				if (signal.aborted) {
					void connectP.then((c) => c.close()).catch(() => {})
					return { ok: false, error: abortError(signal.reason) }
				}
				return { ok: false, error: toDbError(err, 'connect') }
			}
			// break() interrupts the statement running on the server, close() releases the
			// connection. close() must wait for break() to land, or the driver answers
			// NJS-032 and the connection never returns to the pool (poolMax is small enough
			// to exhaust). The interrupt promise is remembered for both the abort handler and
			// the early-abort branch, and a close() that still fails drops the connection.
			let interrupt: Promise<void> | undefined
			// Operations (execute() or commit()) are in flight on this connection while
			// their promise is pending (the statement plus any result-set reads and closes).
			// break() only interrupts a statement that is actually running: issuing it on
			// an idle connection leaves the session cancelled and its next statement
			// answering ORA-01013 (the same rule the early-abort branch below follows).
			// A counter (not a boolean) so overlapping statements cannot be hidden by the
			// first one settling and clearing the flag: the abort teardown must break() as
			// long as ANY statement is still running.
			let operationsInFlight = 0
			// Every in-flight execute() promise; close() must wait for all of them to settle or
			// the driver answers NJS-032 and drops the connection out of the pool instead of
			// returning it — the same race execStream guards against via dmlDone. A Set (not a
			// single "latest" slot) so a still-running earlier execute() cannot be hidden by a
			// later one settling first (review17 2.3). The REAL promises are kept (not mirrors)
			// so the pre-COMMIT check can inspect each exec's outcome; release() settles them via
			// allSettled so a rejection cannot escape a cleanup block.
			const inFlightExecs = new Set<Promise<unknown>>()
			// The first exec() that failed outright (buildQuery threw, or execute() rejected).
			// A callback that awaited and ignored such a rejection must not commit over a
			// statement the server may not have applied: remember it and fail the COMMIT below.
			let firstExecError: TDbError | undefined
			// True once the commit is acknowledged and the connection's release has been
			// handed to the background (see the success path below); the finally must not
			// close() it a second time. Declared OUTSIDE the try: a let inside the try block
			// would not be visible to the finally (they are separate lexical scopes).
			let released = false
			// True once the connection was dropped (drop:true) because a bounded in-flight wait
			// timed out or a COMMIT lost the connection before the server answered: release() must
			// not close() it a second time, the finally must not close() it, and the rollback that
			// would otherwise queue behind the still-running statement is skipped.
			let dropped = false
			let disposeAbort: (() => void) | undefined
			// One idempotent release: every path that hands the connection back (abort teardown,
			// a fire-and-forget timeout, a lost-connection COMMIT, normal completion) funnels
			// through here, so two racing paths can never close()/drop the same connection twice.
			// The whole settle (break + in-flight execs) runs under ONE shared deadline (a single
			// boundedWait), and the drop-vs-close decision is made AFTER the settle, from the flags
			// visible then: a late `dropped = true` (a stuck-exec abandon that raced this release)
			// is still honoured, a clean break+settle still pools, and a deadline expiry drops.
			// close() can hang or reject; either way the connection must not go back to the pool
			// half-dead, so both the timeout (boundedWait false) and the rejection path fall
			// through to a hard close({drop:true}).
			let releasePromise: Promise<void> | undefined
			// Drops the connection, waiting (bounded) for any still-running exec to settle first
			// so the drop is not refused as busy. A drop refused because the driver still holds
			// the statement (an exec/rollback that settles late, after the shared deadline) is
			// retried once that statement settles, so the pool slot is not leaked. The retry is
			// keyed off a SNAPSHOT of the in-flight operations taken before the drop is issued:
			// rollback() removes its mirror from inFlightExecs even while the driver's rollback is
			// still running, so keying off the live set would miss the operation that actually
			// blocked the drop. On a drop that times out (boundedWait false) the drop is still in
			// flight and may still be refused after the deadline: a retry is then attached to the
			// ACTUAL rejection of the pending close, not to boundedWait's false (finding #17).
			const dropConnection = (): Promise<void> => (async () => {
				const blocking = [...inFlightExecs]
				const dropP = conn.close({ drop: true })
				const retry = (): void => {
					void (async () => {
						await Promise.allSettled(blocking)
						conn.close({ drop: true }).catch(() => {})
					})()
				}
				try {
					if (await boundedWait(dropP)) return
					// close({drop:true}) timed out and is STILL in flight: one close operation per
					// connection - a second drop would race that pending one. But the drop may still
					// be refused after the deadline: retry only if it actually rejects, once the
					// blocking operations have settled.
					dropP.catch(() => { retry() })
					return
				} catch { /* the driver refused the drop (connection still busy) */ }
				retry()
			})()
			const release = (): Promise<void> => {
				if (releasePromise === undefined) {
					releasePromise = (async () => {
						// break() interrupts the statement running on the server; close() must wait
						// for it to land, or the driver answers NJS-032 and drops the slot. Issued at
						// most once (the `interrupt === undefined` guard), only while a statement is
						// actually running (break() on an idle session cancels it for its next use).
						if (operationsInFlight > 0 && interrupt === undefined) interrupt = conn.break().catch(() => {})
						// Wait for break() AND every in-flight exec to settle under ONE shared
						// deadline (a single boundedWait, not one per step): a stuck statement must
						// not dribble out several 1s waits before release decides, and a second path
						// (abort teardown vs. stuck-exec abandon) racing this release shares the same
						// deadline instead of running a competing wait (finding #17). On a
						// lost-connection COMMIT the execs already settled, so this resolves at once.
						const waits: Promise<unknown>[] = [...inFlightExecs]
						if (interrupt) waits.push(interrupt)
						const settled = waits.length === 0 || await boundedWait(Promise.allSettled(waits).then(() => {}))
						// Decide drop-vs-close AFTER the settle: a late `dropped` (a racing
						// stuck-exec abandon) is then honoured, a clean break+settle still pools, and
						// a deadline expiry (an exec still running) drops instead of pooling a busy
						// session.
						if (dropped || !settled) {
							dropped = true
							await dropConnection()
							return
						}
						const closeP = conn.close()
						try {
							if (await boundedWait(closeP)) return
							// boundedWait returned false: close() timed out and is STILL in flight. One
							// close operation per connection - close({drop:true}) would race that pending
							// close on the same connection. If the pending close LATER rejects (the
							// driver refused a busy close), the slot must still be dropped: key the drop
							// off that actual rejection, never a second close in parallel (finding #3).
							void closeP.catch(() => { void dropConnection() })
							return
						} catch { /* close() rejected (confirmed refusal) - drop below */ }
						dropped = true
						await dropConnection()
					})()
				}
				return releasePromise
			}
			// A stuck exec's outcome is ambiguous (break() interrupted it mid-flight), so the
			// session must be dropped. Mark it UP FRONT (synchronously) and hand the
			// interrupt+settle+drop to the SAME shared release() procedure the abort teardown
			// uses: both branches share one deadline and one drop decision, so a teardown that
			// already started release() and a later abandon can never run two competing waits or
			// pool a busy session (finding #17).
			const abandonBusyExec = (): Promise<void> => {
				dropped = true
				return release()
			}
			const teardown = (): void => {
				// Only interrupt a statement that is actually running; break() on an idle
				// connection would leave the session cancelled and its next statement answering
				// ORA-01013. break() is issued at most once per transaction (inside release(), the
				// `interrupt === undefined` guard), and the release is the SAME shared idempotent
				// procedure abandonBusyExec uses, so an abort teardown and a stuck-exec timeout
				// share one deadline and never race two competing close()/drop() calls (finding #17).
				void release()
			}
			// A caller that aborted while getConnection() was in flight fired the event
			// before this listener could be registered; adding it now would pin it to an
			// already-aborted signal forever ({ once: true } never fires). Check first and
			// release the idle connection without registering the listener.
			if (signal.aborted) {
				// Nothing is executing on this connection yet, so there is nothing to
				// break - just return it to the pool. break() on an idle connection would
				// leave the session cancelled and its next statement answering ORA-01013.
				await release()
				return { ok: false, error: abortError(signal.reason) }
			}
			disposeAbort = addAbortListener(signal, teardown)
			try {
				let closed = false
				const exec = (query: string, params: TDbParam[]): Promise<TDbTxResult> => {
					// ora's exec is not async, so the abort rejection is explicit.
					// Every early rejection goes through this helper: it attaches a no-op catch so a
					// fire-and-forgot exec (never awaited, or awaited after the callback returned)
					// cannot surface as an unhandledRejection; the returned promise still rejects, so
					// an awaiting caller sees the error.
					const rejectGuarded = (e: TDbError): Promise<TDbTxResult> => {
						const p = Promise.reject(e)
						p.catch(() => {})
						return p
					}
					if (closed) return rejectGuarded(toDbError(new Error('ora: transaction is closed; exec cannot be used after the callback returns'), 'tx'))
					if (signal.aborted) return rejectGuarded(abortError(signal.reason))
					let q: ReturnType<typeof buildQuery>
					try {
						q = buildQuery(query, params)
					} catch (err) {
						// buildQuery throws synchronously on a missing param; the async wrapper turns it
						// into a rejection so exec(...).catch(...) sees it, and tagging it 'query' keeps it
						// from being misreported as 'user'. Recorded even though the promise is rejected
						// before joining inFlightExecs: a fire-and-forgot call must not leak it into an
						// unhandledRejection, and the COMMIT below must not proceed over it.
						const e = toDbError(err, 'query')
						if (firstExecError === undefined) firstExecError = e
						return rejectGuarded(e)
					}
					// A COMMIT/ROLLBACK/DDL would end or implicitly commit the managed
					// transaction: block it before the driver sees it (mirrors pg's
					// txControlStatement), so a callback that runs its own COMMIT and then
					// throws rolls back consistently with the error it reports. Recorded in
					// firstExecError so a callback that swallows the rejection still cannot
					// commit over it.
					const terminating = txTerminatingKeyword(q.sql)
					if (terminating !== undefined) {
						const e = toDbError(new Error(`ora: exec() received a statement (${terminating}) that would end or implicitly commit the managed transaction; COMMIT/ROLLBACK and DDL are owned by the adapter - run them outside the transaction callback`), 'tx')
						if (firstExecError === undefined) firstExecError = e
						return rejectGuarded(e)
					}
					// A statement is in flight from execute() until the whole exec settles
					// (row reads + implicit-result reads + result-set closes), so the abort
					// teardown knows there is something to break().
					operationsInFlight += 1
					const p = conn.execute<Record<string, unknown>>(q.sql, q.binds, { autoCommit: false, outFormat: oracledb.OUT_FORMAT_OBJECT, resultSet: true })
						.then(async (res) => {
							// resultSet:true moves a SELECT's rows to res.resultSet (res.rows
							// stays undefined); read and close that ResultSet so the connection
							// stays clean. DML and PL/SQL blocks leave res.resultSet undefined.
							// An abort landing while execute() was in flight already handed the connection
							// to the teardown (break + close in flight): reading rows/Lobs now would race
							// that release and fail spuriously. On the aborted path just close the
							// already-obtained cursors (resultSet and implicit results) and reject with the
							// abort, so the exec settles cleanly for release(); the outer transaction path
							// reports the abort itself (finding #18).
							if (signal.aborted) {
								// Close the already-obtained cursors WITHOUT reading; a close that
								// fails leaves the cursor open server-side, so the session cannot be
								// pooled cleanly and must be marked dropped (finding #14). Close the
								// OUT/INOUT Lobs too: materializeLobs with an aborted signal destroys
								// every Lob without getData() and throws the abort, marked with the
								// cleanup-failed flag if a teardown failed, so the catch below drops
								// the session (finding #14).
								try { await res.resultSet?.close() } catch { dropped = true }
								for (const item of (res.implicitResults ?? [])) {
									if (item !== undefined && !Array.isArray(item)) { try { await item.close() } catch { dropped = true } }
								}
								await materializeLobs(res.outBinds, signal)
								throw abortError(signal.reason)
							}
							// Common early-abort cleanup for OUT/INOUT Lobs not yet materialized: every
							// abort throw between execute() settling and materializeLobs() below must
							// destroy res.outBinds without reading, otherwise the Lobs leak into the pool.
							// A failed teardown marks the abort so the catch below drops the session
							// (finding scan-0030 #2).
							const abortUnmaterialized = async (): Promise<never> => {
								if (await destroyLobs(res.outBinds)) throw markLobCleanupFailed(abortError(signal.reason))
								throw abortError(signal.reason)
							}
							let rows: Record<string, unknown>[] = []
							if (res.resultSet) {
								let readOk = false
								try {
									const fetched = await res.resultSet.getRows()
									// An abort that landed during getRows() must still release the
									// fetched rows' Lob descriptors (destroy-without-read: a read is
									// its own round-trip and must not run on a torn-down call) before
									// the abort surfaces. The finally below closes the cursor (finding #4).
									if (signal.aborted) {
										if (await destroyLobs(fetched)) throw markLobCleanupFailed(abortError(signal.reason))
										await abortUnmaterialized()
									}
									rows = await materializeRows(fetched, signal)
									readOk = true
								} finally {
									// A close() failure must not mask a getRows() error (the row
									// read is the real failure); but after a successful read, a failed
									// close leaves the cursor open and must fail the exec (the catch
									// below records it in firstExecError) so COMMIT is not sent over an
									// unclosed cursor. Whichever way the close fails, the cursor is still
									// open server-side, so the session cannot be returned to the pool
									// cleanly: mark it dropped (release() drops it) while preserving the
									// original getRows() error when the read itself failed.
									try { await res.resultSet.close() } catch (err) {
										dropped = true
										if (readOk) throw err
									}
								}
								// An abort during the materialization above is caught here before the
								// implicit-set reads start (finding #18). The OUT/INOUT Lobs are
								// released here too (finding scan-0030 #2).
								if (signal.aborted) await abortUnmaterialized()
							} else {
								rows = await materializeRows((res.rows ?? []) as Record<string, unknown>[], signal)
								if (signal.aborted) await abortUnmaterialized()
							}
							// A PL/SQL block with DBMS_SQL.RETURN_RESULT returns its result
							// sets in res.implicitResults; surface each as its own schema+rows.
							// A cursor that could not be closed (cleanupFailed) leaves the session
							// unpoolable: mark it dropped, then rethrow the original read/close
							// error so this exec fails and COMMIT is not sent over an open cursor.
							const implicitRead = await readImplicitResults(res, signal)
							if (implicitRead.cleanupFailed) dropped = true
							if (implicitRead.error !== undefined) {
								// A failed Lob teardown inside a read set leaks its descriptor and
								// must not be pooled (finding #12).
								if (isLobCleanupFailed(implicitRead.error)) dropped = true
								// An implicit-set read failure must not leak the OUT/INOUT Lobs the
								// block already returned: destroy them without reading and mark the
								// error so the catch below drops the session if a teardown failed
								// (finding #4).
								if (await destroyLobs(res.outBinds)) implicitRead.error = markLobCleanupFailed(implicitRead.error)
								throw implicitRead.error
							}
							const implicit = implicitRead.results
							// An abort during the implicit-set reads is caught here before the
							// OUT/INOUT LOB materialization starts (finding #18). The OUT/INOUT
							// Lobs are released here too (finding scan-0030 #2).
							if (signal.aborted) await abortUnmaterialized()
							// Materialize OUT/INOUT LOBs here, before this exec resolves: the
							// transaction commits and releases the connection after the callback
							// returns, so a Lob handed to the caller in outParams would be unreadable
							// (its data is fetched lazily over the session) by the time it is used.
							const outBinds = await materializeLobs(res.outBinds, signal)
							if (signal.aborted) throw abortError(signal.reason)
							const out: TDbTxResult = {
								rows,
								...(res.rowsAffected != null ? { rowsAffected: res.rowsAffected } : {}),
								...(outBinds != null ? { outParams: outBinds } : {}),
							}
							if (implicit.length > 0) out.implicitResults = implicit
							return out
							})
							.catch((err) => {
							// A failed Lob teardown leaks its descriptor and must not be pooled
							// (finding #12).
							if (isLobCleanupFailed(err)) dropped = true
							const e = toDbError(err, 'query')
							if (firstExecError === undefined) firstExecError = e
							throw e
							})
					inFlightExecs.add(p)
					const clearInFlight = (): void => {
						operationsInFlight -= 1
						inFlightExecs.delete(p)
					}
					p.then(clearInFlight, clearInFlight)
					// The caller gets a promise that rejects on abort/teardown instead of the raw
					// driver promise: when the transaction aborts, the exec's driver promise (row
					// reads + LOB materialization) may outlive the transaction and never settle for
					// an awaiting caller, while the outer call already reported the abort (finding
					// #18). The raw promise stays in inFlightExecs (tracked above) for release() and
					// late-rejection handling; the returned promise mirrors it and rejects with the
					// abort the moment the signal fires. Guarded so a fire-and-forgotten exec cannot
					// surface the returned promise's rejection as an unhandledRejection.
					const returned = awaitWithSignal(p, signal)
					returned.catch(() => {})
					return returned
				}
				// ROLLBACK is a statement on the connection too: mark it in flight so an abort
				// that lands during the rollback interrupts it with break() rather than racing
				// release()'s close() (NJS-032) or leaving a cancelled session in the pool.
				const rollback = async (): Promise<void> => {
					// A session already marked for drop is owned by the teardown/abandonBusyExec
					// path (break + close({drop:true}) in flight): rolling back here would send a
					// statement over a connection that is being closed, race its close(), and, if
					// the pool slot was already handed to the next caller, corrupt that caller's
					// statement. Skip the ROLLBACK entirely on a dropped session.
					if (dropped || signal.aborted) return
					operationsInFlight += 1
					// The rollback's promise joins inFlightExecs (a never-rejecting mirror) so
					// release() waits for the rollback to settle before close() — otherwise close()
					// races a rollback that has not reacted to break() into NJS-032 and drops the slot.
					const rollbackP = conn.rollback()
					const mirror = rollbackP.catch(() => {})
					inFlightExecs.add(mirror)
					try {
						// A rollback with no deadline can hang, and a rejected rollback leaves the session
						// in an unknown state: bound the wait and drop the connection from the pool on
						// either timeout or failure, never close() it.
						if (!(await boundedWait(rollbackP))) {
							// Rollback is still running past the deadline: its outcome is unknown and the
							// session cannot be closed or reused while it is in flight. Route it through the
							// shared interrupt+drop path (break() + settle + drop + release): abandonBusyExec
							// marks the session dropped up front and waits for every in-flight exec - including
							// this rollback's mirror - to settle before closing. The mirror therefore stays in
							// inFlightExecs until the rollback actually settles; deleting it here on timeout
							// would let a concurrent release() close() over the still-running rollback (NJS-032).
							await abandonBusyExec()
						}
					} catch {
						dropped = true
					} finally {
						operationsInFlight -= 1
						inFlightExecs.delete(mirror)
					}
				}
				let result!: T
				try {
					// The callback runs on the caller's schedule and may never settle (e.g. it awaits a
					// fire-and-forgotten exec that hangs): await it through awaitWithSignal so an external
					// abort rejects this wait and the cleanup below still runs instead of hanging the
					// transaction forever. On any exit (resolve or reject) `closed` is set, so exec() can
					// no longer be used after the callback returns.
					result = await awaitWithSignal(Promise.resolve(cb(exec, signal)), signal)
				} catch (err) {
					closed = true
					// A callback that threw while an exec() was still running must not ROLLBACK over
					// a statement that has not finished reading its rows/result sets: wait for them
					// first (bounded by the deadline / abort), then roll back.
					if (inFlightExecs.size > 0 && !signal.aborted) {
						// Bounded wait: a stuck execute()/cursor read must not hang the transaction
						// (no deadline => the raw wait would never return). On timeout break() the
						// still-running statement, let it settle (bounded), then drop the session and
						// skip the rollback below: a ROLLBACK queued behind the still-running statement
						// would hang, and a graceful close() would race it into NJS-032.
						if (!(await boundedWait(Promise.allSettled([...inFlightExecs]).then(() => {})))) {
							await abandonBusyExec()
						}
					}
					// On an abort the teardown already owns the connection (break + close in
					// flight); rolling back here would race its close() and, if the slot has
					// already been handed to the next caller, corrupt that caller's statement.
					if (!dropped) await rollback()
					return { ok: false, error: isDbError(err) ? err : toDbError(err, 'user') }
				}
				closed = true
				// A callback that fire-and-forgot an exec() (called it without awaiting) leaves a
				// statement in flight here. Forbid it: committing over a statement whose outcome the
				// caller never observed would fixate partial work and report success for changes the
				// caller does not know about. Wait for the abandoned statement (bounded by the
				// transaction deadline / external abort), roll back, and fail without COMMIT.
				if (inFlightExecs.size > 0) {
					// Bounded wait (see the catch branch above): a fire-and-forgotten exec that never
					// settles must not hang the transaction; on timeout break() the still-running
					// statement, let it settle (bounded), drop the session and skip the rollback that
					// would queue behind it.
					if (!(await boundedWait(Promise.allSettled([...inFlightExecs]).then(() => {})))) {
						await abandonBusyExec()
					}
					if (!dropped) await rollback()
					return { ok: false, error: { message: 'ora: the callback returned while an exec() was still in flight; await every exec before returning', kind: 'tx', code: 'UNFINISHED_EXEC' } }
				}
				// A tracked exec() rejected and the callback returned without surfacing it (the
				// rejection settled before the callback returned, so it was no longer "in flight"):
				// fail the transaction rather than commit over a statement that never ran. The
				// aborted case falls through to the signal check inside the try, so an abort always
				// wins over this.
				if (firstExecError !== undefined && !signal.aborted) {
					if (!dropped) await rollback()
					return { ok: false, error: firstExecError }
				}
				try {
					// The deadline may already have fired while cb was still running: if
					// the signal is aborted, do NOT commit - the caller already holds
					// 'timeout'/'aborted' and a commit now would double-apply on retry.
					// This is the deterministic backstop (teardown is best-effort).
					if (signal.aborted) return { ok: false, error: abortError(signal.reason) }
					// The COMMIT phase is bounded by a hard timer (armCommitDeadline) that
					// reports an ambiguous outcome (COMMIT_TIMEOUT) rather than 'timeout': the
					// server may already have committed, so a plain timeout would make a
					// retry double-apply. The external abort still applies.
					armCommitDeadline()
					// COMMIT is a statement on the connection too: mark it in flight so an
					// abort that lands during commit() is interrupted with break() rather than
					// leaving the session cancelled for its next statement. Its promise also
					// joins inFlightExecs (a never-rejecting mirror), so release() waits for the
					// commit to settle before close() — otherwise close() races a commit that has
					// not yet reacted to break() into NJS-032 and drops the slot (review18 2.2).
					// await the ORIGINAL promise, so a commit error still propagates to the
					// 'tx' catch below.
					operationsInFlight += 1
					const commitP = conn.commit()
					const commitMirror = commitP.catch(() => {})
					inFlightExecs.add(commitMirror)
					try {
						await commitP
						// The abort can land while COMMIT is in flight: teardown (break + close)
						// then owns the connection and the commit was never acknowledged, so the
						// success path below must not run (no commitConfirmed, no double close).
						if (signal.aborted) return { ok: false, error: abortError(signal.reason) }
						// Acknowledged: deliver the committed result now (commitConfirmed) so the
						// caller's result no longer waits on the cleanup below.
						commitConfirmed(result)
					} finally {
						operationsInFlight -= 1
						inFlightExecs.delete(commitMirror)
					}
				} catch (err) {
					// Distinguish a server-acknowledged COMMIT refusal from a lost connection: a
					// server error carries a positive oracledb errorNum (an ORA code), while a transport
					// failure (socket dropped, connection reset) carries none. Only a whitelisted
					// COMMIT-refusal code is unambiguous — nothing was applied — so roll back
					// (idempotent) and return the server's own error. Any other positive errorNum (a
					// killed session, a shutdown) leaves the outcome unknown, so report COMMIT_ABORTED
					// and drop the connection (drop:true) without a rollback over a dead socket.
					const errorNum = (err as { errorNum?: unknown }).errorNum
					if (typeof errorNum === 'number' && COMMIT_REFUSED_ORA_CODES.has(errorNum)) {
						await rollback()
						return { ok: false, error: toDbError(err, 'tx') }
					}
					const msg = err instanceof Error ? err.message : String(err)
					dropped = true
					await release()
					return { ok: false, error: { message: `ora: COMMIT sent but the connection was lost before the server answered; the transaction may or may not have been committed (${msg})`, kind: 'tx', code: 'COMMIT_ABORTED' } }
				}
				// COMMIT acknowledged: deliver success now and release the connection in the
				// background (bounded), so a hang in close() can neither report COMMIT_TIMEOUT
				// nor block the caller's result.
				disposeAbort?.()
				released = true
				void (async () => {
					try {
						await release()
					} catch { /* best-effort release */ }
				})()
				return { ok: true, result }
			} finally {
				disposeAbort?.()
				// release() itself keys off `dropped` (it drops the session instead of a graceful
				// close), so it must run even when `dropped` is set: the rollback-timeout/failure
				// paths set `dropped` WITHOUT releasing, and skipping release() here would leak the
				// pool slot (the connection is neither pooled nor dropped).
				if (!signal.aborted && !released) {
					// A callback that did not await its last exec (fire-and-forget) leaves the
					// execute() in flight here. release() waits for every one (bounded) and closes
					// (bounded, dropping on a hang or rejection) — the same race execStream guards
					// via dmlDone, so close() never answers NJS-032 nor hangs release.
					await release()
				}
			}
		}, external)
	}
}
