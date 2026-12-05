import { readFile } from 'node:fs/promises'
import { randomBytes } from 'node:crypto'
import { createConnection } from 'node:net'
import { test, after } from 'node:test'
import assert from 'node:assert/strict'
import { DbConnection } from '../src/index'
import type { TConnectionParam } from '../src/db/connection'
import type { TDbError, TExecOptions } from '../src/db/types'

export type TProvider = 'mssql' | 'pg' | 'ora' | 'fb'

// A DML scenario for the rowsAffected test: the suite creates a scratch table,
// inserts one row, updates it, deletes it and drops the table again. The SQL is
// per-dialect, so each provider passes its own statements.
export type TDmlScenario = {
	create: string
	insert: string
	update: string
	del: string
	drop: string
}

type TConnectRaw = {
	mssql: { host: string; port: number; login: string; password: string; base: string }
	pg:    { host: string; port: number; login: string; password: string; base: string }
	ora:   { host: string; port: number; login: string; password: string; service: string }
	fb:    { host: string; port: number; login: string; password: string; base: string }
}

// Reads the local .connect.json (not committed, not published). Returns null when the
// file is missing so the suite skips instead of failing on machines without a database.
// Any other read error (e.g. permission denied) propagates - silently skipping on it
// would hide a real misconfiguration behind "no connection".
export async function loadConnections(): Promise<Record<TProvider, TConnectionParam> | null> {
	let raw: string
	try {
		raw = await readFile(new URL('../.connect.json', import.meta.url), 'utf8')
	} catch (err) {
		if ((err as NodeJS.ErrnoException).code === 'ENOENT') return null
		throw err
	}
	const parsed: unknown = JSON.parse(raw)
	if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed)) {
		const got = parsed === null ? 'null' : Array.isArray(parsed) ? 'an array' : `a ${typeof parsed}`
		throw new Error(`invalid .connect.json: expected a JSON object of providers, got ${got}`)
	}
	const c = parsed as TConnectRaw
	// Validate the parsed shape so a malformed .connect.json fails loudly with the provider
	// and field named, instead of surfacing later as a misleading socket error: a string port
	// would make reachable() reject the promise rather than answer false, and a missing
	// credential would only surface once a test actually tries to connect.
	const reqStr = (provider: string, field: string, v: unknown): string => {
		if (typeof v !== 'string' || v.length === 0) throw new Error(`invalid ${provider}.${field}: expected a non-empty string`)
		return v
	}
	const reqPort = (provider: string, v: unknown): number => {
		if (typeof v !== 'number' || !Number.isInteger(v) || v < 1 || v > 65535) throw new Error(`invalid ${provider}.port: expected an integer in 1..65535`)
		return v
	}
	for (const provider of ['mssql', 'pg', 'ora', 'fb'] as const) {
		const e = c[provider] as unknown
		if (e == null || typeof e !== 'object') throw new Error(`invalid ${provider}: expected an object`)
		const o = e as Record<string, unknown>
		reqStr(provider, 'host', o.host)
		reqStr(provider, 'login', o.login)
		reqStr(provider, 'password', o.password)
		reqPort(provider, o.port)
		reqStr(provider, provider === 'ora' ? 'service' : 'base', o[provider === 'ora' ? 'service' : 'base'])
	}
	return {
		mssql: { kind: 'mssql', server: c.mssql.host, port: c.mssql.port, database: c.mssql.base, auth: { kind: 'mssql', user: c.mssql.login, password: c.mssql.password } },
		pg:    { kind: 'pg', host: c.pg.host, port: c.pg.port, database: c.pg.base, user: c.pg.login, password: c.pg.password },
		ora:   { kind: 'ora', host: c.ora.host, port: c.ora.port, service: c.ora.service, user: c.ora.login, password: c.ora.password },
		fb:    { kind: 'fb', host: c.fb.host, port: c.fb.port, database: c.fb.base, user: c.fb.login, password: c.fb.password },
	}
}

export function reachable(host: string, port: number): Promise<boolean> {
	return new Promise((resolve) => {
		const sock = createConnection({ host, port })
		sock.setTimeout(3000)
		sock.once('connect', () => { sock.destroy(); resolve(true) })
		sock.once('error', () => { sock.destroy(); resolve(false) })
		sock.once('timeout', () => { sock.destroy(); resolve(false) })
	})
}

export function connHost(conn: TConnectionParam): string {
	return conn.kind === 'mssql' ? conn.server : conn.host
}

export function connPort(conn: TConnectionParam): number {
	switch (conn.kind) {
		case 'mssql': return conn.port ?? 1433
		case 'pg':    return conn.port ?? 5432
		case 'ora':   return conn.port ?? 1521
		case 'fb':    return conn.port ?? 3050
	}
}

// A run-wide identifier for scratch objects: a parallel job, a leftover from a previous
// run or an unrelated table with the same name can then neither be dropped nor collide.
// crypto randomness, not PID+time: two jobs on different machines can share a PID and a
// millisecond, which would collide; a random suffix cannot in practice.
const RUN_ID = randomBytes(6).toString('hex')
let scratchSeq = 0
function scratchName(base: string): string {
	scratchSeq += 1
	return `${base}_${RUN_ID}_${scratchSeq}`
}
export { scratchName }

// Integration operations and the pool close() are awaited with no independent bound:
// if a driver or adapter stops completing a query, a DROP or a close(), the run would
// hang instead of failing with a diagnostic message. Every such await is therefore
// bounded twice - the facade's own deadline (firstDataTimeoutMs/idleTimeoutMs for
// queries, timeoutMs for transactions) yields a structured timeout error, and the
// watchdog below is a backstop for a driver that ignores the deadline and never settles
// its teardown. Both sit well under the suite's --test-timeout so the diagnostic fires
// before node:test's uninformative timeout. For operations that accept an AbortSignal the
// watchdog also CANCELS them when it fires, so a query/transaction that ignored its own
// deadline does not keep running alongside the DROP or pool close that follows.
const IO_DEADLINE_MS = 10_000
const IO_WATCHDOG_MS = 13_000
// version() is the one operation that can spend two silence budgets back to back: a
// primary query that fails as a plain query error (e.g. Oracle's v$version without
// SELECT_CATALOG_ROLE) is retried through the fallback, and each query runs with its
// own firstDataTimeoutMs / idleTimeoutMs of IO_DEADLINE_MS. Two full budgets therefore
// reach ~20s, above the shared 13s watchdog, which would flag a slow-but-valid call as
// hung. version() gets a dedicated watchdog above the combined budget instead.
const VERSION_WATCHDOG_MS = IO_DEADLINE_MS * 2 + 3_000
// Per-call options carrying the watchdog's AbortSignal: the signal is what lets the
// watchdog cancel a query that outlived its own silence deadline.
const execOpts = (signal: AbortSignal): TExecOptions => ({ signal, firstDataTimeoutMs: IO_DEADLINE_MS, idleTimeoutMs: IO_DEADLINE_MS })

// Races a promise against a timer so an operation that never settles fails the test with
// a clear message. The timer is cleared on every path, so a passing run leaves no stray
// timer on the event loop. Used for close(), which has no cancellation knob, so the timer
// is its only bound.
async function withWatchdog<T>(p: Promise<T>, ms: number, message: string): Promise<T> {
	let timer: ReturnType<typeof setTimeout> | undefined
	try {
		return await Promise.race([
			p,
			new Promise<never>((_, reject) => { timer = setTimeout(() => reject(new Error(message)), ms) }),
		])
	} finally {
		if (timer !== undefined) clearTimeout(timer)
	}
}

// How long the watchdog waits, after aborting an operation, for the operation to actually
// settle before giving up. A driver that honours the signal settles at once; one stuck in
// cancel gets this grace. It must stay short enough that the diagnostic still fires before
// node:test's --test-timeout (the 13s watchdog plus this grace stays under 15s).
const ABORT_SETTLE_GRACE_MS = 1_000

// Races an operation against a watchdog that also CANCELS it: the operation runs with an
// AbortSignal, and when the watchdog fires it aborts that signal (so the query/transaction
// is cancelled, not left to keep running alongside the DROP or pool close that follows),
// then waits a bounded grace for the operation to actually stop before failing with the
// diagnostic message. The operation's own settlement wins only while the watchdog has not
// fired - once it has, the diagnostic error is fixed and a late settlement (an abort
// result, or a driver that ignored the abort) cannot overwrite it.
async function withDeadline<T>(run: (signal: AbortSignal) => Promise<T>, ms: number, message: string): Promise<T> {
	const controller = new AbortController()
	let timer: ReturnType<typeof setTimeout> | undefined
	try {
		return await new Promise<T>((resolve, reject) => {
			let watchdogFired = false
			const fail = (): void => reject(new Error(message))
			const op = run(controller.signal)
			timer = setTimeout(() => {
				watchdogFired = true
				controller.abort()
				const grace = setTimeout(fail, ABORT_SETTLE_GRACE_MS)
				op.then(fail, fail).finally(() => clearTimeout(grace))
			}, ms)
			op.then(
				(v) => { if (!watchdogFired) resolve(v) },
				(e) => { if (!watchdogFired) reject(e) },
			)
		})
	} finally {
		if (timer !== undefined) clearTimeout(timer)
	}
}

// Runs a test body that created a scratch table and drops it afterwards, without letting
// a cleanup failure mask the body's own failure: when both fail, node:test would otherwise
// report only the finally-thrown cleanup error. AggregateError preserves both.
export async function withScratchDrop<T>(db: DbConnection, drop: string, body: () => Promise<T>): Promise<T> {
	let bodyFailed = false
	let bodyErr: unknown = null
	try {
		return await body()
	} catch (err) {
		// A body may throw null/undefined, so a separate flag (not bodyErr != null) tells
		// apart a successful body from one that failed with a nullish value.
		bodyFailed = true
		bodyErr = err
		throw err
	} finally {
		let cleanupErr: unknown = null
		try {
			const res = await withDeadline(
				(signal) => db.exec(drop, [], execOpts(signal)),
				IO_WATCHDOG_MS,
				'cleanup DROP did not settle in time',
			)
			if (!res.ok) cleanupErr = new Error(`cleanup DROP failed: ${res.error.message}`)
		} catch (err) {
			// err.message may be a throwing getter and String(err) may throw too; keep the
			// reason via cause so the AggregateError is built without reading either.
			cleanupErr = new Error('cleanup DROP threw', { cause: err })
		}
		if (cleanupErr != null) {
			if (bodyFailed) throw new AggregateError([bodyErr, cleanupErr], 'test body and DROP cleanup both failed')
			throw cleanupErr
		}
	}
}

// CREATE errors whose code means the object ALREADY existed before this attempt. Each
// dialect reports it under its own identifier: pg SQLSTATE 42P07 (duplicate_table), SQL
// Server 2714, Oracle ORA-00955. Firebird is deliberately absent: its no_meta_update
// (335544351) is a generic metadata-update failure (permissions, malformed DDL, ...), not
// proof that the name collides with a pre-existing object, and node-firebird surfaces only
// that top-level code - the nested "table already exists" status item is not preserved.
// Counting it as a duplicate would skip cleanup and leak the table, so Firebird ownership
// is decided by the name instead: scratchName() embeds this run's RUN_ID, so any object
// with our exact scratch name is ours by construction and safe to drop unconditionally.
const ALREADY_EXISTS_CODES = new Set(['42P07', '2714', 'ORA-00955'])

function isAlreadyExists(err: TDbError): boolean {
	return err.code !== undefined && ALREADY_EXISTS_CODES.has(err.code)
}

// Creates a scratch table and ALWAYS cleans it up afterwards, even when the CREATE's
// outcome is ambiguous: if the server created the table but the client saw an error or a
// timeout before the confirmation, the table would otherwise leak. scratchName() embeds
// this run's random RUN_ID, so a table with that exact name is by construction this run's
// object and safe to drop - except after an explicit "already exists", where the object
// predates this attempt and must be left in place. Cleanup runs through the same
// failure-aggregation as withScratchDrop, so a DROP failure never masks the body's error.
async function withScratchTable<T>(db: DbConnection, create: string, drop: string, body: () => Promise<T>): Promise<T> {
	let bodyFailed = false
	let bodyErr: unknown = null
	let alreadyExists = false
	try {
		const created = await withDeadline(
			(signal) => db.exec(create, [], execOpts(signal)),
			IO_WATCHDOG_MS,
			'CREATE did not settle in time',
		)
		if (!created.ok) {
			alreadyExists = isAlreadyExists(created.error)
			throw new Error(`CREATE failed: ${created.error.message}`)
		}
		return await body()
	} catch (err) {
		// A body (or the CREATE) may throw null/undefined, so a separate flag (not
		// bodyErr != null) tells apart a successful run from one that failed with a nullish
		// value - the same reasoning as withScratchDrop.
		bodyFailed = true
		bodyErr = err
		throw err
	} finally {
		// Skip the DROP only after an explicit "already exists": the object is not ours.
		// Every other path - a confirmed CREATE, or an ambiguous error/timeout that may
		// have left our table behind - drops an object we own by name.
		if (!alreadyExists) {
			let cleanupErr: unknown = null
			try {
				const res = await withDeadline(
					(signal) => db.exec(drop, [], execOpts(signal)),
					IO_WATCHDOG_MS,
					'cleanup DROP did not settle in time',
				)
				if (!res.ok) cleanupErr = new Error(`cleanup DROP failed: ${res.error.message}`)
			} catch (err) {
				// err.message may be a throwing getter and String(err) may throw too; keep the
				// reason via cause so the AggregateError is built without reading either.
				cleanupErr = new Error('cleanup DROP threw', { cause: err })
			}
			if (cleanupErr != null) {
				if (bodyFailed) throw new AggregateError([bodyErr, cleanupErr], 'test body and DROP cleanup both failed')
				throw cleanupErr
			}
		}
	}
}

// selectOne returns exactly one row with one column. Every adapter accepts the `:name`
// parameter syntax in exec, execStream and execTxDynamic alike — each translates it to
// its own native form. The returned column name differs per database (v vs V), so the
// value is read through Object.values rather than by name.
export function runDbSuite(name: TProvider, conn: TConnectionParam | null, selectOne: string, makeDml: (table: string) => TDmlScenario, skip: string | false): void {
	if (!conn) {
		test(`${name} (no connection)`, { skip: skip || 'no connection' }, () => {})
		return
	}

	const db = new DbConnection(conn)
	// A second connection for the transaction-persistence checks: the pool behind `db`
	// may hand a re-issued connection back to the very transaction under test, so a
	// verification SELECT through it would read the transaction's own uncommitted writes.
	// A separate DbConnection owns a separate pool, so its SELECT runs on a different
	// physical session and sees only committed state. It is closed with the main pool.
	const verifyDb = new DbConnection(conn)
	// Release the pools after the suite: an idle oracledb pool keeps a ref'd handle
	// alive, so without this the test process never exits cleanly. close() has no
	// deadline knob, so each is bounded independently - a driver that never closes would
	// otherwise hang the whole run instead of failing it.
	after(async () => {
		// Close both pools concurrently, each under its own independent watchdog, and
		// observe both outcomes via allSettled: a db.close() that fails or times out must
		// not skip verifyDb.close() (which would leave its pool alive and hang the process).
		// When both fail, both reasons are preserved in one AggregateError instead of the
		// first failure masking the second.
		const results = await Promise.allSettled([
			withWatchdog(db.close(), IO_WATCHDOG_MS, `${name} pool close did not settle in time`),
			withWatchdog(verifyDb.close(), IO_WATCHDOG_MS, `${name} verify pool close did not settle in time`),
		])
		const failures = results.filter((r): r is PromiseRejectedResult => r.status === 'rejected').map((r) => r.reason)
		if (failures.length === 1) throw failures[0]
		if (failures.length > 1) throw new AggregateError(failures, `${name} pool close failed on both connections`)
	})

	// Each test owns its own scratch table: a stale leftover from one test's failed DROP must
	// not make the next test's CREATE collide. The DML factory receives the fresh name directly,
	// so no string search/replace can rewrite an unrelated identifier or literal. The name stays
	// a dialect-safe identifier of bounded length (Oracle caps unquoted names at 30 chars), and
	// the factory builds the table WITHOUT IF NOT EXISTS so a collision aborts before any write.
	const newTable = (): TDmlScenario & { table: string } => {
		const table = scratchName(`vv_ra_${name}`)
		return { table, ...makeDml(table) }
	}

	test(`${name} ping`, { skip }, async () => {
		const r = await withDeadline((signal) => db.ping(execOpts(signal)), IO_WATCHDOG_MS, `${name} ping did not settle in time`)
		assert.equal(r.ok, true, r.ok ? '' : r.error.message)
	})

	test(`${name} version`, { skip }, async () => {
		const r = await withDeadline((signal) => db.version(execOpts(signal)), VERSION_WATCHDOG_MS, `${name} version did not settle in time`)
		assert.equal(r.ok, true, r.ok ? '' : r.error.message)
		if (r.ok) assert.ok(r.result.length > 0, 'empty version string')
	})

	test(`${name} kind/title/user`, { skip }, () => {
		assert.equal(db.kind(), name)
		assert.ok(db.title().length > 0, 'empty title')
		assert.ok(db.user().length > 0, 'empty user')
	})

	test(`${name} exec with param`, { skip }, async () => {
		const r = await withDeadline((signal) => db.exec(selectOne, [{ name: 'v', value: 'hello' }], execOpts(signal)), IO_WATCHDOG_MS, `${name} exec did not settle in time`)
		assert.equal(r.ok, true, r.ok ? '' : r.error.message)
		if (!r.ok) return
		assert.equal(r.result.length, 1, 'selectOne returns exactly one result set')
		assert.equal(r.result[0]!.rows.length, 1, 'selectOne returns exactly one row')
		const row = r.result[0]!.rows[0] as Record<string, unknown>
		assert.deepEqual(Object.values(row), ['hello'], 'the row must carry exactly the bound value, no extra columns')
	})

	test(`${name} execStream events`, { skip }, async () => {
		const kinds: string[] = []
		let schemaLen = -1
		let rows = 0
		let row: Record<string, unknown> | null = null
		await withDeadline(
			(signal) => db.execStream(selectOne, [{ name: 'v', value: 'hello' }], (ev) => {
				if (ev.kind === 'schema') { kinds.push('schema'); schemaLen = ev.schema.length }
				else if (ev.kind === 'row') { kinds.push('row'); rows++; row = ev.row }
				else if (ev.kind === 'rowsAffected') { kinds.push('rowsAffected') }
				else if (ev.kind === 'finish') { kinds.push('finish'); if (ev.error) kinds.push(`finish(${ev.error.message})`) }
			}, execOpts(signal)),
			IO_WATCHDOG_MS,
			`${name} execStream did not settle in time`,
		)
		assert.deepEqual(kinds, ['schema', 'row', 'finish'])
		assert.equal(schemaLen, 1)
		assert.equal(rows, 1)
		assert.ok(row, 'the stream must deliver a row event')
		assert.deepEqual(Object.values(row!), ['hello'], 'the row must carry exactly the bound value')
	})

	// A committed transaction must actually persist its writes, and a rolled-back one must
	// discard them - a SELECT-only body proves neither. Both insert into the scratch table
	// and verify the row count with a SEPARATE query after the transaction settles.
	test(`${name} execTxDynamic commit persists the row`, { skip }, async () => {
		const { table, create, insert, drop } = newTable()
		await withScratchTable(db, create, drop, async () => {
			const r = await withDeadline((signal) => db.execTxDynamic(async (exec) => {
				const ins = await exec(insert, [])
				assert.equal(ins.rowsAffected, 1)
			}, { timeoutMs: IO_DEADLINE_MS, signal }), IO_WATCHDOG_MS, `${name} execTxDynamic did not settle in time`)
			assert.equal(r.ok, true, r.ok ? '' : r.error.message)
			// Verify on a SEPARATE connection: `db`'s pool may return the very connection
			// the transaction used, whose uncommitted INSERT would then be visible to the
			// COUNT and pass a commit that never happened. verifyDb owns its own pool, so
			// the SELECT runs on a different physical session.
			const sel = await withDeadline((signal) => verifyDb.exec(`SELECT COUNT(*) AS n FROM ${table}`, [], execOpts(signal)), IO_WATCHDOG_MS, `${name} COUNT did not settle in time`)
			assert.equal(sel.ok, true, sel.ok ? '' : sel.error.message)
			if (sel.ok) assert.equal(Number(Object.values(sel.result[0]!.rows[0] as Record<string, unknown>)[0]), 1, 'the committed INSERT must persist')
		})
	})

	test(`${name} execTxDynamic rollback on throw discards the row`, { skip }, async () => {
		const { table, create, insert, drop } = newTable()
		await withScratchTable(db, create, drop, async () => {
			// pg reports the transaction's backend pid so the termination check after the
			// rollback can assert the ORIGINAL session is idle, not "idle in transaction".
			let backendPid: number | undefined
			const r = await withDeadline((signal) => db.execTxDynamic(async (exec) => {
				// The INSERT must really have happened inside the transaction: rowsAffected
				// proves a row was written, and a COUNT through the SAME transactional exec
				// proves the write is visible to the transaction before the rollback. Without
				// either, a no-op INSERT would still throw 'boom' and the post-rollback COUNT
				// of 0 would pass without exercising the rollback at all.
				const ins = await exec(insert, [])
				assert.equal(ins.rowsAffected, 1, 'the tx INSERT must actually insert a row')
				const cnt = await exec(`SELECT COUNT(*) AS n FROM ${table}`, [])
				assert.equal(Number(Object.values(cnt.rows[0] as Record<string, unknown>)[0]), 1, 'the inserted row must be visible inside the transaction')
				if (name === 'pg') {
					const pid = await exec('SELECT pg_backend_pid() AS pid', [])
					backendPid = Number(Object.values(pid.rows[0] as Record<string, unknown>)[0])
				}
				throw new Error('boom')
			}, { timeoutMs: IO_DEADLINE_MS, signal }), IO_WATCHDOG_MS, `${name} execTxDynamic did not settle in time`)
			assert.equal(r.ok, false)
			if (!r.ok) {
				assert.match(r.error.message, /boom/)
				// review2 §2: a throw from the user's callback is the caller's own bug, not a
				// database failure — tell it apart via kind 'user' so retry logic doesn't loop.
				assert.equal(r.error.kind, 'user')
			}
			// Verify on the separate connection (see the commit test) so a pooled re-issue
			// cannot make the uncommitted INSERT appear committed.
			const sel = await withDeadline((signal) => verifyDb.exec(`SELECT COUNT(*) AS n FROM ${table}`, [], execOpts(signal)), IO_WATCHDOG_MS, `${name} COUNT did not settle in time`)
			assert.equal(sel.ok, true, sel.ok ? '' : sel.error.message)
			if (sel.ok) assert.equal(Number(Object.values(sel.result[0]!.rows[0] as Record<string, unknown>)[0]), 0, 'the rolled-back INSERT must not persist')
			// A COUNT of 0 is also what an OPEN transaction looks like from another session
			// (pg): an uncommitted row is invisible everywhere. So prove the rollback actually
			// CLOSED the transaction on the original session - pg_stat_activity must show its
			// backend as idle, not "idle in transaction".
			if (name === 'pg' && backendPid !== undefined) {
				const st = await withDeadline((signal) => verifyDb.exec(`SELECT state FROM pg_stat_activity WHERE pid = ${backendPid}`, [], execOpts(signal)), IO_WATCHDOG_MS, `${name} pg_stat_activity did not settle in time`)
				assert.equal(st.ok, true, st.ok ? '' : st.error.message)
				if (st.ok) {
					assert.equal(st.result[0]!.rows.length, 1, 'the transaction backend must still be alive (idle in the pool)')
					assert.equal(Object.values(st.result[0]!.rows[0] as Record<string, unknown>)[0], 'idle', 'the original session must have no active transaction')
				}
			}
		})
	})

	// review2 §2: a statement that fails inside the transaction is a 'query' error even
	// though it bubbles through the user's callback (which does not catch it).
	test(`${name} execTxDynamic query error is kind query`, { skip }, async () => {
		const r = await withDeadline((signal) => db.execTxDynamic(async (exec) => {
			await exec('SELECT * FROM', [])
		}, { timeoutMs: IO_DEADLINE_MS, signal }), IO_WATCHDOG_MS, `${name} execTxDynamic did not settle in time`)
		assert.equal(r.ok, false)
		if (!r.ok) assert.equal(r.error.kind, 'query')
	})

	// review2 2.11: a placeholder with no matching param must fail fast with a clear
	// "param not found" - mssql and ora used to send the undeclared variable to the
	// server instead and answer with a DB error that does not name the missing param.
	test(`${name} exec missing param fails fast`, { skip }, async () => {
		const r = await withDeadline((signal) => db.exec(selectOne, [], execOpts(signal)), IO_WATCHDOG_MS, `${name} exec did not settle in time`)
		assert.equal(r.ok, false)
		if (!r.ok) assert.match(r.error.message, /param not found/)
	})

	// review2 §2.3: DML streams an empty schema, then a rowsAffected count, then
	// finish - never a row - and exec() exposes the same count on its buffered result.
	test(`${name} rowsAffected on DML`, { skip }, async () => {
		const { table, create, insert, update, del, drop } = newTable()
		const collect = async (sql: string) => {
			const kinds: string[] = []
			let count = -1
			let schemaLen = -1
			await withDeadline((signal) => db.execStream(sql, [], (ev) => {
				if (ev.kind === 'schema') { kinds.push('schema'); schemaLen = ev.schema.length }
				else if (ev.kind === 'row') kinds.push('row')
				else if (ev.kind === 'rowsAffected') { kinds.push('rowsAffected'); count = ev.count }
				else if (ev.kind === 'finish') { kinds.push('finish'); if (ev.error) kinds.push(`finish(${ev.error.message})`) }
			}, execOpts(signal)), IO_WATCHDOG_MS, `${name} DML did not settle in time`)
			return { kinds, count, schemaLen }
		}

		await withScratchTable(db, create, drop, async () => {
			const ins = await collect(insert)
			assert.deepEqual(ins.kinds, ['schema', 'rowsAffected', 'finish'])
			assert.equal(ins.count, 1)
			assert.equal(ins.schemaLen, 0, 'DML must stream an empty schema')

			const upd = await collect(update)
			assert.deepEqual(upd.kinds, ['schema', 'rowsAffected', 'finish'])
			assert.equal(upd.count, 1)
			assert.equal(upd.schemaLen, 0, 'DML must stream an empty schema')

			const dl = await collect(del)
			assert.deepEqual(dl.kinds, ['schema', 'rowsAffected', 'finish'])
			assert.equal(dl.count, 1)
			assert.equal(dl.schemaLen, 0, 'DML must stream an empty schema')

			const reIns = await withDeadline((signal) => db.exec(insert, [], execOpts(signal)), IO_WATCHDOG_MS, `${name} re-INSERT did not settle in time`)
			assert.equal(reIns.ok, true, reIns.ok ? '' : reIns.error.message)
			if (reIns.ok) assert.equal(reIns.result[0]?.rowsAffected, 1)
		})
	})

	// review4 §3.3/§3.2: a DML statement inside a transaction reports rowsAffected exactly
	// as exec/execStream do, and the callback's resolved value comes back as result. §3.3
	// unified the contract across all four dialects: DML reports rowsAffected, a SELECT
	// leaves it unset (its row count is not a "rows affected" count).
	test(`${name} execTxDynamic reports rowsAffected for DML and returns the value`, { skip }, async () => {
		const { table, create, insert, update, del, drop } = newTable()
		await withScratchTable(db, create, drop, async () => {
			const r = await withDeadline((signal) => db.execTxDynamic<number>(async (exec) => {
				const ins = await exec(insert, [])
				assert.equal(ins.rowsAffected, 1, 'tx INSERT must report rowsAffected')
				const upd = await exec(update, [])
				assert.equal(upd.rowsAffected, 1, 'tx UPDATE must report rowsAffected')
				const sel = await exec(selectOne, [{ name: 'v', value: 'x' }])
				assert.equal(sel.rowsAffected, undefined, 'tx SELECT must not report rowsAffected')
				// reviewN #24: rowsAffected is not enough - the tx SELECT must actually return
				// the bound value. Exactly one row carrying exactly one column 'x' (read by
				// value, not column name, since the name's case differs per dialect).
				assert.equal(sel.rows.length, 1, 'tx SELECT must return exactly one row')
				assert.deepEqual(Object.values(sel.rows[0]), ['x'], 'tx SELECT must return the bound value as its single column')
				const dl = await exec(del, [])
				assert.equal(dl.rowsAffected, 1, 'tx DELETE must report rowsAffected')
				return 42
			}, { timeoutMs: IO_DEADLINE_MS, signal }), IO_WATCHDOG_MS, `${name} execTxDynamic did not settle in time`)
			assert.equal(r.ok, true, r.ok ? '' : r.error.message)
			if (r.ok) assert.equal(r.result, 42, 'tx value must come back as result')
		})
	})
}
