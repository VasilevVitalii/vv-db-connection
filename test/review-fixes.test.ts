import { test } from 'node:test'
import assert from 'node:assert/strict'
import { EventEmitter } from 'node:events'
import { createRequire } from 'node:module'
import oracledb from 'oracledb'
import { Pool, type PoolClient } from 'pg'
import { DbConnection } from '../src/index'
import { assertOraPool, assertTimeoutMs, withTxTimeout } from '../src/db/helpers'
import { mapPlaceholders, SQL_ATOM_MSSQL } from '../src/db/placeholders'
import { FbAdapter, buildQuery } from '../src/db/adapters/fb'
import { MssqlAdapter } from '../src/db/adapters/mssql'
import { OraAdapter, isRowQuery } from '../src/db/adapters/ora'
import { PgAdapter, toSchema } from '../src/db/adapters/pg'
import { pgCatalog } from '../src/meta/pg'
import { mssqlCatalog } from '../src/meta/mssql'
import { oraCatalog } from '../src/meta/ora'
import { fbCatalog } from '../src/meta/fb'
import type { DbConnection as DbConnectionType } from '../src/db'
import type { TConnFb, TConnMssql, TConnOra, TConnPg, TConnectionParam } from '../src/db/connection'
import type { IDbAdapter, TDbError, TDbStreamEvent, TResult } from '../src/db/types'

const pgConn = (): TConnPg => ({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' })
const mssqlConn = (): TConnMssql => ({ kind: 'mssql', server: 'x', auth: { kind: 'mssql', user: 'u', password: 'p' } })
const oraConn = (): TConnOra => ({ kind: 'ora', host: 'h', port: 1521, service: 's', user: 'u', password: 'p' })
const fbConn = (): TConnFb => ({ kind: 'fb', host: '127.0.0.1', database: '/tmp/x.fdb', user: 'u', password: 'p' })

// --- 1. Oracle pool sizing compares the effective pair ------------------------------------

test('ora: poolMin is checked against the effective poolMax default', () => {
	assert.throws(() => assertOraPool({ poolMin: 5 }), TypeError)
	assert.throws(() => new OraAdapter({ ...oraConn(), poolMin: 5 }), TypeError)
	assert.throws(() => new DbConnection({ ...oraConn(), poolMin: 5 }), TypeError)
	assert.doesNotThrow(() => assertOraPool({ poolMin: 4 }))
	assert.doesNotThrow(() => assertOraPool({ poolMin: 5, poolMax: 8 }))
})

// --- 2. External abort after COMMIT is ambiguous ------------------------------------------

test('withTxTimeout: an external abort during the commit phase carries COMMIT_ABORTED', async () => {
	const ac = new AbortController()
	const r = await withWatchdog(withTxTimeout<unknown>(undefined, async (signal, armCommitDeadline, commitConfirmed) => {
		armCommitDeadline()
		// A synchronous handler of the internal abort re-enters commitConfirmed(): the
		// COMMIT phase is read and fixed before abort() notifies subscribers, so this
		// must NOT downgrade COMMIT_ABORTED into a plain ABORTED.
		signal.addEventListener('abort', () => commitConfirmed(), { once: true })
		ac.abort(new Error('cancel mid-commit'))
		await new Promise<never>(() => {})
		return { ok: true as const, result: undefined }
	}, ac.signal), 2_000, 'the commit-phase abort did not settle in time')
	assert.equal(r.ok, false)
	if (!r.ok) {
		assert.equal(r.error.kind, 'aborted')
		assert.equal(r.error.code, 'COMMIT_ABORTED')
	}
})

test('withTxTimeout: an external abort before the commit phase keeps the plain ABORTED code', async () => {
	const ac = new AbortController()
	const p = withTxTimeout(undefined, async (signal) => {
		await new Promise<void>((resolve) => signal.addEventListener('abort', () => resolve(), { once: true }))
		return { ok: true as const, result: 1 }
	}, ac.signal)
	ac.abort(new Error('cancel before commit'))
	const res = await withWatchdog(p, 2_000, 'the pre-commit abort did not settle in time')
	assert.equal(res.ok, false)
	if (!res.ok) {
		assert.equal(res.error.kind, 'aborted')
		assert.equal(res.error.code, 'ABORTED')
	}
})

// --- 3. Deadlines above the setTimeout range are rejected ---------------------------------

test('assertTimeoutMs rejects a deadline above the setTimeout 32-bit limit', async () => {
	assert.throws(() => assertTimeoutMs('x', 2_147_483_648), { name: 'TypeError', message: /non-negative integer number of milliseconds/ })
	assert.doesNotThrow(() => assertTimeoutMs('x', 2_147_483_647))
	const db = new DbConnection(pgConn())
	await assert.rejects(() => db.execStream('SELECT 1', [], () => {}, { firstDataTimeoutMs: 2_147_483_648 }), TypeError)
})

// --- 4. version/ping/execTxDynamic honour a cancel during the adapter load ----------------

test('version/ping/execTxDynamic end as aborted when the signal aborts during the adapter load', async () => {
	type TCall = (db: DbConnection, signal: AbortSignal) => Promise<TResult<unknown, TDbError>>
	const calls: TCall[] = [
		(db, signal) => db.version({ signal }),
		(db, signal) => db.ping({ signal }),
		(db, signal) => db.execTxDynamic(async () => {}, { signal }),
	]
	for (const call of calls) {
		const db = new DbConnection(pgConn())
		let started!: () => void
		const loadStarted = new Promise<void>((resolve) => { started = resolve })
		;(db as unknown as { _adapter: () => Promise<IDbAdapter> })._adapter = async () => {
			started()
			await new Promise<never>(() => {})
			throw new Error('unreachable')
		}
		const ac = new AbortController()
		const p = call(db, ac.signal)
		// Attach the rejection handler immediately: an early rejection (before _adapter()
		// runs) must be observed here, or it surfaces as an unhandledRejection while the
		// test waits on loadStarted. Raced into the barrier wait, an early settle fails the
		// test with the call's own outcome instead of a loadStarted timeout.
		void p.catch(() => {})
		await withWatchdog(
			Promise.race([
				loadStarted.then(() => true),
				p.then(() => false),
			]).then((loaded) => {
				if (!loaded) throw new Error('the call settled before the adapter load started')
			}),
			2_000,
			'the adapter load never started',
		)
		ac.abort()
		const r = await withWatchdog(p, 2_000, 'the aborted call did not settle in time')
		assert.equal(r.ok, false)
		assert.equal((r.error as TDbError).kind, 'aborted')
	}
})

// --- 5. MSSQL bracket identifiers allow the ]] escape -------------------------------------

test('mssql: a ]] pair inside a bracket-quoted identifier keeps the following colon as text', () => {
	const toAt = (name: string): string => `@${name}`
	assert.equal(
		mapPlaceholders('SELECT [a]]b:c] AS x, :v', toAt, undefined, SQL_ATOM_MSSQL),
		'SELECT [a]]b:c] AS x, @v',
	)
	// The plain form still works.
	assert.equal(mapPlaceholders('SELECT [a:b] AS x, :v', toAt, undefined, SQL_ATOM_MSSQL), 'SELECT [a:b] AS x, @v')
})

// --- 6. fb EXECUTE BLOCK header recognition skips comments --------------------------------

test('fb: EXECUTE BLOCK is recognised with comments around its keywords', () => {
	const { sql, values } = buildQuery(
		'/* c */ EXECUTE /* c */ BLOCK (p INTEGER = :p) RETURNS (r INTEGER) AS DECLARE VARIABLE x INTEGER; BEGIN r = :p; x = :x; END',
		[{ name: 'p', value: 7 }],
	)
	assert.equal(
		sql,
		'/* c */ EXECUTE /* c */ BLOCK (p INTEGER = ?) RETURNS (r INTEGER) AS DECLARE VARIABLE x INTEGER; BEGIN r = :p; x = :x; END',
	)
	assert.deepEqual(values, [7])
})

// --- 7. fb attach without a connection is rejected ----------------------------------------

const fbLive = createRequire(import.meta.url)('node-firebird') as {
	connection?: unknown
	attach: (options: unknown, callback: (err: unknown, db: unknown) => void) => void
}

test('fb: an attach that answers with neither an error nor a connection is rejected', async (t) => {
	t.mock.method(fbLive, 'attach', (_options: unknown, cb: (err: unknown, db: unknown) => void) => { cb(null, undefined) })
	const adapter = new FbAdapter(fbConn())
	const events: TDbStreamEvent[] = []
	await withWatchdog(adapter.execStream('SELECT 1 FROM rdb$database', [], (e) => events.push(e)), 2_000, 'the fb attach did not settle in time')
	assert.equal(events.length, 1)
	const fin = events[0] as { kind: 'finish'; error?: TDbError }
	assert.equal(fin.kind, 'finish')
	assert.equal(fin.error?.kind, 'connect')
})

// --- 8. mssql rejected streaming query promise --------------------------------------------

class RejectingRequest extends EventEmitter {
	stream = false
	input(): void {}
	query(): Promise<never> { return Promise.reject(new Error('stream boom')) }
	batch(): Promise<never> { return Promise.reject(new Error('stream boom')) }
}

test('mssql: a rejected streaming query promise still ends the call with one finish', async () => {
	const req = new RejectingRequest()
	// Model a connection the request has already borrowed: a query() rejection with no
	// 'error'/'done' event must still release that slot (hardStop -> conn.close()), and
	// exactly once - the settle() guard must stop any later event from closing it again.
	let closes = 0
	;(req as unknown as { _currentRequest: { connection: { close(): void } } })._currentRequest = {
		connection: { close: () => { closes += 1 } },
	}
	const adapter = new MssqlAdapter(mssqlConn())
	;(adapter as unknown as { _pool: unknown })._pool = { connect: async () => ({ request: () => req }) }
	const events: TDbStreamEvent[] = []
	await withWatchdog(adapter.execStream('SELECT 1 AS x', [], (e) => events.push(e)), 2_000, 'the mssql stream did not settle in time')
	assert.equal(events.length, 1)
	const fin = events[0] as { kind: 'finish'; error?: TDbError }
	assert.equal(fin.kind, 'finish')
	assert.equal(fin.error?.kind, 'query')
	assert.equal(fin.error?.message, 'stream boom')
	assert.equal(closes, 1, 'a rejection without error/done must release the borrowed connection exactly once')
	// A late 'done' arriving after the rejection already settled the stream must not
	// re-run the tail: the settle() guard keeps the borrowed connection from being closed
	// again and the consumer from receiving a second finish.
	req.emit('done')
	assert.equal(closes, 1, 'a late done after the stream settled must not close the connection again')
	assert.equal(events.length, 1, 'a late done after the stream settled must not emit a second finish')
})

// The reverse order of the test above: the stream settles via 'done' first, and only then
// does the still-pending query() promise reject. The settle() guard must swallow that late
// rejection without re-running the tail - no second close, no second finish.
test('mssql: a late query() rejection after done does not close again or emit a second finish', async () => {
	let rejectQuery!: (err: unknown) => void
	let queryEntered!: () => void
	const queryEnteredP = new Promise<void>((resolve) => { queryEntered = resolve })
	const queryPromise = new Promise<never>((_, reject) => { rejectQuery = reject })
	class ControlledRequest extends EventEmitter {
		stream = false
		input(): void {}
		query(): Promise<never> { queryEntered(); return queryPromise }
		batch(): Promise<never> { queryEntered(); return queryPromise }
	}
	const req = new ControlledRequest()
	let closes = 0
	;(req as unknown as { _currentRequest: { connection: { close(): void } } })._currentRequest = {
		connection: { close: () => { closes += 1 } },
	}
	const adapter = new MssqlAdapter(mssqlConn())
	;(adapter as unknown as { _pool: unknown })._pool = { connect: async () => ({ request: () => req }) }
	const events: TDbStreamEvent[] = []
	const run = adapter.execStream('SELECT 1 AS x', [], (e) => events.push(e))
	// Attach the rejection handler IMMEDIATELY: if execStream() rejects before the
	// query() entry below is awaited, that rejection must be observed here, or it
	// surfaces as an unhandledRejection while the test waits on queryEnteredP. The run is
	// raced into the barrier wait, so a stream that settles before entering
	// request.query() fails the test with its own outcome instead of a timeout.
	void run.catch(() => {})
	// The stream must finish via 'done' while the query() promise is still pending.
	await withWatchdog(
		Promise.race([
			queryEnteredP.then(() => true),
			run.then(() => false),
		]).then((entered) => {
			if (!entered) throw new Error('the stream settled before request.query() was entered')
		}),
		2_000,
		'the request.query() call was never entered',
	)
	req.emit('done')
	await withWatchdog(run, 2_000, 'the mssql stream did not settle on done')
	assert.equal(events.length, 1)
	assert.equal((events[0] as { kind: string }).kind, 'finish')
	assert.equal((events[0] as { kind: 'finish'; error?: TDbError }).error, undefined, 'a clean done settles the stream without an error')
	assert.equal(closes, 0, 'a clean done settles the stream without closing the connection')

	// Now reject the still-pending query() promise: the settle() guard must swallow the
	// late rejection without re-running the tail.
	rejectQuery(new Error('late boom'))
	await new Promise<void>((resolve) => setImmediate(resolve))
	assert.equal(closes, 0, 'a late query() rejection after done must not close the connection')
	assert.equal(events.length, 1, 'a late query() rejection after done must not emit a second finish')
})

// --- 9. ora: comments after an opening paren; rows on res.resultSet -----------------------

test('ora: isRowQuery skips comments after an opening paren', () => {
	assert.equal(isRowQuery('(/* c */ SELECT 1 FROM dual)'), true)
	assert.equal(isRowQuery('( -- c\n WITH x AS (SELECT 1 AS a) SELECT a FROM x)'), true)
	assert.equal(isRowQuery('(/* c */ UPDATE t SET x = 1)'), false)
})

test('ora: rows returned on res.resultSet by the execute path are emitted, not dropped', async (t) => {
	let closed = 0
	let connClosed = 0
	let commits = 0
	let rowsRead = 0
	let eof = false
	let eofAtClose = false
	let rowsReadAtClose = 0
	let commitAfterRead = false
	let commitAfterClose = false
	let connCloseAfterClose = false
	let cursorCloseSettled = false
	let executeOpts: { autoCommit?: boolean } | undefined
	// The adapter must await the cursor close before it commits and hands the connection
	// back to the pool. A close() that bumps a counter synchronously would pass a "was
	// closed" check even without the await, so its completion is held on a barrier: while
	// the barrier is down the stream must neither settle nor release the connection. The
	// barrier is always opened in the finally so a failing check cannot leave the stream
	// unfinished.
	let releaseCursor!: () => void
	const cursorGate = new Promise<void>((resolve) => { releaseCursor = resolve })
	let closeEntered!: () => void
	const closeEnteredP = new Promise<void>((resolve) => { closeEntered = resolve })
	const fakeConn = {
		break: () => Promise.resolve(),
		close: () => { connClosed += 1; connCloseAfterClose = cursorCloseSettled; return Promise.resolve() },
		commit: () => { commits += 1; commitAfterRead = eof && rowsRead === 3; commitAfterClose = cursorCloseSettled; return Promise.resolve() },
		queryStream: () => { throw new Error('not a row query') },
		execute: async (_sql: string, _binds: unknown, opts: { autoCommit?: boolean }) => {
			executeOpts = opts
			return {
				resultSet: {
					metaData: [{ name: 'V', dbTypeName: 'VARCHAR2' }],
					getRows: (() => {
						let n = 0
						const pages = [[{ V: 1 }, { V: 2 }], [{ V: 3 }], []]
						return async () => {
							const page = pages[Math.min(n, pages.length - 1)]
							n += 1
							rowsRead += page.length
							if (page.length === 0) eof = true
							return page
						}
					})(),
					close: async () => {
						closed += 1
						// Record the read state at the moment close() is entered: the adapter
						// must have reached EOF before it starts closing the cursor, or a
						// "close early, read after" regression would pass the assertions below
						// unnoticed.
						eofAtClose = eof
						rowsReadAtClose = rowsRead
						closeEntered()
						await cursorGate
						// Mark close() as settled so the commit()/conn.close() mocks below can
						// record whether the awaited cursor close had completed by the time they
						// ran: COMMIT and the connection hand-back must both follow it.
						cursorCloseSettled = true
						},
				},
				rowsAffected: undefined,
				implicitResults: undefined,
				outBinds: undefined,
			}
		},
	}
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} }))

	const adapter = new OraAdapter(oraConn())
	const events: Array<{ kind: string; schema?: Array<{ name: string }>; row?: Record<string, unknown> }> = []
	let finished = false
	const run = adapter.execStream('UPDATE t SET x = 1', [], (e) => {
		events.push(e as { kind: string })
		if (e.kind === 'finish') finished = true
	})
	// Attach the rejection handler IMMEDIATELY: an early stream rejection (before the
	// close barrier below is reached) must be observed here, or it surfaces as an
	// unhandledRejection. The rejection is still re-thrown by the cleanup wait below, so
	// the test still fails on it.
	void run.catch(() => {})
	let bodyFailed = false
	let bodyErr: unknown = null
	try {
		await withWatchdog(closeEnteredP, 2_000, 'the cursor close was never reached')
		// Skip one event-loop turn while the close barrier stays DOWN: an adapter that only
		// defers COMMIT / connection return to the next microtask (instead of awaiting
		// close()) would have run them by now, and the checks below must catch it.
		await new Promise<void>((resolve) => setImmediate(resolve))
		assert.equal(closed, 1, 'the cursor close must be entered exactly once')
		assert.equal(eofAtClose, true, 'the cursor must be closed only after the read reached EOF')
		assert.equal(rowsReadAtClose, 3, 'the cursor must be closed only after all three rows were read')
		assert.equal(finished, false, 'the stream must not settle before the awaited cursor close completes')
		assert.equal(commits, 0, 'COMMIT must not run before the awaited cursor close completes')
		assert.equal(connClosed, 0, 'the connection must not return to the pool before the awaited cursor close completes')
	} catch (err) {
		// The body may throw null/undefined, so a separate flag (not bodyErr != null)
		// tells apart a successful body from one that failed with a nullish value.
		bodyFailed = true
		bodyErr = err
		throw err
	} finally {
		// Open the cursor barrier and wait for the stream to finish, so the mock is never
		// restored while the stream still holds the fake connection. Bounded so a stuck
		// stream fails the test instead of hanging it. A cleanup failure must not mask the
		// body's own failure: when both fail, aggregate them.
		let cleanupFailed = false
		let cleanupErr: unknown = null
		try {
			releaseCursor()
			await withWatchdog(run, 2_000, 'the ResultSet read+commit did not settle in time')
		} catch (err) {
			cleanupFailed = true
			cleanupErr = err
		}
		if (cleanupFailed) {
			if (bodyFailed) throw new AggregateError([bodyErr, cleanupErr], 'test body and stream cleanup both failed')
			throw cleanupErr
		}
	}

	assert.deepEqual(events.map((e) => e.kind), ['schema', 'row', 'row', 'row', 'finish'])
	assert.equal(events[0]!.schema?.[0]?.name, 'V')
	assert.deepEqual(events[1]!.row, { V: 1 })
	assert.deepEqual(events[2]!.row, { V: 2 })
	assert.deepEqual(events[3]!.row, { V: 3 })
	assert.equal(closed, 1, 'the returned ResultSet must be closed')
	assert.equal(connClosed, 1, 'the connection must return to the pool once after the cursor close completes')
	assert.equal(connCloseAfterClose, true, 'the connection must return to the pool only after the awaited cursor close completed')
	assert.equal(commits, 1, 'the DML path must commit exactly once after reading the result set')
	assert.equal(commitAfterRead, true, 'commit must run only after the empty page signals the end of the rows')
	assert.equal(commitAfterClose, true, 'COMMIT must run only after the awaited cursor close completed')
	assert.equal(executeOpts?.autoCommit, false, 'the DML path must execute with autoCommit OFF')
	assert.equal((events[4] as unknown as { error?: unknown }).error, undefined, 'a clean read+commit must finish without an error')
})

// --- 10. pg typmod decoding for bit/varbit and a negative numeric scale -------------------

test('pg: toSchema decodes bit/varbit length and a negative numeric scale', () => {
	const field = (name: string, dataTypeID: number, dataTypeModifier: number) => ({
		name, tableID: 0, columnID: 0, dataTypeID, dataTypeSize: -1, dataTypeModifier, format: 'text' as const,
	})
	const schema = toSchema([
		field('b', 1560, 8),
		field('vb', 1562, 3),
		field('n', 1700, ((2 << 16) | (-3 & 0x7ff)) + 4),
		field('v', 1043, 24),
	])
	assert.equal(schema[0]!.len, 8)
	assert.equal(schema[1]!.len, 3)
	assert.equal(schema[2]!.precision, 2)
	assert.equal(schema[2]!.scale, -3)
	assert.equal(schema[3]!.len, 20)
})

// --- 11. pg COMMIT answered with the ROLLBACK tag -----------------------------------------

test('pg: a COMMIT answered with the ROLLBACK tag is reported as a tx error', async (t) => {
	const fakeClient = {
		on(): void {},
		removeListener(): void {},
		release(): void {},
		connection: { stream: { destroy(): void {} } },
		query: async (arg: unknown): Promise<unknown> => {
			const text = typeof arg === 'string' ? arg : (arg as { text?: string }).text
			return { rows: [], rowCount: null, command: text === 'COMMIT' ? 'ROLLBACK' : text }
		},
	}
	t.mock.method(Pool.prototype, 'connect', async () => fakeClient as unknown as PoolClient)

	const adapter = new PgAdapter(pgConn())
	const r = await withWatchdog(adapter.execTxDynamic(async () => {}), 2_000, 'the transaction did not settle in time')
	assert.equal(r.ok, false)
	if (!r.ok) {
		assert.equal(r.error.kind, 'tx')
		assert.equal(r.error.code, 'COMMIT_ROLLED_BACK')
	}
})

// --- 12. a saved exec rejects after the callback returns ---------------------------------

test('pg: a saved exec rejects after the callback returns without touching the driver', async (t) => {
	const queries: unknown[] = []
	const fakeClient = {
		on(): void {},
		removeListener(): void {},
		release(): void {},
		connection: { stream: { destroy(): void {} } },
		query: async (arg: unknown): Promise<unknown> => {
			const text = typeof arg === 'string' ? arg : (arg as { text?: string }).text
			queries.push(text)
			return { rows: [], rowCount: null, command: text }
		},
	}
	t.mock.method(Pool.prototype, 'connect', async () => fakeClient as unknown as PoolClient)

	const adapter = new PgAdapter(pgConn())
	let saved: ((query: string, params: unknown[]) => Promise<unknown>) | undefined
	const r = await withWatchdog(adapter.execTxDynamic(async (exec) => {
		saved = exec as unknown as (query: string, params: unknown[]) => Promise<unknown>
	}), 2_000, 'the transaction did not settle in time')
	assert.equal(r.ok, true)
	const afterCommit = queries.length // BEGIN + COMMIT already sent
	let lateErr: unknown
	try {
		await withWatchdog(saved!('SELECT 1', []), 2_000, 'a saved exec must reject in time')
		assert.fail('a late exec must reject')
	} catch (err) {
		lateErr = err
	}
	assert.equal((lateErr as { kind?: string }).kind, 'tx')
	assert.match(String((lateErr as { message?: string }).message ?? lateErr), /transaction is closed/)
	assert.equal(queries.length, afterCommit, 'the late call must not reach the driver')
})

// Races a promise against a watchdog timer so a broken adapter fails the test instead of
// hanging it. The timer is cleared on every path (settled or timed out), so a passing run
// never leaves a stray timer on the event loop.
async function withWatchdog<T>(p: Promise<T>, ms: number, message: string): Promise<T> {
	let timer!: ReturnType<typeof setTimeout>
	try {
		return await Promise.race([
			p,
			new Promise<never>((_, reject) => { timer = setTimeout(() => reject(new Error(message)), ms) }),
		])
	} finally {
		clearTimeout(timer)
	}
}

// A saved exec must also be unusable while COMMIT is still in flight, not just after the
// transaction settles: the adapter closes it before sending COMMIT, so a late call cannot
// run a statement on a connection that is about to be released.
test('pg: a saved exec rejects while COMMIT is in flight, without touching the driver', async (t) => {
	let releaseCommit!: () => void
	const commitGate = new Promise<void>((resolve) => { releaseCommit = resolve })
	let enteredCommit!: () => void
	const enteredCommitP = new Promise<void>((resolve) => { enteredCommit = resolve })
	let runSettled = false
	const queries: unknown[] = []
	const fakeClient = {
		on(): void {},
		removeListener(): void {},
		release(): void {},
		connection: { stream: { destroy(): void {} } },
		query: async (arg: unknown): Promise<unknown> => {
			const text = typeof arg === 'string' ? arg : (arg as { text?: string }).text
			queries.push(text)
			if (text === 'COMMIT') { enteredCommit(); await commitGate }
			return { rows: [], rowCount: null, command: text }
		},
	}
	t.mock.method(Pool.prototype, 'connect', async () => fakeClient as unknown as PoolClient)

	const adapter = new PgAdapter(pgConn())
	let saved: ((query: string, params: unknown[]) => Promise<unknown>) | undefined
	const run = adapter.execTxDynamic(async (exec) => {
		saved = exec as unknown as (query: string, params: unknown[]) => Promise<unknown>
	})
	// Track settlement so a transaction that completes before COMMIT is entered can be
	// flagged as a bug: the probe below only means something while COMMIT is in flight.
	void run.then(() => { runSettled = true }, () => { runSettled = true })
	let bodyFailed = false
	let bodyErr: unknown = null
	try {
		// Wait until COMMIT has been issued, signalled by the mock rather than polled over
		// an arbitrary number of setImmediate() turns, and bounded so a broken adapter
		// fails the test instead of hanging it.
		await withWatchdog(enteredCommitP, 2_000, 'COMMIT was not issued in time')
		assert.ok(!runSettled, 'the transaction must still be inside COMMIT while the saved exec is probed')
		const before = queries.length
		let lateErr: unknown
		try {
			await withWatchdog(saved!('SELECT 1', []), 2_000, 'a saved exec during COMMIT did not reject in time')
			assert.fail('a saved exec during COMMIT must reject')
		} catch (err) {
			lateErr = err
		}
		assert.equal((lateErr as { kind?: string }).kind, 'tx')
		// Re-check settlement AFTER the async saved exec rejected, while COMMIT is still
		// blocked: a transaction that completed during the probe would have settled by now
		// and must fail here, not pass on the pre-probe check above.
		assert.ok(!runSettled, 'the transaction must still be inside COMMIT after the saved exec rejected')
		assert.equal(queries.length, before, 'the in-commit call must not reach the driver')
	} catch (err) {
		// A body may throw null/undefined, so a separate flag (not bodyErr != null) tells
		// apart a successful body from one that failed with a nullish value.
		bodyFailed = true
		bodyErr = err
		throw err
	} finally {
		// Open the COMMIT barrier and wait for the transaction to finish, so the mock is
		// never restored while a still-running COMMIT holds the fake client. Bounded so a
		// stuck COMMIT fails the test instead of hanging it. A cleanup failure must not
		// mask the body's own failure: when both fail, aggregate them like withScratchDrop.
		let cleanupFailed = false
		let cleanupErr: unknown = null
		try {
			releaseCommit()
			await withWatchdog(run, 2_000, 'the transaction did not finish after the COMMIT barrier was opened')
		} catch (err) {
			// `run` may reject with null/undefined, so a separate flag (not cleanupErr != null)
			// tells apart a successful cleanup from one that failed with a nullish value -
			// otherwise a nullish rejection is silently dropped and a concurrent body failure
			// would hide it from the AggregateError.
			cleanupFailed = true
			cleanupErr = err
		}
		if (cleanupFailed) {
			if (bodyFailed) throw new AggregateError([bodyErr, cleanupErr], 'test body and transaction cleanup both failed')
			throw cleanupErr
		}
	}
	const r = await run
	assert.equal(r.ok, true)
})

// --- meta tests helper --------------------------------------------------------------------

function captureDb(rowsFor: (statement: string) => Record<string, unknown>[]): {
	db: DbConnectionType
	statements: string[]
	calls: Array<{ statement: string; params: unknown[] }>
} {
	const statements: string[] = []
	const calls: Array<{ statement: string; params: unknown[] }> = []
	const db = {
		exec: async (statement: string, params?: unknown[]): Promise<TResult<Array<{ schema: never[]; rows: Record<string, unknown>[] }>, TDbError>> => {
			statements.push(statement)
			calls.push({ statement, params: params ?? [] })
			return { ok: true, result: [{ schema: [], rows: rowsFor(statement) }] }
		},
	} as unknown as DbConnectionType
	return { db, statements, calls }
}

// --- 13. listConstraints filters to the requested type ------------------------------------

test('meta: listConstraints returns only the requested type (pg)', async () => {
	const pg = captureDb((statement) => {
		if (statement.includes("con.contype IN ('p','u')")) {
			return [
				{ name: 'pk_t', type: 'p', column_name: 'id' },
				{ name: 'uq_t', type: 'u', column_name: 'x' },
			]
		}
		return []
	})
	const r = await pgCatalog.listConstraints(pg.db, { schema: null, table: 't', type: 'primary_key' })
	assert.equal(r.ok, true)
	if (r.ok) assert.deepEqual(r.result.map((c) => c.name), ['pk_t'])
})

// --- 14. prototype members as unknown kinds -----------------------------------------------

test('meta: an unknown kind named after a prototype member still answers through TResult', async () => {
	for (const kind of ['constructor', 'toString', 'hasOwnProperty']) {
		const db = new DbConnection({ kind } as unknown as TConnectionParam)
		const r = await db.meta.listTables()
		assert.equal(r.ok, false)
		if (!r.ok) assert.equal(r.error.kind, 'connect')
	}
})

// --- 15. describeTable restricts the head query to tables/views/external tables ------------

test('meta: describeTable only accepts tables/views/external tables in its head query', async () => {
	const pg = captureDb(() => [])
	const r = await pgCatalog.describeTable(pg.db, { schema: null, table: 't' })
	assert.equal(r.ok, false)
	if (!r.ok) assert.equal(r.error.code, 'NO_SUCH_TABLE')
	assert.ok(pg.statements.some((s) => /relkind IN \('r','p','f','v','m'\)/.test(s)))

	const ms = captureDb(() => [])
	const r2 = await mssqlCatalog.describeTable(ms.db, { schema: null, table: 't' })
	assert.equal(r2.ok, false)
	if (!r2.ok) assert.equal(r2.error.code, 'NO_SUCH_TABLE')
	assert.ok(ms.statements.some((s) => /o\.type IN \('U','V','ET'\)/.test(s)))
})

// --- 16. mssql listTriggers joins sys.objects ---------------------------------------------

test('meta: mssql listTriggers joins sys.objects so view triggers are included', async () => {
	const ms = captureDb(() => [])
	const r = await mssqlCatalog.listTriggers(ms.db, {})
	assert.equal(r.ok, true)
	const triggerQueries = ms.statements.filter((s) => s.includes('sys.triggers'))
	assert.ok(triggerQueries.length >= 2)
	for (const s of triggerQueries) {
		assert.match(s, /JOIN sys\.objects t ON t\.object_id = tr\.parent_id AND t\.type IN \('U','V'\)/)
	}
})

// --- 17. ora describeTable refuses an ambiguous object ------------------------------------

test('meta: ora describeTable refuses an ambiguous object instead of mixing owners', async () => {
	const ora = captureDb(() => [
		{ SCHEMA_NAME: 'A', OBJECT_TYPE: 'TABLE', OBJ_COMMENT: null },
		{ SCHEMA_NAME: 'B', OBJECT_TYPE: 'TABLE', OBJ_COMMENT: null },
	])
	const r = await oraCatalog.describeTable(ora.db, { schema: null, table: 'T' })
	assert.equal(r.ok, false)
	if (!r.ok) assert.equal(r.error.code, 'AMBIGUOUS_OBJECT')
})

// --- scan-0002 #9: exact schema.table wins before the UPPER fallback ----------------------

test('meta: ora describeTable picks the exact schema.table before the UPPER fallback', async () => {
	const ora = captureDb((statement) => {
		if (statement.includes('NLSSORT(username')) {
			return [{ NAME: 'APP' }]
		}
		if (statement.includes('NLSSORT(o.object_name')) {
			return [{ SCHEMA_NAME: 'APP', OBJECT_NAME: 'Foo', OBJECT_TYPE: 'TABLE', OBJ_COMMENT: null }]
		}
		return []
	})
	const r = await oraCatalog.describeTable(ora.db, { schema: 'APP', table: 'Foo' })
	assert.equal(r.ok, true)
	if (r.ok) {
		assert.equal(r.result.schema, 'APP')
		assert.equal(r.result.name, 'Foo')
		assert.equal(r.result.objectType, 'table')
	}
	// The case-insensitive fallback query must never be issued once the exact match hit.
	assert.ok(!ora.statements.some((s) => s.includes('UPPER(o.object_name)')), 'UPPER fallback must not run after an exact match')
})

// --- scan-0002 #7: fb table filter resolves the exact name before UPPER -------------------

test('meta: fb listIndexes resolves the table name by exact match before the UPPER fallback', async () => {
	const fb = captureDb((statement) => {
		if (statement.includes('WHERE r.RDB$RELATION_NAME = :table')) {
			return [{ RELATION_NAME: 'Foo' }]
		}
		if (statement.includes('WHERE idx.RDB$RELATION_NAME = :table')) {
			return [{ name: 'idx_foo', unique_flag: 0, index_type: 0, column_name: 'id' }]
		}
		return []
	})
	const r = await fbCatalog.listIndexes(fb.db, { schema: null, table: 'Foo' })
	assert.equal(r.ok, true)
	if (r.ok) assert.equal(r.result.length, 1)
	// The exact-match resolution must run first and bind the requested name: a listIndexes
	// that skipped name resolution and bound 'Foo' straight into the index query would pass
	// the checks below without ever issuing the resolution query.
	const resolveCall = fb.calls.find((c) => c.statement.includes('WHERE r.RDB$RELATION_NAME = :table'))
	assert.ok(resolveCall, 'the exact-match resolution query must be issued')
	const resolveParam = (resolveCall!.params as Array<{ name: string; value: unknown }>).find((p) => p.name === 'table')
	assert.equal(resolveParam?.value, 'Foo', 'the resolution query must bind the requested table name')
	// The index query must bind the resolved exact name, never a case-insensitive match.
	const indexCall = fb.calls.find((c) => c.statement.includes('WHERE idx.RDB$RELATION_NAME = :table'))
	assert.ok(indexCall, 'the index query must be issued')
	assert.ok(fb.calls.indexOf(resolveCall!) < fb.calls.indexOf(indexCall!), 'the resolution query must run before the index query')
	const tableParam = (indexCall!.params as Array<{ name: string; value: unknown }>).find((p) => p.name === 'table')
	assert.equal(tableParam?.value, 'Foo', 'the index query must bind the resolved exact name')
	// The case-insensitive fallback resolution must not run once the exact match hit.
	assert.ok(!fb.statements.some((s) => s.includes('UPPER(')), 'no UPPER() fallback may run after an exact match')
})

test('meta: fb listIndexes binds the case-insensitive resolution result, not the requested name', async () => {
	// The exact-match query misses ([]), the UPPER() fallback returns a different-case name,
	// and the index query must bind THAT name. The mock keys only on the SQL text and returns
	// an index row regardless of the bound value, so a listIndexes that ignored the resolver
	// and bound the requested 'foo' straight into the index query would still produce a row
	// here; the regression is caught by the explicit assertion on the bound parameter value
	// below, not by the mock's behaviour.
	const fb = captureDb((statement) => {
		if (statement.includes('WHERE r.RDB$RELATION_NAME = :table')) return [] // exact match misses
		if (statement.includes('UPPER(r.RDB$RELATION_NAME)')) return [{ relation_name: 'FOO' }] // CI fallback returns the stored case
		if (statement.includes('WHERE idx.RDB$RELATION_NAME = :table')) return [{ name: 'idx_foo', unique_flag: 0, index_type: 0, column_name: 'id' }]
		return []
	})
	const r = await fbCatalog.listIndexes(fb.db, { schema: null, table: 'foo' })
	assert.equal(r.ok, true)
	if (r.ok) assert.equal(r.result.length, 1)
	// The exact match missed, so the case-insensitive fallback must have run.
	assert.ok(fb.statements.some((s) => s.includes('UPPER(r.RDB$RELATION_NAME)')), 'the UPPER() fallback must run when the exact match misses')
	// The three queries must run in the exact-search, fallback, index-read order: a
	// listIndexes that skipped the exact resolution and went straight to UPPER(), or that
	// read the index before resolving the name, would still pass the bound-value check
	// below but must fail this ordering check.
	const exactCall = fb.calls.find((c) => c.statement.includes('WHERE r.RDB$RELATION_NAME = :table'))
	const fallbackCall = fb.calls.find((c) => c.statement.includes('UPPER(r.RDB$RELATION_NAME)'))
	const indexCall = fb.calls.find((c) => c.statement.includes('WHERE idx.RDB$RELATION_NAME = :table'))
	assert.ok(exactCall, 'the exact-match resolution query must be issued first')
	assert.ok(fallbackCall, 'the case-insensitive fallback query must be issued after the exact match misses')
	assert.ok(indexCall, 'the index query must be issued')
	assert.ok(fb.calls.indexOf(exactCall!) < fb.calls.indexOf(fallbackCall!), 'the exact match must run before the UPPER() fallback')
	assert.ok(fb.calls.indexOf(fallbackCall!) < fb.calls.indexOf(indexCall!), 'the UPPER() fallback must run before the index query')
	// The index query must bind the name the resolver returned, not the raw request.
	const tableParam = (indexCall!.params as Array<{ name: string; value: unknown }>).find((p) => p.name === 'table')
	assert.equal(tableParam?.value, 'FOO', 'the index query must bind the case-insensitive resolution result, not the requested name')
})
