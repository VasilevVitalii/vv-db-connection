import { test } from 'node:test'
import assert from 'node:assert/strict'
import { EventEmitter } from 'node:events'
import { Pool, Query, type PoolClient } from 'pg'
import { DbConnection } from '../src/index'
import { PgAdapter, toSchema } from '../src/db/adapters/pg'
import type { TConnPg } from '../src/db/connection'
import { loadConnections, reachable, runDbSuite, connHost, connPort } from './helpers'

const conns = await loadConnections()
const conn = conns?.pg ?? null
const skip = conn
	? ((await reachable(connHost(conn), connPort(conn))) ? false : 'pg: host unreachable')
	: 'pg: .connect.json missing'

runDbSuite('pg', conn, 'SELECT :v AS v', (table) => ({
	create: `CREATE TABLE ${table} (id INT, name VARCHAR(20))`,
	insert: `INSERT INTO ${table} (id, name) VALUES (1, 'a')`,
	update: `UPDATE ${table} SET name = 'x' WHERE id = 1`,
	del: `DELETE FROM ${table} WHERE id = 1`,
	drop: `DROP TABLE ${table}`,
}), skip)

// A colon inside a string literal is text, not a parameter: the query must come back
// verbatim, not with the literal rewritten to '12@30'.
test('pg: colon inside a string literal stays literal', { skip }, async (t) => {
	const db = new DbConnection(conn!)
	t.after(async () => { await db.close() })
	const r = await db.exec("SELECT '12:30' AS t, :v AS v", [{ name: 'v', value: 'hello' }])
	assert.equal(r.ok, true, r.ok ? '' : r.error.message)
	if (!r.ok) return
	const row = r.result[0]!.rows[0] as Record<string, unknown>
	assert.equal(row.t, '12:30')
	assert.equal(row.v, 'hello')
})

// review2 §3 (group D): kind used to be the raw numeric OID ('23'). It must be a
// readable type name ('int4', 'text', ...) mapped from the RowDescription typeOid.
test('pg: kind maps OIDs to readable type names', { skip }, async (t) => {
	const db = new DbConnection(conn!)
	t.after(async () => { await db.close() })
	const r = await db.exec("SELECT 1::int4 AS i, 'x'::text AS t, 1.5::numeric AS n, now()::timestamptz AS ts", [])
	assert.equal(r.ok, true, r.ok ? '' : r.error.message)
	if (!r.ok) return
	const kindByName = Object.fromEntries(r.result[0]!.schema.map((c) => [c.name, c.kind]))
	assert.equal(kindByName.i, 'int4')
	assert.equal(kindByName.t, 'text')
	assert.equal(kindByName.n, 'numeric')
	assert.equal(kindByName.ts, 'timestamptz')
})

// review2 4.9: the schema carried only the type name; the declared length/precision was
// dropped. dataTypeModifier (the catalog's atttypmod) encodes it: varchar(n)/char(n) →
// len, numeric(p,s) → precision/scale. Unit test against the FieldDef shape, no live DB.
test('pg: toSchema decodes length and precision from dataTypeModifier', async () => {
	const schema = toSchema([
		{ name: 'v', tableID: 0, columnID: 0, dataTypeID: 1043, dataTypeSize: -1, dataTypeModifier: 20 + 4, format: 'text' },
		{ name: 'n', tableID: 0, columnID: 0, dataTypeID: 1700, dataTypeSize: -1, dataTypeModifier: ((10 << 16) | 2) + 4, format: 'text' },
		{ name: 't', tableID: 0, columnID: 0, dataTypeID: 25, dataTypeSize: -1, dataTypeModifier: -1, format: 'text' },
	])
	assert.equal(schema[0]!.kind, 'varchar')
	assert.equal(schema[0]!.len, 20)
	assert.equal(schema[1]!.kind, 'numeric')
	assert.equal(schema[1]!.precision, 10)
	assert.equal(schema[1]!.scale, 2)
	assert.equal(schema[2]!.kind, 'text')
	assert.equal(schema[2]!.len, undefined)
})

// review4 2.12: buildQuery used to run after pool.connect(), so a bad param occupied a pool
// slot and routed a validation error through an unneeded connection. It must fail before
// connect() is ever called (same order as mssql/ora/fb).
test('pg: param not found fails before connecting', async (t) => {
	let connected = 0
	t.mock.method(Pool.prototype, 'connect', async () => { connected += 1; throw new Error('unreachable') })
	const adapter = new PgAdapter({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	const events: { kind: string; error?: { kind?: string; message?: string } }[] = []
	await adapter.execStream('SELECT :missing AS x', [], (e) => events.push(e))
	assert.equal(connected, 0)
	assert.equal(events.length, 1)
	assert.equal(events[0]!.kind, 'finish')
	assert.equal(events[0]!.error?.kind, 'query')
	assert.match(events[0]!.error?.message ?? '', /param not found: missing/)
})

// When the tx deadline fires while connect() is still in flight, the abort wins the race
// and the call ends at once. The connect() promise keeps running; once it resolves, the
// late client is healthy (BEGIN never ran), so it is returned to the pool, not destroyed.
test('pg: execTxDynamic returns a healthy client to the pool when the deadline fires during connect', async (t) => {
	t.mock.timers.enable(['setTimeout'])
	let releaseGate!: () => void
	const gate = new Promise<void>((resolve) => { releaseGate = resolve })
	let released = 0
	let destroyed = 0
	let releasedSig!: () => void
	const releasedP = new Promise<void>((resolve) => { releasedSig = resolve })
	let connectStarted!: () => void
	const connectP = new Promise<void>((resolve) => { connectStarted = resolve })
	let bodyEntered = false
	const queries: string[] = []
	const fakeClient = {
		on(): void {},
		removeListener(): void {},
		release(): void { released += 1; releasedSig() },
		query: async (arg: unknown): Promise<unknown> => {
			const text = typeof arg === 'string' ? arg : (arg as { text?: string }).text ?? ''
			queries.push(text)
			return { rows: [], rowCount: null, command: text }
		},
		connection: { stream: { destroy(): void { destroyed += 1 } } },
	}

	t.mock.method(Pool.prototype, 'connect', function (this: Pool) {
		connectStarted()
		return gate.then(() => fakeClient as unknown as PoolClient)
	})

	const adapter = new PgAdapter({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	const rPromise = adapter.execTxDynamic(async () => { bodyEntered = true; throw new Error('body must not run') }, 50)
	await connectP // connect() is in flight; the client-issue barrier is still closed
	await t.mock.timers.tick(50) // the deadline fires while connect() hangs
	const r = await rPromise

	assert.equal(r.ok, false)
	if (!r.ok) assert.equal(r.error.kind, 'timeout')

	// Let connect() finish: the body resumes on an already-aborted signal and must
	// return the healthy client to the pool, since the abort event will not fire again.
	releaseGate()
	await releasedP

	assert.equal(released, 1)
	assert.equal(destroyed, 0)
	// The late-arriving client is healthy: the abort fired while connect() was still in
	// flight, before BEGIN, so neither BEGIN nor the transaction body may have run on it.
	assert.deepEqual(queries, [], 'no query (BEGIN) may be sent to a late-arriving client')
	assert.equal(bodyEntered, false, 'the transaction body must not run on a late-arriving client')
})

// review9 §1.1: a cb that ignores the abort and still resolves must not reach COMMIT -
// the caller already holds 'timeout' and a commit would double-apply on retry. The guard
// is the deterministic backstop (mssql's teardown is best-effort, so it cannot be the only
// line of defence).
test('pg: a cb that resolves after the deadline does not commit', { timeout: 5000 }, async (t) => {
	t.mock.timers.enable(['setTimeout'])
	let commits = 0
	let rollbacks = 0
	let releasedSig!: () => void
	const releasedP = new Promise<void>((resolve) => { releasedSig = resolve })
	const fakeClient = {
		on(): void {},
		removeListener(): void {},
		release(): void { releasedSig() },
		connection: { stream: { destroy(): void {} } },
		query: async (arg: unknown): Promise<unknown> => {
			const text = typeof arg === 'string' ? arg : (arg as { text?: string }).text
			if (text === 'COMMIT') commits += 1
			if (text === 'ROLLBACK') rollbacks += 1
			return { rows: [], rowCount: null, command: text }
		},
	}
	t.mock.method(Pool.prototype, 'connect', async () => fakeClient as unknown as PoolClient)

	const adapter = new PgAdapter({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	let bodyEntered!: () => void
	const bodyEnteredP = new Promise<void>((resolve) => { bodyEntered = resolve })
	let bodyDone!: () => void
	const bodyDoneP = new Promise<void>((resolve) => { bodyDone = resolve })
	const rPromise = adapter.execTxDynamic(async (_exec, signal) => {
		bodyEntered() // the cb has entered: BEGIN ran and it now waits on the abort
		await new Promise<void>((resolve) => { signal.addEventListener('abort', () => resolve(), { once: true }) })
		bodyDone() // the cb's post-abort continuation has finished
		return undefined
	}, 30)

	// Wait for the cb to enter, then fire the deadline deterministically: the timer is
	// mocked, so only tick() advances it - no real 30 ms race.
	await bodyEnteredP
	await t.mock.timers.tick(30)
	const r = await rPromise

	// The outer call settles at the deadline; the cb's continuation and the adapter's
	// post-cb commit decision still run asynchronously. bodyDone marks the cb's end and
	// the teardown's release() is the adapter's signal that its internal work finished -
	// wait for both before counting COMMIT/ROLLBACK.
	await bodyDoneP
	await releasedP

	assert.equal(r.ok, false)
	if (!r.ok) assert.equal(r.error.kind, 'timeout')
	assert.equal(commits, 0, 'COMMIT must not be sent after the deadline fired')
	assert.equal(rollbacks, 0, 'no ROLLBACK either: teardown owns the connection on abort')
})

// review10 §2.1: exec() after the deadline must reject deterministically, not rely on the
// socket teardown. A cb that ignores the abort and calls exec again after the deadline must
// see a rejection (kind 'timeout'), not a statement run on the torn-down transaction.
test('pg: exec inside a transaction rejects after the deadline', { timeout: 5000 }, async (t) => {
	t.mock.timers.enable(['setTimeout'])
	const fakeClient = {
		on(): void {},
		removeListener(): void {},
		release(): void {},
		connection: { stream: { destroy(): void {} } },
		query: async (arg: unknown): Promise<unknown> => {
			const text = typeof arg === 'string' ? arg : (arg as { text?: string }).text
			return { rows: [], rowCount: null, command: text }
		},
	}
	t.mock.method(Pool.prototype, 'connect', async () => fakeClient as unknown as PoolClient)

	const adapter = new PgAdapter({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	// The outer call settles at the deadline, so an assert.rejects inside the cb would be
	// swallowed (its throw cannot change the already-settled result). Capture the late
	// exec() outcome in a promise and assert it here instead.
	let bodyEntered!: () => void
	const bodyEnteredP = new Promise<void>((resolve) => { bodyEntered = resolve })
	let resolveExec!: (rejected: boolean) => void
	const execOutcome = new Promise<boolean>((resolve) => { resolveExec = resolve })
	const rPromise = adapter.execTxDynamic(async (exec, signal) => {
		bodyEntered() // the cb has entered: BEGIN ran and it now waits on the abort
		await new Promise<void>((resolve) => { signal.addEventListener('abort', () => resolve(), { once: true }) })
		// After the deadline the transaction is torn down; exec must reject, not run.
		try {
			await exec('SELECT 1', [])
			resolveExec(false)
		} catch (err) {
			resolveExec((err as { kind?: string }).kind === 'timeout')
		}
		return undefined
	}, 30)

	// Gate the cb entry, then fire the deadline deterministically - no real 30 ms race.
	await bodyEnteredP
	await t.mock.timers.tick(30)
	const r = await rPromise

	assert.equal(await execOutcome, true, 'exec after the deadline must reject with kind timeout')
	assert.equal(r.ok, false)
	if (!r.ok) assert.equal(r.error.kind, 'timeout')
})

// review3 follow-up (MaxListenersExceededWarning): the pool reuses the same PoolClient,
// so the error listener added by execStream must be removed before release(), or it
// accumulates one per query and trips the default 10-listener cap. Exercise more
// iterations than the cap and assert the client comes back clean each time.
test('pg: execStream removes its error listener before returning the client to the pool', async (t) => {
	const listenerCounts: number[] = []
	const streamed: boolean[] = []
	const finishes: { kind: string; error?: { kind?: string } }[] = []
	const fakeClient = Object.assign(new EventEmitter(), {
		release: (): void => {
			// The listener must already be gone when the client is handed back, not just
			// after the whole loop: record the count at the moment of each release.
			listenerCounts.push(fakeClient.listenerCount('error'))
		},
		query: (arg: unknown): unknown => {
			// A single parameterless statement must take the stream path: the driver
			// receives a Query with a 'row' listener, never a buffered text call.
			if (arg instanceof Query) {
				streamed.push(true)
				queueMicrotask(() => arg.emit('end', { fields: [], rowCount: null, command: 'SELECT' }))
				return arg
			}
			streamed.push(false)
			return Promise.resolve({ fields: [], rows: [], rowCount: null })
		},
	})
	t.mock.method(Pool.prototype, 'connect', async () => fakeClient as unknown as PoolClient)

	const adapter = new PgAdapter({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	for (let i = 0; i < 12; i += 1) {
		await adapter.execStream('SELECT 1', [], (e) => { if (e.kind === 'finish') finishes.push(e as { kind: string; error?: { kind?: string } }) })
	}
	assert.equal(listenerCounts.length, 12, 'the client is released once per query')
	for (const [i, count] of listenerCounts.entries()) {
		assert.equal(count, 0, `the error listener must be removed before release() (iteration ${i})`)
	}
	// Every query must have taken the stream path and ended in exactly one successful
	// finish - the buffered path would mask both the Query hand-off and the outcome.
	assert.equal(streamed.length, 12, 'query() must be called once per query')
	for (const [i, isStream] of streamed.entries()) {
		assert.equal(isStream, true, `the driver must receive a Query, not a buffered text call (iteration ${i})`)
	}
	assert.equal(finishes.length, 12, 'exactly one finish per query')
	for (const [i, f] of finishes.entries()) {
		assert.equal(f.error, undefined, `the finish must be successful (iteration ${i})`)
	}
})

// review4 1.1: the deadline can fire while pool.connect() is still in flight; the abort
// event has already fired by the time the listener is attached, so it never runs, and the
// query would go on to execute on a healthy client while the slot is held. The fix reports
// the abort as soon as connect() resolves on an aborted signal and returns the healthy
// client to the pool (no query ran on it), instead of tearing a good slot down.
test('pg: execStream returns a healthy client to the pool when abort fires during connect', async (t) => {
	let releaseGate!: () => void
	const gate = new Promise<void>((resolve) => { releaseGate = resolve })
	let released = 0
	let destroyed = 0
	let queried = 0
	let releasedSig!: () => void
	const releasedP = new Promise<void>((resolve) => { releasedSig = resolve })
	let connectStarted!: () => void
	const connectP = new Promise<void>((resolve) => { connectStarted = resolve })
	const fakeClient = {
		on(): void {},
		removeListener(): void {},
		release(): void { released += 1; releasedSig() },
		query: async (): Promise<unknown> => { queried += 1; return { fields: [], rows: [], rowCount: null } },
		connection: { stream: { destroy(): void { destroyed += 1 } } },
	}
	t.mock.method(Pool.prototype, 'connect', function (this: Pool) {
		connectStarted()
		return gate.then(() => fakeClient as unknown as PoolClient)
	})

	const adapter = new PgAdapter({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	const abort = new AbortController()
	const events: { kind: string; error?: { kind?: string } }[] = []
	const run = adapter.execStream('SELECT 1', [], (e) => events.push(e), abort.signal)
	await connectP // connect() has entered; the client-issue barrier is still closed

	// The aborted call must finish on its own while connect() is still blocked — it must
	// not hang waiting for a client it will never get.
	abort.abort(new Error('timeout: no data'))
	const timeout = new Promise<never>((_, reject) => {
		const timer = setTimeout(() => reject(new Error('execStream must finish on abort, not wait for the client')), 2000)
		timer.unref()
	})
	await Promise.race([run, timeout])

	const finishes = events.filter((e) => e.kind === 'finish')
	assert.equal(finishes.length, 1, 'exactly one finish must be emitted')
	assert.equal(finishes[0]!.error?.kind, 'aborted', 'the finish reports the abort')

	// Now issue the client: it must be returned to the pool fire-and-forget without a query.
	releaseGate()
	await releasedP

	assert.equal(queried, 0, 'the query must not run after an abort during connect')
	assert.equal(released, 1, 'the healthy client is returned to the pool')
	assert.equal(destroyed, 0, 'the socket is not ripped - no query ran on it')
})

// review22 2.1: a direct adapter consumer used to see buffered stream rows delivered after
// an abort, because onAbort only tore down the socket and waited for the query to reject.
// The `done` flag stops those rows: after abort no further events reach the callback.
test('pg: execStream stops delivering rows after abort (direct adapter)', async (t) => {
	let stream: Query | undefined
	let destroyed = 0
	const fakeClient = {
		on(): void {},
		removeListener(): void {},
		release(): void {},
		query: (arg: unknown): unknown => {
			if (arg instanceof Query) { stream = arg; return arg }
			return Promise.resolve({ rows: [], rowCount: null, command: 'SELECT' })
		},
		connection: { stream: { destroy(): void { destroyed += 1 } } },
	}
	t.mock.method(Pool.prototype, 'connect', async () => fakeClient as unknown as PoolClient)

	const adapter = new PgAdapter({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	const events: { kind: string; error?: { kind?: string } }[] = []
	const abort = new AbortController()
	const run = adapter.execStream('SELECT :p AS n', [{ name: 'p', value: 1 }], (e) => events.push(e), abort.signal)

	// Let the stream path attach its listeners before driving it.
	await new Promise<void>((resolve) => setImmediate(resolve))
	assert.ok(stream, 'a parameterized query must take the stream path')

	stream!.emit('row', { n: 1 }, { fields: [{ name: 'n', dataTypeID: 23, dataTypeModifier: -1 }] })
	abort.abort(new Error('timeout'))
	stream!.emit('row', { n: 2 }, { fields: [{ name: 'n', dataTypeID: 23, dataTypeModifier: -1 }] })
	stream!.emit('error', new Error('socket torn down'))
	await run

	assert.equal(events.filter((e) => e.kind === 'row').length, 1, 'only the row delivered before abort reaches the consumer')
	assert.equal(destroyed, 1, 'the socket is torn down on abort')
	const finishes = events.filter((e) => e.kind === 'finish')
	assert.equal(finishes.length, 1, 'exactly one finish must be emitted')
	assert.equal(finishes[0]!.error?.kind, 'aborted', 'the finish reports the abort, not a socket error')
})

// review23 2.1: a parameterless multi-statement batch still buffers its result (the
// simple-protocol row stream has no dependable set boundary), so an abort during the await
// can still see the query resolve. The `done` guard skips the buffered rows, and the
// guarded finish reports the abort instead of a success finish.
test('pg: execStream suppresses buffered simple-protocol rows after abort', async (t) => {
	let resolveQuery!: (value: unknown) => void
	const gate = new Promise((resolve) => { resolveQuery = resolve })
	let destroyed = 0
	let queryStarted!: () => void
	const queryP = new Promise<void>((resolve) => { queryStarted = resolve })
	const fakeClient = {
		on(): void {},
		removeListener(): void {},
		release(): void {},
		query: (): unknown => { queryStarted(); return gate },
		connection: { stream: { destroy(): void { destroyed += 1 } } },
	}
	t.mock.method(Pool.prototype, 'connect', async () => fakeClient as unknown as PoolClient)

	const adapter = new PgAdapter({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	const events: { kind: string; error?: { kind?: string } }[] = []
	const abort = new AbortController()
	const run = adapter.execStream('SELECT 1; SELECT 2', [], (e) => events.push(e), abort.signal)

	await queryP // the buffered client.query(text) has been entered
	abort.abort(new Error('timeout'))
	// The result was buffered before the socket was torn down, so the query still resolves.
	resolveQuery([{ fields: [{ name: 'n', dataTypeID: 23, dataTypeModifier: -1 }], rows: [{ n: 1 }], rowCount: null, command: 'SELECT' }])
	await run

	assert.equal(events.filter((e) => e.kind === 'row').length, 0, 'no buffered rows reach the consumer after abort')
	assert.equal(events.filter((e) => e.kind === 'schema').length, 0, 'no schema reaches the consumer after abort')
	const finishes = events.filter((e) => e.kind === 'finish')
	assert.equal(finishes.length, 1, 'exactly one finish must be emitted after the buffered query resolves')
	assert.equal(finishes[0]!.error?.kind, 'aborted', 'the finish reports the abort, not a success')
	assert.equal(destroyed, 1, 'the socket is torn down on abort')
})

// scan-0002 #6: a consumer abort from inside the schema callback is synchronous - the
// `done` flag flips before the handler returns, so the row that follows must not be
// delivered. This covers both the streamed and the buffered paths.
test('pg: a consumer abort from the streamed schema callback stops the row that follows', async (t) => {
	let stream: Query | undefined
	const fakeClient = {
		on(): void {},
		removeListener(): void {},
		release(): void {},
		query: (arg: unknown): unknown => {
			if (arg instanceof Query) { stream = arg; return arg }
			return Promise.resolve({ rows: [], rowCount: null, command: 'SELECT' })
		},
		connection: { stream: { destroy(): void {} } },
	}
	t.mock.method(Pool.prototype, 'connect', async () => fakeClient as unknown as PoolClient)

	const adapter = new PgAdapter({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	const events: { kind: string; error?: { kind?: string } }[] = []
	const abort = new AbortController()
	const run = adapter.execStream('SELECT :p AS n', [{ name: 'p', value: 1 }], (e) => {
		events.push(e)
		if (e.kind === 'schema') abort.abort(new Error('consumer cancelled'))
	}, abort.signal)

	await new Promise<void>((resolve) => setImmediate(resolve))
	assert.ok(stream, 'a parameterized query must take the stream path')

	// The stream path emits schema lazily on the first row; aborting from that schema
	// handler must stop the row itself and every row after it.
	stream!.emit('row', { n: 1 }, { fields: [{ name: 'n', dataTypeID: 23, dataTypeModifier: -1 }] })
	stream!.emit('row', { n: 2 }, { fields: [{ name: 'n', dataTypeID: 23, dataTypeModifier: -1 }] })
	stream!.emit('error', new Error('socket torn down'))
	await run

	assert.equal(events.filter((e) => e.kind === 'row').length, 0, 'no row may follow a schema whose handler aborted')
	assert.equal(events[0]!.kind, 'schema')
	const finishes = events.filter((e) => e.kind === 'finish')
	assert.equal(finishes.length, 1, 'exactly one finish must be emitted')
	assert.equal(finishes[0]!.error?.kind, 'aborted', 'the finish reports the abort, not a socket error')
})

test('pg: a consumer abort from the buffered schema callback stops the buffered rows', async (t) => {
	const fakeClient = {
		on(): void {},
		removeListener(): void {},
		release(): void {},
		query: (): unknown => Promise.resolve({
			fields: [{ name: 'n', dataTypeID: 23, dataTypeModifier: -1 }],
			rows: [{ n: 1 }, { n: 2 }],
			rowCount: null,
			command: 'SELECT',
		}),
		connection: { stream: { destroy(): void {} } },
	}
	t.mock.method(Pool.prototype, 'connect', async () => fakeClient as unknown as PoolClient)

	const adapter = new PgAdapter({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	const events: { kind: string; error?: { kind?: string } }[] = []
	const abort = new AbortController()
	const run = adapter.execStream('SELECT 1; SELECT 2', [], (e) => {
		events.push(e)
		if (e.kind === 'schema') abort.abort(new Error('consumer cancelled'))
	}, abort.signal)
	await run

	assert.equal(events.filter((e) => e.kind === 'row').length, 0, 'no buffered row may follow a schema whose handler aborted')
	assert.equal(events[0]!.kind, 'schema')
	const finishes = events.filter((e) => e.kind === 'finish')
	assert.equal(finishes.length, 1, 'exactly one finish must be emitted')
	assert.equal(finishes[0]!.error?.kind, 'aborted', 'the finish reports the abort, not a success')
})

// A torn-down socket emits 'error' asynchronously, after the adapter removed its own
// listener. pg's pool only listens on idle clients, so the dropped client must keep a
// no-op listener of its own - otherwise that late event is unhandled and throws.
test('pg: a dropped client keeps an error listener for the late socket error', async (t) => {
	let resolveQuery!: (value: unknown) => void
	const gate = new Promise((resolve) => { resolveQuery = resolve })
	let released = 0
	let destroyed = 0
	const fakeClient = Object.assign(new EventEmitter(), {
		release: (): void => { released += 1 },
		query: (): unknown => gate,
		connection: { stream: { destroy(): void { destroyed += 1 } } },
	})
	t.mock.method(Pool.prototype, 'connect', async () => fakeClient as unknown as PoolClient)

	const adapter = new PgAdapter({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	const abort = new AbortController()
	const run = adapter.execStream('SELECT 1; SELECT 2', [], () => {}, abort.signal)

	await new Promise<void>((resolve) => setImmediate(resolve))
	abort.abort(new Error('timeout'))
	resolveQuery({ fields: [], rows: [], rowCount: null, command: 'SELECT' })
	await run

	assert.equal(destroyed, 1)
	assert.equal(released, 1)
	assert.ok(fakeClient.listenerCount('error') >= 1, 'the dropped client must keep an error listener')
	assert.doesNotThrow(() => fakeClient.emit('error', new Error('socket torn down')))
})

// review20 2.1: a parameterless multi-statement query (simple protocol) used to
// flatMap-concatenate the rows of every result set, losing the boundary between sets and
// diverging from README:280 ("first recordset kept, the rest dropped", as mssql does).
// Only the first set with columns must come back; the rest are dropped.
test('pg: a multi-statement tx exec keeps only the first set with columns', async (t) => {
	const fakeClient = {
		on(): void {},
		removeListener(): void {},
		release(): void {},
		connection: { stream: { destroy(): void {} } },
		query: async (arg: unknown): Promise<unknown> => {
			const text = typeof arg === 'string' ? arg : (arg as { text?: string }).text
			if (text === 'BEGIN' || text === 'COMMIT') {
				return { rows: [], rowCount: null, command: text }
			}
			// A parameterless multi-statement query: pg delivers an array of results, one
			// per statement. The leading DML has no result columns; the first set WITH
			// columns (the first SELECT) must come back, the second SELECT dropped.
			return [
				{ rows: [], rowCount: 1, command: 'UPDATE' },
				{ rows: [{ n: 1 }], fields: [{ name: 'n' }], command: 'SELECT', rowCount: null },
				{ rows: [{ n: 2 }], fields: [{ name: 'n' }], command: 'SELECT', rowCount: null },
			]
		},
	}
	t.mock.method(Pool.prototype, 'connect', async () => fakeClient as unknown as PoolClient)

	const adapter = new PgAdapter({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	const r = await adapter.execTxDynamic(async (exec) => {
		const res = await exec('UPDATE t SET x = 1; SELECT 1; SELECT 2', [])
		assert.equal(res.rows.length, 1, 'only the first set with columns is kept')
		assert.equal((res.rows[0] as { n: number }).n, 1, 'the first SELECT is returned, not the leading DML')
		assert.equal(res.rowsAffected, 1, 'the leading DML contributes its affected-row count')
		return undefined
	})

	assert.equal(r.ok, true)
})
