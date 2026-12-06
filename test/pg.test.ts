import { test, type TestContext } from 'node:test'
import assert from 'node:assert/strict'
import { EventEmitter } from 'node:events'
import { setTimeout as realSetTimeout, clearTimeout as realClearTimeout } from 'node:timers'
import { Client, Pool, Query, DatabaseError, type PoolClient } from 'pg'
import { DbConnection } from '../src/index'
import { PgAdapter, PG_TYPE_NAME, toSchema } from '../src/db/adapters/pg'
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

// Races a promise against a hard wall-clock deadline and clears the timer once settled, so
// a stream (or any awaited step) that never finishes fails the test instead of hanging the
// suite, and leaves no timer behind after a successful race. The timer comes from
// node:timers, saved at import time, so it is unaffected by the mocked global setTimeout:
// it works both in tests that capture setTimeout to drive a deadline and in tests that do
// not. It returns the awaited value, so a call that must yield a result (a transaction outcome, a client
// release) is bounded by the same helper instead of a second one.
async function boundedReal<T>(p: Promise<T>, what: string, ms = 5_000): Promise<T> {
	let timer: ReturnType<typeof realSetTimeout> | undefined
	const deadline = new Promise<never>((_, reject) => {
		timer = realSetTimeout(() => reject(new Error(`${what} did not settle within ${ms}ms`)), ms)
	})
	try {
		return await Promise.race([p, deadline])
	} finally {
		realClearTimeout(timer)
	}
}

// Awaits a readiness barrier while watching an operation that was started before any
// rejection handler could be attached to it. It attaches a handler to `op` at once (so an
// early rejection can never surface as an unhandledRejection), races the barrier against
// `op` settling, and fails with the op's own error (or a descriptive one on an early
// resolve) instead of hanging on a barrier that will never open. The whole wait is bounded
// by a real timer, so a barrier that never opens still fails instead of hanging the suite.
async function ready<T>(op: Promise<unknown>, barrier: Promise<T>, what: string, ms = 5_000): Promise<T> {
	const outcome = await boundedReal(
		Promise.race([
			barrier.then((v) => ({ barrier: true as const, v })),
			op.then(
				() => ({ barrier: false as const, err: new Error(`${what}: the operation settled (resolved) before the readiness barrier`) }),
				(err: unknown) => ({ barrier: false as const, err: err instanceof Error ? err : new Error(String(err)) }),
			),
		]),
		what,
		ms,
	)
	if (!outcome.barrier) throw outcome.err
	return outcome.v
}

// Captures setTimeout callbacks directly instead of MockTimers: MockTimers.enable()'s
// argument form flip-flopped between the deprecated array and the { apis } object across
// Node 20.x, and the object form only landed in 21.2 (breaking 21.0/21.1, which the old
// major >= 21 check misrouted into the object form); the API is also absent before 20.4.
// Driving the deadline manually works on every Node the package supports (engines >=18.19):
// each arm records the callback and its delay, calling fn() fires it, and clearTimeout is a
// no-op so a fired timer's own cleanup never touches a real handle.
function captureTimers(t: TestContext): Array<{ fn: () => void; ms: number }> {
	const arms: Array<{ fn: () => void; ms: number }> = []
	t.mock.method(globalThis, 'setTimeout', (fn: () => void, ms?: number) => {
		arms.push({ fn, ms: ms ?? 0 })
		return { fn } as unknown as ReturnType<typeof setTimeout>
	})
	t.mock.method(globalThis, 'clearTimeout', () => {})
	return arms
}

// A colon inside a string literal is text, not a parameter: the query must come back
// verbatim, not with the literal rewritten. The literal carries a :v of its own, so a
// scanner that wrongly rewrites :name inside strings (and only skips :30 because '3' is
// not a letter) must leave this inner :v alone and substitute only the outer :v param.
test('pg: colon inside a string literal stays literal', { skip }, async (t) => {
	const db = new DbConnection(conn!)
	t.after(async () => { await db.close() })
	const r = await db.exec("SELECT '12:30 :v' AS t, :v AS v", [{ name: 'v', value: 'hello' }])
	assert.equal(r.ok, true, r.ok ? '' : r.error.message)
	if (!r.ok) return
	const row = r.result[0]!.rows[0] as Record<string, unknown>
	assert.equal(row.t, '12:30 :v')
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
test('pg: execTxDynamic returns a healthy client to the pool when the deadline fires during connect', { timeout: 20_000 }, async (t) => {
	const timers = captureTimers(t)
	let releaseGate!: () => void
	const gate = new Promise<void>((resolve) => { releaseGate = resolve })
	let released = 0
	let destroyed = 0
	const releaseArgs: unknown[] = []
	let releasedSig!: () => void
	const releasedP = new Promise<void>((resolve) => { releasedSig = resolve })
	let connectStarted!: () => void
	const connectP = new Promise<void>((resolve) => { connectStarted = resolve })
	let bodyEntered = false
	const queries: string[] = []
	const fakeClient = {
		on(): void {},
		removeListener(): void {},
		release(arg?: unknown): void { releaseArgs.push(arg); released += 1; releasedSig() },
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
	let r: Awaited<typeof rPromise>
	let failed = false
	let failure: unknown
	try {
		await ready(rPromise, connectP, 'connect() to be entered before the transaction settles')
		const deadline = timers.find((arm) => arm.ms === 50)
		assert.ok(deadline, 'the 50ms deadline timer must be armed before the deadline fires')
		deadline.fn() // the deadline fires while connect() hangs
		// The deadline alone — not a completed connect() — must settle the transaction, so
		// await it while the barrier is still closed: a regression that defers the timeout
		// result until teardown would hang this bounded wait instead of silently passing.
		r = await boundedReal(rPromise, 'the deadline to settle the transaction before connect() returns')
		assert.equal(r.ok, false)
		if (!r.ok) assert.equal(r.error.kind, 'timeout')
	} catch (err) {
		failed = true
		failure = err
	} finally {
		// Always unblock the late connect() so the healthy client it delivers is returned
		// and released, even if an assertion above throws - otherwise nothing dangles.
		releaseGate()
		// Wait (bounded) for the late client to be released IN the cleanup path: if this
		// sat below the try, an assertion failure would skip it and the test could finish
		// while the adapter is still handling the late client. If cleanup also fails, the
		// original assertion failure still wins.
		try {
			await boundedReal(releasedP, 'the late-arriving client to be released')
		} catch (cleanupErr) {
			if (!failed) throw cleanupErr
		}
	}
	if (failed) throw failure

	// The body resumed on an already-aborted signal and returned the healthy client to
	// the pool (the abort event will not fire again).
	assert.equal(released, 1)
	assert.equal(destroyed, 0)
	// The healthy client is returned, not dropped: release() must not carry the deletion
	// flag (true / an Error would ask pg to destroy the slot instead of returning it).
	assert.equal(releaseArgs.length, 1, 'release() is called exactly once')
	assert.ok(!releaseArgs[0], 'release() must return the client without the deletion flag')
	// The late-arriving client is healthy: the abort fired while connect() was still in
	// flight, before BEGIN, so neither BEGIN nor the transaction body may have run on it.
	assert.deepEqual(queries, [], 'no query (BEGIN) may be sent to a late-arriving client')
	assert.equal(bodyEntered, false, 'the transaction body must not run on a late-arriving client')
})

// review9 §1.1: a cb that ignores the abort and still resolves must not reach COMMIT -
// the caller already holds 'timeout' and a commit would double-apply on retry. The guard
// is the deterministic backstop (mssql's teardown is best-effort, so it cannot be the only
// line of defence).
test('pg: a cb that resolves after the deadline does not commit', { timeout: 20_000 }, async (t) => {
	const timers = captureTimers(t)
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

	// The deadline arm is captured synchronously when execTxDynamic calls withTxTimeout, so
	// it can be located (and, in cleanup, re-fired) without waiting for the cb to enter.
	const deadline = timers.find((arm) => arm.ms === 30)
	let failed = false
	let failure: unknown
	try {
		// Wait for the cb to enter, then fire the deadline deterministically: the timer is
		// captured, so only calling its callback advances it - no real 30 ms race. `ready`
		// also watches rPromise from the start, so an early settle surfaces here instead of
		// hanging.
		await ready(rPromise, bodyEnteredP, 'the transaction body to enter before the deadline fires')
		assert.ok(deadline, 'the 30ms deadline timer must be armed before the deadline fires')
		deadline!.fn()
		// The outer call settles at the deadline; bound the wait so a regression that defers
		// the timeout result cannot hang the suite (the test timeout is headroom, not the
		// arbiter - every stage below has its own local bound).
		const r = await boundedReal(rPromise, 'the deadline to settle the transaction')

		// The cb's continuation and the adapter's post-cb commit decision still run
		// asynchronously. bodyDone marks the cb's end; give the adapter's post-callback
		// microtask chain one real event-loop turn so its COMMIT/ROLLBACK decision is final,
		// then wait for release() before counting. Each stage is bounded so a regression that
		// never completes fails the wait instead of hanging the suite.
		await boundedReal(bodyDoneP, 'the transaction body continuation to finish')
		await new Promise<void>((resolve) => { realSetTimeout(resolve, 0) })
		await boundedReal(releasedP, 'the client to be released after the deadline')

		assert.equal(r.ok, false)
		if (!r.ok) assert.equal(r.error.kind, 'timeout')
		assert.equal(commits, 0, 'COMMIT must not be sent after the deadline fired')
		assert.equal(rollbacks, 0, 'no ROLLBACK either: teardown owns the connection on abort')
	} catch (err) {
		failed = true
		failure = err
	} finally {
		// Unblock the cb on every path: it only resumes on its abort signal, so a failure
		// before deadline.fn() would otherwise leave bodyDoneP pending. Re-firing the already
		// armed deadline is idempotent (settle and controller.abort guard against a second
		// run), so this is always safe.
		deadline?.fn()
		try {
			await boundedReal(bodyDoneP, 'the transaction body continuation to finish on cleanup')
		} catch (cleanupErr) {
			if (!failed) throw cleanupErr
		}
		try {
			await boundedReal(releasedP, 'the client to be released on cleanup')
		} catch (cleanupErr) {
			if (!failed) throw cleanupErr
		}
	}
	if (failed) throw failure
})

// review10 §2.1: exec() after the deadline must reject deterministically, not rely on the
// socket teardown. A cb that ignores the abort and calls exec again after the deadline must
// see a rejection (kind 'timeout'), not a statement run on the torn-down transaction.
test('pg: exec inside a transaction rejects after the deadline', { timeout: 20_000 }, async (t) => {
	const timers = captureTimers(t)
	const queries: string[] = []
	let releasedSig!: () => void
	const releasedP = new Promise<void>((resolve) => {
		releasedSig = resolve
	})
	const fakeClient = {
		on(): void {},
		removeListener(): void {},
		release(): void {
			releasedSig()
		},
		connection: { stream: { destroy(): void {} } },
		query: async (arg: unknown): Promise<unknown> => {
			const text = typeof arg === 'string' ? arg : (arg as { text?: string }).text ?? ''
			queries.push(text)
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

	// The deadline arm is captured synchronously when execTxDynamic calls withTxTimeout, so
	// it can be located (and, in cleanup, re-fired) without waiting for the cb to enter.
	const deadline = timers.find((arm) => arm.ms === 30)
	let failed = false
	let failure: unknown
	try {
		// Gate the cb entry, then fire the deadline deterministically - no real 30 ms race.
		await ready(rPromise, bodyEnteredP, 'the transaction body to enter before the deadline fires')
		assert.ok(deadline, 'the 30ms deadline timer must be armed before the deadline fires')
		deadline!.fn()
		// Bound the wait so a regression that defers the timeout result cannot hang the
		// suite (the test timeout is headroom, not the arbiter).
		const r = await boundedReal(rPromise, 'the deadline to settle the transaction')

		// The cb resolves execOutcome before it returns; bound its wait so a cb that never
		// observes its own exec() rejection fails here, not by hanging the suite.
		assert.equal(await boundedReal(execOutcome, 'the late exec() to reject'), true, 'exec after the deadline must reject with kind timeout')
		assert.equal(r.ok, false)
		if (!r.ok) assert.equal(r.error.kind, 'timeout')
		// The cb resolves execOutcome before it returns, and rPromise settled at the deadline;
		// release() also fires at the deadline (teardown), so neither await proves the adapter's
		// post-callback COMMIT/ROLLBACK decision has run - that continuation is still queued.
		// Await the release (bounded) and then skip one real event-loop turn, so a late
		// COMMIT/ROLLBACK lands in the journal before this comparison instead of after it.
		await boundedReal(releasedP, 'the client to be released after the deadline teardown')
		await new Promise<void>((resolve) => realSetTimeout(resolve, 0))
		// The late exec() must have rejected before reaching the driver: only BEGIN ran, and
		// the user's post-deadline statement never went out. Compare the whole log (not just
		// a SELECT 1 absence) so an unexpected COMMIT/ROLLBACK is caught too.
		assert.deepEqual(queries, ['BEGIN'], 'only BEGIN may reach the driver; the late exec and any commit/rollback must not')
	} catch (err) {
		failed = true
		failure = err
	} finally {
		// Unblock the cb on every path: it only resumes on its abort signal, so a failure
		// before deadline.fn() would otherwise leave execOutcome pending. Re-firing the
		// already armed deadline is idempotent, so this is always safe.
		deadline?.fn()
		try {
			await boundedReal(execOutcome, 'the late exec() outcome to settle on cleanup')
		} catch (cleanupErr) {
			if (!failed) throw cleanupErr
		}
		try {
			await boundedReal(releasedP, 'the client to be released on cleanup')
		} catch (cleanupErr) {
			if (!failed) throw cleanupErr
		}
	}
	if (failed) throw failure
})

// review3 follow-up (MaxListenersExceededWarning): the pool reuses the same PoolClient,
// so the error listener added by execStream must be removed before release(), or it
// accumulates one per query and trips the default 10-listener cap. Exercise more
// iterations than the cap and assert the client comes back clean each time.
test('pg: execStream removes its error listener before returning the client to the pool', async (t) => {
	const listenerCounts: number[] = []
	const streamed: boolean[] = []
	const fakeClient = Object.assign(new EventEmitter(), {
		release: (): void => {
			// The listener must already be gone when the client is handed back, not just
			// after the whole loop: record the count at the moment of each release.
			listenerCounts.push(fakeClient.listenerCount('error'))
		},
		// A real pg Client exposes the ReadyForQuery transaction status; execStream reads
		// it before a graceful release (see finding #18). The mock reports idle so the
		// client is released rather than rolled back.
		getTransactionStatus: (): 'I' => 'I',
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
		// Assert exactly one successful finish per iteration: a single array across all
		// 12 queries would let one query emit zero finishes and another two while the
		// totals still looked right.
		const iterFinishes: { kind: string; error?: { kind?: string } }[] = []
		await boundedReal(
			adapter.execStream('SELECT 1', [], (e) => { if (e.kind === 'finish') iterFinishes.push(e as { kind: string; error?: { kind?: string } }) }),
			`execStream (iteration ${i})`,
			5_000,
		)
		assert.equal(iterFinishes.length, 1, `exactly one finish per query (iteration ${i})`)
		assert.equal(iterFinishes[0]!.error, undefined, `the finish must be successful (iteration ${i})`)
	}
	assert.equal(listenerCounts.length, 12, 'the client is released once per query')
	for (const [i, count] of listenerCounts.entries()) {
		assert.equal(count, 0, `the error listener must be removed before release() (iteration ${i})`)
	}
	// Every query must have taken the stream path - the buffered path would mask the
	// Query hand-off (and the per-iteration finish check above pins the outcome).
	assert.equal(streamed.length, 12, 'query() must be called once per query')
	for (const [i, isStream] of streamed.entries()) {
		assert.equal(isStream, true, `the driver must receive a Query, not a buffered text call (iteration ${i})`)
	}
})

// review4 1.1: the deadline can fire while pool.connect() is still in flight; the abort
// event has already fired by the time the listener is attached, so it never runs, and the
// query would go on to execute on a healthy client while the slot is held. The fix reports
// the abort as soon as connect() resolves on an aborted signal and returns the healthy
// client to the pool (no query ran on it), instead of tearing a good slot down.
test('pg: execStream returns a healthy client to the pool when abort fires during connect', { timeout: 20_000 }, async (t) => {
	let releaseGate!: () => void
	const gate = new Promise<void>((resolve) => { releaseGate = resolve })
	let released = 0
	let destroyed = 0
	let queried = 0
	const releaseArgs: unknown[] = []
	let releasedSig!: () => void
	const releasedP = new Promise<void>((resolve) => { releasedSig = resolve })
	let connectStarted!: () => void
	const connectP = new Promise<void>((resolve) => { connectStarted = resolve })
	const fakeClient = {
		on(): void {},
		removeListener(): void {},
		release(arg?: unknown): void { releaseArgs.push(arg); released += 1; releasedSig() },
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

	let failed = false
	let failure: unknown
	try {
		// Bound the wait for connect() entry and watch `run` from the start (an early settle
		// surfaces here with its own cause, not as an unhandledRejection), then bound the
		// aborted run. The gate is opened on the way out so no late connect() dangles even
		// if an assertion below throws.
		await ready(run, connectP, 'connect() to be entered before the stream settles')

		// The aborted call must finish on its own while connect() is still blocked — it
		// must not hang waiting for a client it will never get.
		abort.abort(new Error('timeout: no data'))
		await boundedReal(run, 'execStream must finish on abort, not wait for the client', 5_000)

		const finishes = events.filter((e) => e.kind === 'finish')
		assert.equal(finishes.length, 1, 'exactly one finish must be emitted')
		assert.equal(finishes[0]!.error?.kind, 'aborted', 'the finish reports the abort')
	} catch (err) {
		failed = true
		failure = err
	} finally {
		// Now issue the client: it must be returned to the pool fire-and-forget without a query.
		releaseGate()
		// Wait (bounded) for the client's return IN the cleanup path: an assertion failure
		// above must not skip it and let the test finish while the adapter still holds the
		// late client. If cleanup also fails, the original failure wins.
		try {
			await boundedReal(releasedP, 'the client must be returned to the pool', 5_000)
		} catch (cleanupErr) {
			if (!failed) throw cleanupErr
		}
	}
	if (failed) throw failure

	assert.equal(queried, 0, 'the query must not run after an abort during connect')
	assert.equal(released, 1, 'the healthy client is returned to the pool')
	assert.equal(releaseArgs.length, 1, 'release() is called exactly once')
	assert.ok(!releaseArgs[0], 'release() must return the client without the deletion flag')
	assert.equal(destroyed, 0, 'the socket is not ripped - no query ran on it')
	// Re-check the journal after the late client was handled: the healthy return path
	// (releaseGate → connect() resolves → release(false)) must not emit a second finish.
	const finishesAfterRelease = events.filter((e) => e.kind === 'finish')
	assert.equal(finishesAfterRelease.length, 1, 'exactly one finish must be emitted after the late client is returned')
	assert.equal(finishesAfterRelease[0]!.error?.kind, 'aborted', 'the finish still reports the abort')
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
	const events: { kind: string; row?: Record<string, unknown>; error?: { kind?: string } }[] = []
	const abort = new AbortController()
	const run = adapter.execStream('SELECT :p AS n', [{ name: 'p', value: 1 }], (e) => events.push(e), abort.signal)

	// Let the stream path attach its listeners before driving it. `ready` also watches `run`
	// from the start so an early settle fails the test with its own cause, not a later
	// 'stream never attached' assertion.
	await ready(run, new Promise<void>((resolve) => setImmediate(resolve)), 'execStream to attach its stream listeners')
	assert.ok(stream, 'a parameterized query must take the stream path')

	stream!.emit('row', { n: 1 }, { fields: [{ name: 'n', dataTypeID: 23, dataTypeModifier: -1 }] })
	abort.abort(new Error('timeout'))
	stream!.emit('row', { n: 2 }, { fields: [{ name: 'n', dataTypeID: 23, dataTypeModifier: -1 }] })
	stream!.emit('error', new Error('socket torn down'))
	await boundedReal(run, 'execStream to settle after abort', 5_000)

	// The row delivered BEFORE the abort is the only one that reaches the consumer; the
	// post-abort row must be dropped. Assert its content, not just the count: a regression
	// that lost the first row and surfaced the second would pass a count-only check.
	const rows = events.filter((e) => e.kind === 'row')
	assert.equal(rows.length, 1, 'only the row delivered before abort reaches the consumer')
	assert.deepEqual(rows[0]!.row, { n: 1 }, 'the delivered row is the pre-abort one, not the post-abort row')
	// Pin the exact stream shape: schema → row → finish, nothing more (no second row, no
	// stray rowsAffected/outParams).
	assert.deepEqual(events.map((e) => e.kind), ['schema', 'row', 'finish'], 'the stream must be exactly schema, row, finish')
	assert.equal(destroyed, 1, 'the socket is torn down on abort')
	const finishes = events.filter((e) => e.kind === 'finish')
	assert.equal(finishes.length, 1, 'exactly one finish must be emitted')
	assert.equal(finishes[0]!.error?.kind, 'aborted', 'the finish reports the abort, not a socket error')
})

// review23 2.1: a parameterless multi-statement batch still buffers its result (the
// simple-protocol row stream has no dependable set boundary), so an abort during the await
// has two outcomes that must both end the call promptly with exactly one aborted finish:
//  * the still-in-flight query is rejected by the socket teardown (the common case) - the
//    call settles on the abort alone, never waiting for the driver, and
//  * the result was buffered before the teardown, so the query resolves late - the `done`
//    guard must drop the buffered rows instead of emitting a success finish.
test('pg: execStream settles on abort for a buffered simple-protocol query', async (t) => {
	const adapter = new PgAdapter({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	let currentClient: unknown = null
	t.mock.method(Pool.prototype, 'connect', async () => currentClient as unknown as PoolClient)

	// Phase 1: the teardown rejects the in-flight query. The query's result gate is never
	// opened, so the aborted call must settle on the abort alone - a regression that leaves
	// it waiting for the driver hangs the bounded wait below instead of passing.
	{
		let rejectQuery!: (err: Error) => void
		const gate = new Promise<never>((_resolve, reject) => { rejectQuery = reject })
		let destroyed = 0
		let released = 0
		let releasedSig!: () => void
		const releasedP = new Promise<void>((resolve) => { releasedSig = resolve })
		let queryStarted!: () => void
		const queryP = new Promise<void>((resolve) => { queryStarted = resolve })
		currentClient = {
			on(): void {},
			removeListener(): void {},
			release(): void { released += 1; releasedSig() },
			query: (): unknown => { queryStarted(); return gate },
			connection: { stream: { destroy(): void { destroyed += 1; rejectQuery(new Error('socket torn down')) } } },
		}

		const events: { kind: string; error?: { kind?: string } }[] = []
		const abort = new AbortController()
		const run = adapter.execStream('SELECT 1; SELECT 2', [], (e) => events.push(e), abort.signal)

		await ready(run, queryP, 'the buffered client.query(text) to be entered')
		abort.abort(new Error('timeout'))
		await boundedReal(run, 'execStream to settle on the torn-down socket', 5_000)
		await boundedReal(releasedP, 'the client to be released after the teardown')

		assert.equal(destroyed, 1, 'the socket is torn down on abort')
		assert.equal(released, 1, 'the client is released exactly once')
		assert.deepEqual(events.map((e) => e.kind), ['finish'], 'the journal is exactly one aborted finish')
		assert.equal(events[0]!.error?.kind, 'aborted', 'the finish reports the abort, not a socket error')
	}

	// Phase 2: the result was buffered before the teardown, so the query resolves late.
	// Deliver it only after the abort has torn the socket down synchronously, then re-check
	// the journal - the `done` guard must drop the rows and still report the abort.
	{
		let resolveQuery!: (value: unknown) => void
		const gate = new Promise((resolve) => { resolveQuery = resolve })
		let destroyed = 0
		let released = 0
		let releasedSig!: () => void
		const releasedP = new Promise<void>((resolve) => { releasedSig = resolve })
		let queryStarted!: () => void
		const queryP = new Promise<void>((resolve) => { queryStarted = resolve })
		currentClient = {
			on(): void {},
			removeListener(): void {},
			release(): void { released += 1; releasedSig() },
			query: (): unknown => { queryStarted(); return gate },
			connection: { stream: { destroy(): void { destroyed += 1 } } },
		}

		const events: { kind: string; error?: { kind?: string } }[] = []
		const abort = new AbortController()
		const run = adapter.execStream('SELECT 1; SELECT 2', [], (e) => events.push(e), abort.signal)

		let failed = false
		let caught: unknown
		try {
			await ready(run, queryP, 'the buffered client.query(text) to be entered')
			abort.abort(new Error('timeout'))
			// The socket must be torn down on abort, synchronously, before any late result is
			// handed over - otherwise the test would pass even if the abort kept waiting for
			// the driver's response.
			assert.equal(destroyed, 1, 'the socket is torn down on abort before the late result')
			resolveQuery([{ fields: [{ name: 'n', dataTypeID: 23, dataTypeModifier: -1 }], rows: [{ n: 1 }], rowCount: null, command: 'SELECT' }])
			// Wait for the observable end of the late result's processing - the client release
			// in the finally, which runs after the buffered result was handed to the done-
			// guarded emission - and then assert the whole journal, not just per-kind counts.
			await boundedReal(run, 'execStream to settle after the buffered result', 5_000)
			await boundedReal(releasedP, 'the client to be released after the late result')
			// release() can fire at cancellation before the late buffered result is fully
			// processed; skip one real event-loop turn so the journal reflects every queued
			// continuation before it is asserted.
			await new Promise<void>((resolve) => realSetTimeout(resolve, 0))

			assert.equal(released, 1, 'the client is released exactly once after the late result')
			assert.deepEqual(events.map((e) => e.kind), ['finish'], 'the whole journal is exactly one aborted finish')
			assert.equal(events[0]!.error?.kind, 'aborted', 'the finish reports the abort, not a success')
		} catch (err) {
			failed = true
			caught = err
		} finally {
			// Open the gate on every path (a client.query() that arrives after a failed
			// bounded wait must not block forever on the never-resolved barrier), abort so the
			// stream tears down and settles, and bound the settle so a cleanup that cannot
			// finish fails the wait instead of hanging the suite - the original assertion error
			// still wins.
			resolveQuery([{ fields: [{ name: 'n', dataTypeID: 23, dataTypeModifier: -1 }], rows: [{ n: 1 }], rowCount: null, command: 'SELECT' }])
			abort.abort(new Error('timeout'))
			await boundedReal(run, 'execStream to settle after the buffered result', 5_000).catch(() => {})
		}
		if (failed) throw caught
	}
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

	await ready(run, new Promise<void>((resolve) => setImmediate(resolve)), 'execStream to attach its stream listeners')
	assert.ok(stream, 'a parameterized query must take the stream path')

	// The stream path emits schema lazily on the first row; aborting from that schema
	// handler must stop the row itself and every row after it.
	stream!.emit('row', { n: 1 }, { fields: [{ name: 'n', dataTypeID: 23, dataTypeModifier: -1 }] })
	stream!.emit('row', { n: 2 }, { fields: [{ name: 'n', dataTypeID: 23, dataTypeModifier: -1 }] })
	stream!.emit('error', new Error('socket torn down'))
	await boundedReal(run, 'execStream to settle after the schema-handler abort', 5_000)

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
		// A multi-statement batch delivers one result set per statement; the two sets
		// here mirror what the pg driver actually returns for `SELECT 1; SELECT 2`.
		query: (): unknown => Promise.resolve([
			{ fields: [{ name: 'n', dataTypeID: 23, dataTypeModifier: -1 }], rows: [{ n: 1 }], rowCount: null, command: 'SELECT' },
			{ fields: [{ name: 'n', dataTypeID: 23, dataTypeModifier: -1 }], rows: [{ n: 2 }], rowCount: null, command: 'SELECT' },
		]),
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
	await boundedReal(run, 'execStream to settle after the buffered schema-handler abort', 5_000)

	// The abort from the first set's schema handler must stop the second set entirely and
	// end in one aborted finish: the exact journal is schema then finish, nothing else.
	assert.deepEqual(events.map((e) => e.kind), ['schema', 'finish'], 'the journal is exactly schema then aborted finish')
	assert.equal(events[1]!.error?.kind, 'aborted', 'the finish reports the abort, not a success')
})

// A torn-down socket emits 'error' asynchronously, after the adapter removed its own
// listener. pg's pool only listens on idle clients, so the dropped client must keep a
// no-op listener of its own - otherwise that late event is unhandled and throws. The
// active-query handler must be REPLACED by that no-op, not left behind: a bare
// listener-count / does-not-throw check would pass even if the adapter kept the original
// handler, so remember it before the abort and prove it is gone after the release.
test('pg: a dropped client keeps an error listener for the late socket error', async (t) => {
	let resolveQuery!: (value: unknown) => void
	const gate = new Promise((resolve) => { resolveQuery = resolve })
	let released = 0
	let releasedArg: boolean | undefined
	let releasedSig!: () => void
	const releasedP = new Promise<void>((resolve) => { releasedSig = resolve })
	let destroyed = 0
	const fakeClient = Object.assign(new EventEmitter(), {
		release: (err?: boolean): void => { released += 1; releasedArg = err; releasedSig() },
		query: (): unknown => gate,
		connection: { stream: { destroy(): void { destroyed += 1 } } },
	})
	t.mock.method(Pool.prototype, 'connect', async () => fakeClient as unknown as PoolClient)

	const adapter = new PgAdapter({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	const abort = new AbortController()
	const run = adapter.execStream('SELECT 1; SELECT 2', [], () => {}, abort.signal)

	let failed = false
	let failure: unknown
	try {
		await ready(run, new Promise<void>((resolve) => setImmediate(resolve)), 'execStream to attach its error listener')
		// The adapter has attached its active-query error handler by now: capture it so the
		// post-release check can prove it was removed, not just that *some* listener remains.
		const activeHandlers = fakeClient.listeners('error')
		assert.equal(activeHandlers.length, 1, 'exactly one active error handler is attached before the abort')
		const activeHandler = activeHandlers[0]!
		abort.abort(new Error('timeout'))
		resolveQuery({ fields: [], rows: [], rowCount: null, command: 'SELECT' })
		await boundedReal(run, 'execStream to settle after the dropped-client abort', 5_000)

		// run settling does not prove the background cleanup (drop + release + listener
		// rewiring) finished: wait for release() and give it one real turn, so the late error
		// is emitted against the dropped client's no-op listener, not the active query's.
		await boundedReal(releasedP, 'the dropped client to be released')
		await new Promise<void>((resolve) => realSetTimeout(resolve, 0))

		assert.equal(destroyed, 1)
		assert.equal(released, 1)
		// The dropped client must be culled, not returned: release(true) removes it from the
		// pool. A mock that ignores the argument would pass even if the adapter released the
		// torn-down client as healthy (release(false)), poisoning the next borrower.
		assert.equal(releasedArg, true, 'the single release() must cull the client (release(true))')
		// The active-query handler must be removed and replaced by the safe no-op: an adapter
		// that kept the original handler would still satisfy a bare listenerCount >= 1, but the
		// original handler is tied to the finished query and must not be the one catching the
		// late event (it would also re-trigger `broken` logic on a pool reuse).
		assert.ok(!fakeClient.listeners('error').includes(activeHandler), 'the active-query error handler must be removed before the client is dropped')
		assert.ok(fakeClient.listenerCount('error') >= 1, 'the dropped client must keep an error listener')
		assert.doesNotThrow(() => fakeClient.emit('error', new Error('socket torn down')))
	} catch (err) {
		failed = true
		failure = err
	} finally {
		// Cancel the request and open the gate on every path - a handler-count assertion that
		// fires before the abort must not leave the mock query() blocked on the never-resolved
		// gate, and the late client must still be cleaned up. Bound the settle so a cleanup
		// that cannot finish fails the wait instead of hanging the suite; the original
		// assertion error still wins.
		abort.abort(new Error('timeout'))
		resolveQuery({ fields: [], rows: [], rowCount: null, command: 'SELECT' })
		try {
			await boundedReal(run, 'execStream to settle after the dropped-client abort', 5_000)
		} catch (cleanupErr) {
			if (!failed) throw cleanupErr
		}
	}
	if (failed) throw failure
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

// Duplicate aliases in the result must be rejected up front, not silently collapsed by
// pg's object mode. Two streaming shapes exercise the two check sites (first 'row' and
// the 'end' metadata), and the tx path proves a swallowed validation error still blocks
// COMMIT.
test('pg: execStream rejects duplicate aliases from the end metadata of an empty result', async (t) => {
	let stream: Query | undefined
	let releasedHealthy = 0
	const fakeClient = {
		on(): void {},
		removeListener(): void {},
		release: (err?: boolean | Error): void => { if (!err) releasedHealthy += 1 },
		query: (arg: unknown): unknown => {
			if (arg instanceof Query) { stream = arg; return arg }
			return Promise.resolve({ rows: [], rowCount: null, command: 'SELECT' })
		},
		connection: { stream: { destroy(): void {} } },
		getTransactionStatus: (): 'I' => 'I',
	}
	t.mock.method(Pool.prototype, 'connect', async () => fakeClient as unknown as PoolClient)

	const adapter = new PgAdapter({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	const events: { kind: string; error?: { kind?: string; code?: string } }[] = []
	const run = adapter.execStream('SELECT :p AS x, :q AS x', [{ name: 'p', value: 1 }, { name: 'q', value: 2 }], (e) => events.push(e))

	await ready(run, new Promise<void>((resolve) => setImmediate(resolve)), 'execStream to attach its stream listeners')
	assert.ok(stream, 'a parameterized query must take the stream path')

	// A zero-row result never fires 'row', so the duplicate check must run on the 'end'
	// metadata too (`SELECT 1 AS x, 2 AS x WHERE false`).
	stream!.emit('end', { fields: [{ name: 'x' }, { name: 'x' }], rowCount: 0, command: 'SELECT' })
	await boundedReal(run, 'execStream to settle after the end-metadata duplicate check', 5_000)

	assert.deepEqual(events.map((e) => e.kind), ['finish'], 'no schema or rows: exactly one finish')
	assert.equal(events[0]!.error?.kind, 'query', 'the finish reports a query error')
	assert.equal(events[0]!.error?.code, 'DUPLICATE_COLUMN', 'the synthetic duplicate-column code is reported')
	assert.equal(releasedHealthy, 1, 'the healthy client is still returned to the pool (the connection is fine)')
})

test('pg: execStream rejects duplicate aliases in the first row and drops the active query', async (t) => {
	let stream: Query | undefined
	let destroyed = 0
	let releasedHealthy = 0
	let releasedDrop = 0
	const fakeClient = {
		on(): void {},
		removeListener(): void {},
		release: (err?: boolean | Error): void => { if (err) releasedDrop += 1; else releasedHealthy += 1 },
		query: (arg: unknown): unknown => {
			if (arg instanceof Query) { stream = arg; return arg }
			return Promise.resolve({ rows: [], rowCount: null, command: 'SELECT' })
		},
		connection: { stream: { destroy(): void { destroyed += 1 } } },
	}
	t.mock.method(Pool.prototype, 'connect', async () => fakeClient as unknown as PoolClient)

	const adapter = new PgAdapter({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	const events: { kind: string; error?: { kind?: string; code?: string } }[] = []
	const run = adapter.execStream('SELECT :p AS x, :q AS x', [{ name: 'p', value: 1 }, { name: 'q', value: 2 }], (e) => events.push(e))

	await ready(run, new Promise<void>((resolve) => setImmediate(resolve)), 'execStream to attach its stream listeners')
	assert.ok(stream, 'a parameterized query must take the stream path')

	// The first row's metadata carries duplicate aliases: reject before any schema/row is
	// delivered, cancel the still-streaming query, and drop the client so the next
	// borrower never queues behind it.
	stream!.emit('row', { x: 1 }, { fields: [{ name: 'x' }, { name: 'x' }] })
	await boundedReal(run, 'execStream to settle after the first-row duplicate check', 5_000)

	assert.deepEqual(events.map((e) => e.kind), ['finish'], 'no schema or rows: exactly one finish')
	assert.equal(events[0]!.error?.kind, 'query', 'the finish reports a query error')
	assert.equal(events[0]!.error?.code, 'DUPLICATE_COLUMN', 'the synthetic duplicate-column code is reported')
	assert.equal(destroyed, 1, 'the still-streaming query is cancelled (socket destroyed)')
	assert.equal(releasedDrop, 1, 'the client is dropped, not returned to the pool healthy')
	assert.equal(releasedHealthy, 0, 'the client must not be returned as healthy')
})

test('pg: a swallowed duplicate-alias error from exec() still blocks COMMIT', async (t) => {
	let commitCount = 0
	let rollbackCount = 0
	const fakeClient = {
		on(): void {},
		removeListener(): void {},
		release(): void {},
		connection: { stream: { destroy(): void {} } },
		query: async (arg: unknown): Promise<unknown> => {
			const text = typeof arg === 'string' ? arg : (arg as { text?: string }).text
			if (text === 'BEGIN') return { rows: [], rowCount: null, command: 'BEGIN' }
			if (text === 'COMMIT') { commitCount += 1; return { rows: [], rowCount: null, command: 'COMMIT' } }
			if (text === 'ROLLBACK') { rollbackCount += 1; return { rows: [], rowCount: null, command: 'ROLLBACK' } }
			// The INSERT..RETURNING succeeds on the server, but its result carries two
			// same-named columns: the success handler must reject it before it is returned.
			return { rows: [{ x: 1 }], fields: [{ name: 'x' }, { name: 'x' }], rowCount: 1, command: 'INSERT' }
		},
	}
	t.mock.method(Pool.prototype, 'connect', async () => fakeClient as unknown as PoolClient)

	const adapter = new PgAdapter({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	let caughtCode: string | undefined
	const r = await adapter.execTxDynamic(async (exec) => {
		try {
			await exec('INSERT INTO t (a, b) VALUES (1, 2) RETURNING a AS x, b AS x', [])
		} catch (err) {
			caughtCode = (err as { code?: string }).code
		}
		return undefined
	})

	assert.equal(caughtCode, 'DUPLICATE_COLUMN', 'the callback saw the duplicate-column rejection')
	assert.equal(r.ok, false)
	if (!r.ok) {
		assert.equal(r.error.kind, 'query', 'the transaction reports the query error')
		assert.equal(r.error.code, 'DUPLICATE_COLUMN', 'the duplicate-column code survives the rollback path')
	}
	assert.equal(commitCount, 0, 'a swallowed validation error must still block COMMIT')
	assert.equal(rollbackCount, 1, 'the transaction rolls back instead of committing')
})

// #21: three built-in OIDs were missing from the type table and came back as numeric strings
// (2287 record[], 4072 jsonpath, 5069 xid8). They must map to readable names like every other
// built-in type, so `kind` never falls back to a raw OID.
test('pg: toSchema maps record[]/jsonpath/xid8 to readable names', async () => {
	const schema = toSchema([
		{ name: 'r', tableID: 0, columnID: 0, dataTypeID: 2287, dataTypeSize: -1, dataTypeModifier: -1, format: 'text' },
		{ name: 'j', tableID: 0, columnID: 0, dataTypeID: 4072, dataTypeSize: -1, dataTypeModifier: -1, format: 'text' },
		{ name: 'x', tableID: 0, columnID: 0, dataTypeID: 5069, dataTypeSize: -1, dataTypeModifier: -1, format: 'text' },
	])
	assert.equal(schema[0]!.kind, 'record[]')
	assert.equal(schema[1]!.kind, 'jsonpath')
	assert.equal(schema[2]!.kind, 'xid8')
})

// #22: the standard_conforming_strings guard recognised only the bare name; a SET/RESET
// written with the name quoted (a case-sensitive identifier) slipped through and would flip
// the session mode away from on. The quoted spelling must be rejected before connect(), like
// the bare one.
test('pg: SET/RESET with the name quoted is still rejected', async (t) => {
	const adapter = new PgAdapter({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	let connected = 0
	t.mock.method(Pool.prototype, 'connect', async () => { connected += 1; throw new Error('unreachable') })
	for (const sql of [
		'SET "standard_conforming_strings" = off',
		'SET "standard_conforming_strings" TO off',
		'RESET "standard_conforming_strings"',
	]) {
		const events: { kind: string; error?: { kind?: string; message?: string } }[] = []
		await adapter.execStream(sql, [], (e) => events.push(e))
		assert.equal(events.length, 1, `${sql}: exactly one finish`)
		assert.equal(events[0]!.kind, 'finish')
		assert.equal(events[0]!.error?.kind, 'query', `${sql}: the guard reports a query error`)
		assert.match(events[0]!.error?.message ?? '', /standard_conforming_strings is pinned/, `${sql}: the pinned-mode message`)
	}
	assert.equal(connected, 0, 'the guard rejects before connect() is ever reached')
})

// #23: the duplicate check compared parameter entries by reference identity, so the same
// object listed twice passed. A name is ambiguous if it appears more than once in the array,
// regardless of identity - but only a name a placeholder actually uses must be rejected.
test('pg: the same param object twice is a duplicate, rejected only when used', async (t) => {
	const adapter = new PgAdapter({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	let connected = 0
	t.mock.method(Pool.prototype, 'connect', async () => { connected += 1; throw new Error('unreachable') })
	const p = { name: 'x', value: 1 }
	// Referenced by a placeholder: must be rejected before connect().
	{
		const events: { kind: string; error?: { kind?: string; message?: string } }[] = []
		await adapter.execStream('SELECT :x', [p, p], (e) => events.push(e))
		assert.equal(events.length, 1)
		assert.equal(events[0]!.kind, 'finish')
		assert.equal(events[0]!.error?.kind, 'query')
		assert.match(events[0]!.error?.message ?? '', /duplicate parameter name: x/)
	}
	// The same duplicated name left unused: buildQuery must tolerate it and reach connect().
	{
		const events: { kind: string; error?: { message?: string } }[] = []
		await adapter.execStream('SELECT 1', [p, p], (e) => events.push(e))
		assert.equal(events.length, 1)
		assert.equal(events[0]!.kind, 'finish')
		assert.doesNotMatch(events[0]!.error?.message ?? '', /duplicate/, 'an unused duplicate name must not block the query')
	}
	assert.equal(connected, 1, 'only the unused-duplicate call reached connect(); the referenced duplicate was rejected first')
})

// #26: buildQuery numbered named params from $1 without accounting for a native positional
// reference already in the SQL, so `SELECT $1 AS a, :x AS b` became `SELECT $1 AS a, $1 AS b`
// (both columns got x) and the user's own $1 was silently dropped. A positional reference in
// code must be rejected before connect(); one inside a string, a comment, a dollar-quote, a
// quoted identifier, or continuing a longer identifier (my$1) is not a reference.
test('pg: a positional $N in code is rejected; in text/identifier it is not', async (t) => {
	const adapter = new PgAdapter({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	let connected = 0
	t.mock.method(Pool.prototype, 'connect', async () => { connected += 1; throw new Error('unreachable') })
	const rejected = ['SELECT $1 AS a, :x AS b', 'SELECT $10 AS a, :x AS b', 'SELECT $1, $2, :x']
	for (const sql of rejected) {
		const events: { kind: string; error?: { kind?: string; message?: string } }[] = []
		await adapter.execStream(sql, [{ name: 'x', value: 1 }], (e) => events.push(e))
		assert.equal(events.length, 1, `${sql}: exactly one finish`)
		assert.equal(events[0]!.kind, 'finish')
		assert.equal(events[0]!.error?.kind, 'query', `${sql}: reported as a query error`)
		assert.match(events[0]!.error?.message ?? '', /positional parameter/, `${sql}: the positional reference is named`)
	}
	assert.equal(connected, 0, 'a positional reference is rejected before connect()')
	const allowed = [
		"SELECT '$1', :x",
		'SELECT 1, :x -- $1',
		'SELECT $$ $1 $$, :x',
		'SELECT "a$1", :x',
		'SELECT my$1, :x',
	]
	for (const sql of allowed) {
		const events: { kind: string; error?: { message?: string } }[] = []
		await adapter.execStream(sql, [{ name: 'x', value: 1 }], (e) => events.push(e))
		assert.equal(events[0]!.kind, 'finish', `${sql}: finishes`)
		assert.doesNotMatch(events[0]!.error?.message ?? '', /positional parameter/, `${sql}: not a positional reference`)
	}
	assert.equal(connected, allowed.length, 'every non-reference query reached connect()')
})

// #24: a cancelled connect used to stay in pg-pool's uncancellable wait queue, so aborted
// calls piled up and each stole a slot ahead of live ones. The adapter now gates admission in
// front of pool.connect(); a cancelled queued request must be removed before it ever reaches
// the pool, so pool.connect() is only ever called for a live request.
test('pg: a cancelled queued connect never takes a pool slot', { timeout: 20_000 }, async (t) => {
	const connectCalls: Array<{ resolve: (c: PoolClient) => void }> = []
	t.mock.method(Pool.prototype, 'connect', () => new Promise<PoolClient>((resolve) => { connectCalls.push({ resolve }) }))
	const adapter = new PgAdapter({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)

	// Hold the only slot.
	const holdEvents: { kind: string }[] = []
	const hold = adapter.execStream('SELECT 1', [], (e) => { holdEvents.push(e) })

	// Shrink the (now-existing) pool's max to 1 so the held connect saturates it and the next
	// connect() queues in the adapter's admission gate instead of reaching the pool.
	const pool = (adapter as unknown as { _pool?: Pool })._pool
	assert.ok(pool, 'the pool must exist after the first connect()')
	;(pool as unknown as { options: { max?: number } }).options.max = 1

	// A second call queues behind the held slot.
	const abort = new AbortController()
	const cancelEvents: { kind: string; error?: { kind?: string } }[] = []
	const cancel = adapter.execStream('SELECT 1', [], (e) => { cancelEvents.push(e) }, abort.signal)

	// The admission decision runs synchronously inside connect() (before execStream's first
	// await); one turn lets any stray async settle.
	await new Promise<void>((resolve) => setImmediate(resolve))
	assert.equal(connectCalls.length, 1, 'only the held call reaches pool.connect(); the second waits in admission')

	abort.abort(new Error('timeout'))
	await boundedReal(cancel, 'the cancelled queued call to settle', 5_000)
	assert.equal(connectCalls.length, 1, 'the cancelled queued call never reached pool.connect()')
	assert.deepEqual(cancelEvents.map((e) => e.kind), ['finish'], 'the cancelled call ends in exactly one finish')
	assert.equal(cancelEvents[0]!.error?.kind, 'aborted')

	// Free the held slot: the held call completes on its own client, and the cancelled call
	// (already removed) must not consume a slot in its place.
	const fakeClient = Object.assign(new EventEmitter(), {
		release: (): void => {},
		getTransactionStatus: (): 'I' => 'I',
		query: (arg: unknown): unknown => {
			if (arg instanceof Query) {
				queueMicrotask(() => arg.emit('end', { fields: [], rowCount: null, command: 'SELECT' }))
				return arg
			}
			return Promise.resolve({ fields: [], rows: [], rowCount: null })
		},
	})
	connectCalls[0]!.resolve(fakeClient as unknown as PoolClient)
	await boundedReal(hold, 'the held call to finish after its client arrives', 5_000)
	assert.equal(connectCalls.length, 1, 'the held call is the only pool.connect() ever made')
	assert.equal(holdEvents.filter((e) => e.kind === 'finish').length, 1)
})

// #25: after a client was acquired, an abort tore the socket down but the call still waited
// for the driver to settle the query - which may never happen. The query await must be raced
// against the signal, so the call settles on the abort alone and drops the client regardless
// of the driver's (late or absent) outcome.
test('pg: execStream settles and drops the client on abort even if the driver never answers', { timeout: 20_000 }, async (t) => {
	let releasedArg: unknown
	let released = 0
	let releasedSig!: () => void
	const releasedP = new Promise<void>((resolve) => { releasedSig = resolve })
	let destroyed = 0
	let queryStarted!: () => void
	const queryP = new Promise<void>((resolve) => { queryStarted = resolve })
	const fakeClient = {
		on(): void {},
		removeListener(): void {},
		release(arg?: unknown): void { releasedArg = arg; released += 1; releasedSig() },
		// The driver NEVER settles: no resolve, no reject, no stream end/error. The abort must
		// finish the call by itself.
		query: (): unknown => { queryStarted(); return new Promise<never>(() => {}) },
		connection: { stream: { destroy(): void { destroyed += 1 } } },
	}
	t.mock.method(Pool.prototype, 'connect', async () => fakeClient as unknown as PoolClient)

	const adapter = new PgAdapter({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	const events: { kind: string; error?: { kind?: string } }[] = []
	const abort = new AbortController()
	const run = adapter.execStream('SELECT 1; SELECT 2', [], (e) => events.push(e), abort.signal)

	await ready(run, queryP, 'the buffered client.query(text) to be entered')
	abort.abort(new Error('timeout'))
	await boundedReal(run, 'execStream to settle on the abort alone (driver never answers)', 5_000)
	await boundedReal(releasedP, 'the client to be dropped on abort', 5_000)

	assert.equal(destroyed, 1, 'the socket is torn down on abort')
	assert.equal(released, 1, 'the client is released exactly once')
	assert.equal(releasedArg, true, 'the client is dropped (release(true)), not returned healthy')
	assert.deepEqual(events.map((e) => e.kind), ['finish'], 'the journal is exactly one aborted finish')
	assert.equal(events[0]!.error?.kind, 'aborted', 'the finish reports the abort, not a driver error')
})

// #26: the first-recordset detection keyed on command === 'SELECT', missing FETCH over a
// zero-column cursor (fields: [], command: 'FETCH') and dropping its rows. A row-returning
// command with zero columns is still a recordset.
test('pg: a FETCH with zero columns is still the first recordset', async (t) => {
	const fakeClient = {
		on(): void {},
		removeListener(): void {},
		release(): void {},
		connection: { stream: { destroy(): void {} } },
		query: async (arg: unknown): Promise<unknown> => {
			const text = typeof arg === 'string' ? arg : (arg as { text?: string }).text
			if (text === 'BEGIN' || text === 'COMMIT' || text === 'ROLLBACK') return { rows: [], rowCount: null, command: text }
			// `UPDATE ...; FETCH ALL FROM cur` over a zero-column cursor: the FETCH result is a
			// recordset whose RowDescription has zero fields, which pg surfaces as fields: []
			// exactly like the leading DML's. The rows must still be kept.
			return [
				{ rows: [], rowCount: 1, command: 'UPDATE' },
				{ rows: [{}, {}], fields: [], command: 'FETCH', rowCount: 2 },
			]
		},
	}
	t.mock.method(Pool.prototype, 'connect', async () => fakeClient as unknown as PoolClient)
	const adapter = new PgAdapter({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	const r = await adapter.execTxDynamic(async (exec) => {
		const res = await exec('UPDATE t SET x = 1; FETCH ALL FROM cur', [])
		assert.equal(res.rows.length, 2, 'the zero-column FETCH rows are kept')
		return undefined
	})
	assert.equal(r.ok, true)
})

// scan-20261205-0011 #19: the OID table mapped the arrays of several built-in scalars but not
// the scalars themselves (aclitem 1033, pg_snapshot 5038, the multiranges), so `kind` fell back
// to a raw numeric OID. This auto-checks the table against the live pg_type catalog: every
// mapped built-in array must have its element (scalar) type mapped too, so the inconsistency
// cannot return silently.
test('pg: every mapped built-in array has its element type mapped (catalog auto-check)', { skip }, async () => {
	const client = new Client({ host: conn!.host, port: conn!.port ?? 5432, database: conn!.database, user: conn!.user, password: conn!.password })
	await client.connect()
	try {
		const res = await client.query('SELECT oid, typname, typcategory, typelem FROM pg_type WHERE oid < 16384 ORDER BY oid')
		const rows = res.rows as Array<{ oid: number; typname: string; typcategory: string; typelem: number }>
		const missing: string[] = []
		for (const t of rows) {
			if (t.typcategory !== 'A') continue
			if (!(t.oid in PG_TYPE_NAME)) continue
			if (t.typelem === 0 || !(t.typelem in PG_TYPE_NAME)) missing.push(`${t.typname} (${t.oid}) -> elem ${t.typelem}`)
		}
		assert.deepEqual(missing, [], 'a mapped built-in array must have its element type mapped')
	} finally {
		await client.end()
	}
})

// scan-20261205-0011 #20: splitting on ';' treated the semicolons inside a SQL-standard
// `BEGIN ATOMIC ... END` function/procedure body as statement boundaries, so the body's closing
// `END` was isolated and rejected as a transaction-control statement. The whole DDL must parse
// as a single statement and reach the driver.
test('pg: BEGIN ATOMIC ... END body is not mistaken for a transaction-control statement (#20)', async (t) => {
	const sent: string[] = []
	const fakeClient = {
		on(): void {},
		removeListener(): void {},
		release(): void {},
		connection: { stream: { destroy(): void {} } },
		query: async (arg: unknown): Promise<unknown> => {
			const text = typeof arg === 'string' ? arg : (arg as { text?: string }).text ?? ''
			sent.push(text)
			if (text === 'BEGIN' || text === 'COMMIT' || text === 'ROLLBACK') return { rows: [], rowCount: null, command: text }
			return { rows: [], rowCount: 0, command: 'CREATE' }
		},
	}
	t.mock.method(Pool.prototype, 'connect', async () => fakeClient as unknown as PoolClient)
	const adapter = new PgAdapter({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	const ddls = [
		'CREATE FUNCTION f() RETURNS int LANGUAGE SQL BEGIN ATOMIC SELECT 1; SELECT 2; END',
		'CREATE FUNCTION g(x int) RETURNS int LANGUAGE SQL BEGIN ATOMIC SELECT CASE WHEN x > 0 THEN 1 ELSE 0 END; SELECT 2; END',
		'CREATE PROCEDURE p() LANGUAGE SQL BEGIN ATOMIC SELECT 1; SELECT 2; END',
	]
	const r = await adapter.execTxDynamic(async (exec) => {
		for (const ddl of ddls) await exec(ddl, [])
		return undefined
	})
	assert.equal(r.ok, true, r.ok ? '' : r.error.message)
	for (const ddl of ddls) assert.ok(sent.includes(ddl), `the DDL reached the driver: ${ddl}`)
})

// scan-20261205-0011 #21: DISCARD ALL resets every session GUC - including
// standard_conforming_strings, which the adapter pins to `on` - so it must be rejected exactly
// like RESET ALL, before a pool slot is ever borrowed.
test('pg: DISCARD ALL is rejected (it resets standard_conforming_strings) (#21)', async (t) => {
	const adapter = new PgAdapter({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	let connected = 0
	t.mock.method(Pool.prototype, 'connect', async () => { connected += 1; throw new Error('unreachable') })
	for (const sql of ['DISCARD ALL', 'discard all']) {
		const events: { kind: string; error?: { kind?: string; message?: string } }[] = []
		await adapter.execStream(sql, [], (e) => events.push(e))
		assert.equal(events.length, 1, `${sql}: exactly one finish`)
		assert.equal(events[0]!.kind, 'finish')
		assert.equal(events[0]!.error?.kind, 'query', `${sql}: the guard reports a query error`)
		assert.match(events[0]!.error?.message ?? '', /standard_conforming_strings is pinned/, `${sql}: the pinned-mode message`)
	}
	assert.equal(connected, 0, 'the guard rejects before connect() is ever reached')
})

// scan-20261205-0011 #22: the admission counter was shared across pool instances, so close()
// with every slot still checked out left the old pool's count gating a fresh pool built by a
// later connect() - which then queued forever (nothing would free a slot the fresh pool never
// issued). The counter is now per pool instance: a fresh pool admits at once.
test("pg: a fresh pool built after close() is not gated by the closed pool's slots (#22)", { timeout: 20_000 }, async (t) => {
	const connectCalls: Array<{ resolve: (c: PoolClient) => void }> = []
	t.mock.method(Pool.prototype, 'connect', () => new Promise<PoolClient>((resolve) => { connectCalls.push({ resolve }) }))
	const adapter = new PgAdapter({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)

	// Hold every default-pool slot (max 10).
	const held: Array<Promise<unknown>> = []
	for (let i = 0; i < 10; i++) held.push(adapter.execStream('SELECT 1', [], () => {}))
	await new Promise<void>((resolve) => setImmediate(resolve))
	assert.equal(connectCalls.length, 10, 'all ten default-pool slots are held')

	// close() with every slot still checked out must drop the old pool's admission state, not
	// leave its counter gating a future pool.
	await boundedReal(adapter.close(), 'close() with every slot held', 5_000)
	await Promise.all(held)

	// A connect() after close() builds a fresh pool whose counter starts at zero, so it reaches
	// pool.connect() immediately instead of queuing behind the closed pool's ten slots.
	const fresh = adapter.execStream('SELECT 1', [], () => {})
	await new Promise<void>((resolve) => setImmediate(resolve))
	assert.equal(connectCalls.length, 11, 'the fresh pool admitted its own slot at once')

	// Resolve the fresh connect so the stream settles and nothing lingers.
	const fakeClient = Object.assign(new EventEmitter(), {
		release: (): void => {},
		getTransactionStatus: (): 'I' => 'I',
		query: (arg: unknown): unknown => {
			if (arg instanceof Query) {
				queueMicrotask(() => arg.emit('end', { fields: [], rowCount: null, command: 'SELECT' }))
				return arg
			}
			return Promise.resolve({ fields: [], rows: [], rowCount: null })
		},
	})
	connectCalls[10]!.resolve(fakeClient as unknown as PoolClient)
	await boundedReal(fresh, 'the fresh execStream to settle', 5_000)
})

// scan-20261205-0012 #19: the boundary scanner matched a keyword only on its right side, so an
// identifier that merely ENDS in the keyword was misread: `weekend` closed the body early (and
// the real END was then isolated as a transaction END), while `atbegin atomic` opened a phantom
// body that swallowed every later ';'. Identifiers must be read whole, so the DDL parses as ONE
// statement and a trailing COMMIT still surfaces as tx control.
test('pg: an identifier ending in END inside a body is not its closing END (#19)', async (t) => {
	const sent: string[] = []
	const fakeClient = {
		on(): void {},
		removeListener(): void {},
		release(): void {},
		connection: { stream: { destroy(): void {} } },
		query: async (arg: unknown): Promise<unknown> => {
			const text = typeof arg === 'string' ? arg : (arg as { text?: string }).text ?? ''
			sent.push(text)
			if (text === 'BEGIN' || text === 'COMMIT' || text === 'ROLLBACK') return { rows: [], rowCount: null, command: text }
			return { rows: [], rowCount: 0, command: 'CREATE' }
		},
	}
	t.mock.method(Pool.prototype, 'connect', async () => fakeClient as unknown as PoolClient)
	const adapter = new PgAdapter({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)

	// `weekend` must not close the BEGIN ATOMIC body early: the closing END is the body's, not a
	// transaction END, so the whole DDL is one statement and reaches the driver.
	const ddl = 'CREATE FUNCTION f() RETURNS int LANGUAGE SQL BEGIN ATOMIC SELECT weekend; SELECT 2; END'
	const r = await adapter.execTxDynamic(async (exec) => {
		await exec(ddl, [])
		return undefined
	})
	assert.equal(r.ok, true, r.ok ? '' : r.error.message)
	assert.ok(sent.includes(ddl), 'the DDL reached the driver as one statement')
})

// scan-20261205-0012 #19 (reverse error): `atbegin atomic` was read as BEGIN ATOMIC, so the
// scanner left a phantom body open and never checked the following COMMIT - the managed
// transaction would end early. With a whole-token read, the COMMIT surfaces and is rejected.
test('pg: an identifier ending in BEGIN followed by ATOMIC does not hide a later COMMIT (#19)', async (t) => {
	let commitSent = 0
	const fakeClient = {
		on(): void {},
		removeListener(): void {},
		release(): void {},
		connection: { stream: { destroy(): void {} } },
		query: async (arg: unknown): Promise<unknown> => {
			const text = typeof arg === 'string' ? arg : (arg as { text?: string }).text
			if (text === 'BEGIN') return { rows: [], rowCount: null, command: 'BEGIN' }
			if (text === 'COMMIT') { commitSent += 1; return { rows: [], rowCount: null, command: 'COMMIT' } }
			if (text === 'ROLLBACK') return { rows: [], rowCount: null, command: 'ROLLBACK' }
			return { rows: [], rowCount: 0, command: 'SELECT' }
		},
	}
	t.mock.method(Pool.prototype, 'connect', async () => fakeClient as unknown as PoolClient)
	const adapter = new PgAdapter({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)

	let caught: { kind?: string; message?: string } | undefined
	const r = await adapter.execTxDynamic(async (exec) => {
		try {
			await exec('SELECT * FROM atbegin atomic; COMMIT', [])
		} catch (err) {
			caught = err as { kind?: string; message?: string }
		}
		return undefined
	})

	assert.ok(caught, 'exec() must reject the batch whose COMMIT follows a phantom body')
	assert.equal(caught!.kind, 'tx')
	assert.match(caught!.message ?? '', /transaction-control statement \(COMMIT\)/)
	assert.equal(r.ok, false)
	if (!r.ok) assert.equal(r.error.kind, 'tx', 'the transaction reports the tx-control rejection')
	assert.equal(commitSent, 0, 'COMMIT must never reach the driver')
})

// scan-20261205-0013 #19: BEGIN ATOMIC used to open a routine body at any non-first position,
// so in `SELECT begin atomic FROM t` (a column named `begin` and its alias `atomic`) the
// scanner swallowed the later ';' and the trailing COMMIT that ends the managed transaction
// slipped through to the driver. A BEGIN ATOMIC must open a body ONLY after a CREATE FUNCTION
// / CREATE PROCEDURE header; anywhere else the words are ordinary identifiers and the COMMIT
// must still surface as tx control.
test('pg: BEGIN ATOMIC outside a CREATE routine does not hide a later COMMIT (#19)', async (t) => {
	let commitSent = 0
	const fakeClient = {
		on(): void {},
		removeListener(): void {},
		release(): void {},
		connection: { stream: { destroy(): void {} } },
		query: async (arg: unknown): Promise<unknown> => {
			const text = typeof arg === 'string' ? arg : (arg as { text?: string }).text
			if (text === 'BEGIN') return { rows: [], rowCount: null, command: 'BEGIN' }
			if (text === 'COMMIT') { commitSent += 1; return { rows: [], rowCount: null, command: 'COMMIT' } }
			if (text === 'ROLLBACK') return { rows: [], rowCount: null, command: 'ROLLBACK' }
			return { rows: [], rowCount: 0, command: 'SELECT' }
		},
	}
	t.mock.method(Pool.prototype, 'connect', async () => fakeClient as unknown as PoolClient)
	const adapter = new PgAdapter({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)

	let caught: { kind?: string; message?: string } | undefined
	const r = await adapter.execTxDynamic(async (exec) => {
		try {
			// `begin` is a column and `atomic` its alias - NOT a routine body - so the trailing
			// COMMIT must be read as tx control and rejected.
			await exec('SELECT begin atomic FROM t; COMMIT', [])
		} catch (err) {
			caught = err as { kind?: string; message?: string }
		}
		return undefined
	})

	assert.ok(caught, 'exec() must reject the batch whose COMMIT follows BEGIN ATOMIC-looking identifiers')
	assert.equal(caught!.kind, 'tx')
	assert.match(caught!.message ?? '', /transaction-control statement \(COMMIT\)/)
	assert.equal(r.ok, false)
	if (!r.ok) assert.equal(r.error.kind, 'tx', 'the transaction reports the tx-control rejection')
	assert.equal(commitSent, 0, 'COMMIT must never reach the driver')
})

// scan-20261205-0012 #20 / scan-20261205-0013 #20: SET/SESSION/LOCAL/RESET keywords are matched
// case-insensitively (PostgreSQL accepts any casing), and so is the quoted name - PostgreSQL
// resolves a GUC parameter name without regard to ASCII case even for a quoted identifier, so
// `SET "STANDARD_CONFORMING_STRINGS" = off` is still the pinned parameter and must be rejected,
// not smuggled past the guard.
test('pg: quoted parameter names are matched ASCII case-insensitively (#20)', async (t) => {
	const adapter = new PgAdapter({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	let connected = 0
	t.mock.method(Pool.prototype, 'connect', async () => { connected += 1; throw new Error('unreachable') })
	for (const sql of [
		'set "standard_conforming_strings" = off',
		'sEt session "standard_conforming_strings" = off',
		'SET local "standard_conforming_strings" TO off',
		'rEsEt "standard_conforming_strings"',
		'RESET session "standard_conforming_strings"',
		// A quoted name in a different ASCII casing is the SAME GUC parameter: GUC names are
		// looked up case-insensitively even when quoted, so these must be rejected too.
		'SET "STANDARD_CONFORMING_STRINGS" = off',
		'SET "Standard_Conforming_Strings" TO off',
		'RESET "STANDARD_CONFORMING_STRINGS"',
		'RESET session "Standard_Conforming_Strings"',
	]) {
		const events: { kind: string; error?: { kind?: string; message?: string } }[] = []
		await adapter.execStream(sql, [], (e) => events.push(e))
		assert.equal(events.length, 1, `${sql}: exactly one finish`)
		assert.equal(events[0]!.kind, 'finish')
		assert.equal(events[0]!.error?.kind, 'query', `${sql}: the guard reports a query error`)
		assert.match(events[0]!.error?.message ?? '', /standard_conforming_strings is pinned/, `${sql}: the pinned-mode message`)
	}
	assert.equal(connected, 0, 'the guard rejects before connect() is ever reached')
})

// scan-20261205-0013 #20: RESET ALL was checked without a right token boundary, so a RESET of
// a different parameter whose name merely STARTS with "all" (e.g. RESET allocation) was wrongly
// blocked. ALL must be recognised only as a standalone keyword: RESET ALL is rejected, but a
// RESET of another parameter reaches connect().
test('pg: RESET ALL is a whole keyword; RESET of another parameter is not blocked (#20)', async (t) => {
	const adapter = new PgAdapter({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	let connected = 0
	t.mock.method(Pool.prototype, 'connect', async () => { connected += 1; throw new Error('unreachable') })
	// RESET ALL (any casing, optional SESSION/LOCAL) reverts standard_conforming_strings: reject.
	for (const sql of ['RESET ALL', 'reset all', 'RESET SESSION ALL', 'RESET local all']) {
		const events: { kind: string; error?: { kind?: string; message?: string } }[] = []
		await adapter.execStream(sql, [], (e) => events.push(e))
		assert.equal(events.length, 1, `${sql}: exactly one finish`)
		assert.equal(events[0]!.kind, 'finish')
		assert.equal(events[0]!.error?.kind, 'query', `${sql}: the guard reports a query error`)
		assert.match(events[0]!.error?.message ?? '', /standard_conforming_strings is pinned/, `${sql}: the pinned-mode message`)
	}
	assert.equal(connected, 0, 'RESET ALL is rejected before connect()')

	// RESET of a different parameter whose name merely starts with "all" is NOT standard_
	// conforming_strings: it must reach connect(), not be blocked as a phantom RESET ALL.
	for (const sql of ['RESET allocation', 'RESET all_something']) {
		const events: { kind: string; error?: { kind?: string; message?: string } }[] = []
		await adapter.execStream(sql, [], (e) => events.push(e))
		assert.equal(events.length, 1, `${sql}: exactly one finish`)
		assert.equal(events[0]!.kind, 'finish')
		assert.doesNotMatch(events[0]!.error?.message ?? '', /standard_conforming_strings is pinned/, `${sql}: a different parameter must not be rejected`)
	}
	assert.equal(connected, 2, 'only the different parameters reached connect()')
})

// scan-20261205-0012 #21: connectTimeout was passed to pg-pool as connectionTimeoutMillis, which
// only starts when a NEW client is created - a call queued behind a full pool waited forever.
// connectTimeout is now a total budget from connect() entry: the queued entry is removed on
// expiry and never reaches pool.connect().
test('pg: connectTimeout bounds the admission wait and removes the queued connect (#21)', { timeout: 20_000 }, async (t) => {
	const timers = captureTimers(t)
	const connectCalls: Array<{ resolve: (c: PoolClient) => void }> = []
	t.mock.method(Pool.prototype, 'connect', () => new Promise<PoolClient>((resolve) => { connectCalls.push({ resolve }) }))
	const adapter = new PgAdapter({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p', connectTimeout: 500 } as TConnPg)

	// Hold the only slot.
	const holdEvents: { kind: string }[] = []
	const hold = adapter.execStream('SELECT 1', [], (e) => { holdEvents.push(e) })

	// Shrink the (now-existing) pool's max to 1 so the held connect saturates it and the next
	// connect() queues in the adapter's admission gate instead of reaching the pool.
	const pool = (adapter as unknown as { _pool?: Pool })._pool
	assert.ok(pool, 'the pool must exist after the first connect()')
	;(pool as unknown as { options: { max?: number } }).options.max = 1

	// The held call armed its own budget timer; the queued call arms a second one.
	const timersBeforeQueued = timers.length
	const events: { kind: string; error?: { kind?: string; message?: string } }[] = []
	const queued = adapter.execStream('SELECT 1', [], (e) => { events.push(e) })

	await new Promise<void>((resolve) => setImmediate(resolve))
	assert.equal(connectCalls.length, 1, 'the second call waits in admission, not the pool')

	// The connectTimeout budget is armed when connect() is entered, while the call is queued.
	const deadline = timers[timersBeforeQueued]
	assert.ok(deadline, 'the connectTimeout timer must be armed while the call is queued')
	assert.equal(deadline.ms, 500)
	deadline.fn() // the budget expires while the call is still queued

	await boundedReal(queued, 'the queued call to settle on its connectTimeout', 5_000)
	assert.equal(connectCalls.length, 1, 'the timed-out queued call never reached pool.connect()')
	assert.deepEqual(events.map((e) => e.kind), ['finish'])
	assert.equal(events[0]!.error?.kind, 'connect', 'the budget expiry reports a connect error')
	assert.match(events[0]!.error?.message ?? '', /timed out/, 'the connectTimeout message')

	// Free the held slot: the held call finishes on its own client, and the removed queued call
	// must not consume a slot in its place.
	const fakeClient = Object.assign(new EventEmitter(), {
		release: (): void => {},
		getTransactionStatus: (): 'I' => 'I',
		query: (arg: unknown): unknown => {
			if (arg instanceof Query) {
				queueMicrotask(() => arg.emit('end', { fields: [], rowCount: null, command: 'SELECT' }))
				return arg
			}
			return Promise.resolve({ fields: [], rows: [], rowCount: null })
		},
	})
	connectCalls[0]!.resolve(fakeClient as unknown as PoolClient)
	await boundedReal(hold, 'the held call to finish after its client arrives', 5_000)
	assert.equal(connectCalls.length, 1, 'the held call is the only pool.connect() ever made')
	assert.equal(holdEvents.filter((e) => e.kind === 'finish').length, 1)
})

// scan-20261205-0012 #21: after admission, pool.connect() must also be bounded by the budget,
// and a client that arrives after the timeout is returned to the pool (it is healthy - no query
// ran), not handed out or dropped.
test('pg: connectTimeout bounds an admitted connect and returns the late client (#21)', { timeout: 20_000 }, async (t) => {
	const timers = captureTimers(t)
	let releaseGate!: () => void
	const gate = new Promise<void>((resolve) => { releaseGate = resolve })
	let released = 0
	let releasedArg: unknown
	let releasedSig!: () => void
	const releasedP = new Promise<void>((resolve) => { releasedSig = resolve })
	const fakeClient = {
		on(): void {},
		removeListener(): void {},
		release(arg?: unknown): void { releasedArg = arg; released += 1; releasedSig() },
		connection: { stream: { destroy(): void {} } },
	}
	t.mock.method(Pool.prototype, 'connect', () => gate.then(() => fakeClient as unknown as PoolClient))
	const adapter = new PgAdapter({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p', connectTimeout: 500 } as TConnPg)

	const events: { kind: string; error?: { kind?: string; message?: string } }[] = []
	const run = adapter.execStream('SELECT 1', [], (e) => events.push(e))

	// The connect is admitted immediately (default max 10), so pool.connect() is in flight and
	// the budget timer is armed for the connect phase itself.
	const deadline = timers.find((arm) => arm.ms === 500)
	assert.ok(deadline, 'the connectTimeout timer is armed once the connect is admitted')
	deadline!.fn() // the budget expires while pool.connect() hangs

	await boundedReal(run, 'the admitted call to settle on its connectTimeout', 5_000)
	assert.deepEqual(events.map((e) => e.kind), ['finish'])
	assert.equal(events[0]!.error?.kind, 'connect', 'the budget expiry reports a connect error')
	assert.match(events[0]!.error?.message ?? '', /timed out/, 'the connectTimeout message')

	// The client arrives late: it is healthy (no query ran), so it is returned to the pool,
	// not handed out and not dropped.
	releaseGate()
	await boundedReal(releasedP, 'the late client to be released', 5_000)
	assert.equal(released, 1)
	assert.equal(releasedArg, false, 'release(false) returns the client to the pool, not dropped')
})


// scan-20261206-0001 #11: form feed is PostgreSQL whitespace, but the BEGIN ATOMIC
// detection used only [ \t\r\n], so a body written `BEGIN\fATOMIC ... END` (or a form
// feed before CREATE) was not recognised: the body's ';' split the statement and the closing
// END was isolated as a transaction END. The whole DDL must parse as ONE statement and reach
// the driver.
test('pg: BEGIN ATOMIC with form-feed separators is a single statement (#11)', async (t) => {
	const sent: string[] = []
	const fakeClient = {
		on(): void {},
		removeListener(): void {},
		release(): void {},
		connection: { stream: { destroy(): void {} } },
		query: async (arg: unknown): Promise<unknown> => {
			const text = typeof arg === 'string' ? arg : (arg as { text?: string }).text ?? ''
			sent.push(text)
			if (text === 'BEGIN' || text === 'COMMIT' || text === 'ROLLBACK') return { rows: [], rowCount: null, command: text }
			return { rows: [], rowCount: 0, command: 'CREATE' }
		},
	}
	t.mock.method(Pool.prototype, 'connect', async () => fakeClient as unknown as PoolClient)
	const adapter = new PgAdapter({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	const ddls = [
		// form feed between BEGIN and ATOMIC
		'CREATE FUNCTION f() RETURNS int LANGUAGE SQL BEGIN\fATOMIC SELECT 1; SELECT 2; END',
		// form feed as leading whitespace before CREATE
		'\fCREATE FUNCTION g() RETURNS int LANGUAGE SQL BEGIN ATOMIC SELECT 1; SELECT 2; END',
	]
	const r = await adapter.execTxDynamic(async (exec) => {
		for (const ddl of ddls) await exec(ddl, [])
		return undefined
	})
	assert.equal(r.ok, true, r.ok ? '' : r.error.message)
	for (const ddl of ddls) assert.ok(sent.includes(ddl), `the DDL reached the driver: ${ddl}`)
})

// scan-20261206-0006 #12: vertical tab is PostgreSQL whitespace, but the BEGIN ATOMIC
// detection's whitespace class still lacked it, so a body written `BEGIN\vATOMIC ... END`
// (or a vertical tab before CREATE) was not recognised: the body's ';' split the statement
// and the closing END was isolated as a transaction END. The whole DDL must parse as ONE
// statement and reach the driver.
test('pg: BEGIN ATOMIC with vertical-tab separators is a single statement (#12)', async (t) => {
	const sent: string[] = []
	const fakeClient = {
		on(): void {},
		removeListener(): void {},
		release(): void {},
		connection: { stream: { destroy(): void {} } },
		query: async (arg: unknown): Promise<unknown> => {
			const text = typeof arg === 'string' ? arg : (arg as { text?: string }).text ?? ''
			sent.push(text)
			if (text === 'BEGIN' || text === 'COMMIT' || text === 'ROLLBACK') return { rows: [], rowCount: null, command: text }
			return { rows: [], rowCount: 0, command: 'CREATE' }
		},
	}
	t.mock.method(Pool.prototype, 'connect', async () => fakeClient as unknown as PoolClient)
	const adapter = new PgAdapter({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	const ddls = [
		// vertical tab between BEGIN and ATOMIC
		'CREATE FUNCTION f() RETURNS int LANGUAGE SQL BEGIN\vATOMIC SELECT 1; SELECT 2; END',
		// vertical tab as leading whitespace before CREATE
		'\vCREATE FUNCTION g() RETURNS int LANGUAGE SQL BEGIN ATOMIC SELECT 1; SELECT 2; END',
	]
	const r = await adapter.execTxDynamic(async (exec) => {
		for (const ddl of ddls) await exec(ddl, [])
		return undefined
	})
	assert.equal(r.ok, true, r.ok ? '' : r.error.message)
	for (const ddl of ddls) assert.ok(sent.includes(ddl), `the DDL reached the driver: ${ddl}`)
})

// scan-20261206-0001 #12: the quoted-name guard required whitespace before the opening
// quote, but PostgreSQL does not - the quote itself is the token boundary. SET/RESET with the
// name flush against the keyword (`SET"standard_conforming_strings"`,
// `SET SESSION"standard_conforming_strings"`, `RESET"standard_conforming_strings"`) must be
// rejected too, or a direct change of the pinned mode slips past the guard.
test('pg: SET/RESET of the pinned parameter with no space before the quoted name is rejected (#12)', async (t) => {
	const adapter = new PgAdapter({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	let connected = 0
	t.mock.method(Pool.prototype, 'connect', async () => { connected += 1; throw new Error('unreachable') })
	for (const sql of [
		'SET"standard_conforming_strings" = off',
		'SET"standard_conforming_strings"=off',
		'SET SESSION"standard_conforming_strings" = off',
		'SET local"standard_conforming_strings" TO off',
		'RESET"standard_conforming_strings"',
		'RESET session"standard_conforming_strings"',
	]) {
		const events: { kind: string; error?: { kind?: string; message?: string } }[] = []
		await adapter.execStream(sql, [], (e) => events.push(e))
		assert.equal(events.length, 1, `${sql}: exactly one finish`)
		assert.equal(events[0]!.kind, 'finish')
		assert.equal(events[0]!.error?.kind, 'query', `${sql}: the guard reports a query error`)
		assert.match(events[0]!.error?.message ?? '', /standard_conforming_strings is pinned/, `${sql}: the pinned-mode message`)
	}
	assert.equal(connected, 0, 'the guard rejects before connect() is ever reached')
})

// scan-20261206-0002 #12: PostgreSQL lets a reserved keyword be an output column alias after
// AS, so inside a BEGIN ATOMIC body `SELECT 1 AS end` is a column alias, not the body's
// closing END. The scanner used to close the body on the alias, then reject the real closing
// END as a transaction-control statement. END must be recognized by syntactic role: a
// whole-token AS immediately before it marks it as an alias. The whole DDL must parse as ONE
// statement and reach the driver.
test('pg: an END alias inside a BEGIN ATOMIC body is not its closing END (#12)', async (t) => {
	const sent: string[] = []
	const fakeClient = {
		on(): void {},
		removeListener(): void {},
		release(): void {},
		connection: { stream: { destroy(): void {} } },
		query: async (arg: unknown): Promise<unknown> => {
			const text = typeof arg === 'string' ? arg : (arg as { text?: string }).text ?? ''
			sent.push(text)
			if (text === 'BEGIN' || text === 'COMMIT' || text === 'ROLLBACK') return { rows: [], rowCount: null, command: text }
			return { rows: [], rowCount: 0, command: 'CREATE' }
		},
	}
	t.mock.method(Pool.prototype, 'connect', async () => fakeClient as unknown as PoolClient)
	const adapter = new PgAdapter({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	const ddls = [
		'CREATE FUNCTION f() RETURNS int LANGUAGE SQL BEGIN ATOMIC SELECT 1 AS end; END',
		// the CASE's own END and the AS-alias END coexist: only the body's final END closes it
		'CREATE FUNCTION g(x int) RETURNS int LANGUAGE SQL BEGIN ATOMIC SELECT CASE WHEN x > 0 THEN 1 ELSE 0 END AS end; END',
	]
	const r = await adapter.execTxDynamic(async (exec) => {
		for (const ddl of ddls) await exec(ddl, [])
		return undefined
	})
	assert.equal(r.ok, true, r.ok ? '' : r.error.message)
	for (const ddl of ddls) assert.ok(sent.includes(ddl), `the DDL reached the driver: ${ddl}`)
})

// scan-20261206-0002 #14: the SELECT command tag does not guarantee a result set - CREATE
// TABLE ... AS SELECT also reports tag SELECT but sends no RowDescription. A CTAS followed by
// a real SELECT used to be picked as the first recordset, returning empty rows and losing the
// first real set. RowDescription receipt is tracked per result, so the CTAS is skipped and the
// real SELECT comes back.
test('pg: a CREATE TABLE AS SELECT tag does not shadow the first real recordset (#14)', async (t) => {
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
			// Mirror the real driver: the CTAS result reports tag SELECT but received no
			// RowDescription (marker false); the following SELECT received one (marker true).
			return [
				{ rows: [], rowCount: 2, command: 'SELECT', _vvRowDescription: false },
				{ rows: [{ n: 1 }], fields: [{ name: 'n', dataTypeID: 23, dataTypeModifier: -1 }], command: 'SELECT', rowCount: 1, _vvRowDescription: true },
			]
		},
	}
	t.mock.method(Pool.prototype, 'connect', async () => fakeClient as unknown as PoolClient)

	const adapter = new PgAdapter({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	const r = await adapter.execTxDynamic(async (exec) => {
		const res = await exec('CREATE TEMP TABLE t AS SELECT 1 UNION ALL SELECT 1; SELECT 1 AS n', [])
		assert.equal(res.rows.length, 1, 'the CTAS is not the first recordset')
		assert.equal((res.rows[0] as { n: number }).n, 1, 'the real SELECT rows are returned')
		return undefined
	})
	assert.equal(r.ok, true, r.ok ? '' : r.error.message)
})

// scan-20261206-0002 #14 (zero columns): a result set with zero columns still sent a
// RowDescription, so it must be recognized as a recordset even though `fields` is [] - exactly
// the shape a CTAS (no RowDescription) also has. The marker, not the column count, decides.
test('pg: a zero-column result that received a RowDescription is still the first recordset (#14)', async (t) => {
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
			// CTAS (marker false, no RowDescription) followed by a zero-column SELECT (marker
			// true, fields [] but rows present): the marker must pick the SELECT.
			return [
				{ rows: [], rowCount: 3, command: 'SELECT', _vvRowDescription: false },
				{ rows: [{}, {}], fields: [], command: 'SELECT', rowCount: 2, _vvRowDescription: true },
			]
		},
	}
	t.mock.method(Pool.prototype, 'connect', async () => fakeClient as unknown as PoolClient)

	const adapter = new PgAdapter({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	const r = await adapter.execTxDynamic(async (exec) => {
		const res = await exec('CREATE TEMP TABLE t AS SELECT 1; SELECT FROM generate_series(1, 2)', [])
		assert.equal(res.rows.length, 2, 'the zero-column SELECT rows are kept')
		return undefined
	})
	assert.equal(r.ok, true, r.ok ? '' : r.error.message)
})

// scan-20261206-0003 #10: the transaction-control guard reads the leading keyword of each
// top-level statement, so a COMMIT hidden behind a leading comment or whitespace would slip
// through if that prefix were not discarded first. toBoundaryText already flattens block and
// line comments to a single space (nested block comments balanced exactly as in buildQuery)
// and the leading whitespace is stripped, so a COMMIT is recognized whatever non-token prefix
// precedes it. A real keyword prefix is impossible: EXPLAIN accepts only a DML/EXECUTE target
// and WITH only SELECT/INSERT/UPDATE/DELETE/MERGE, so `EXPLAIN COMMIT` and `WITH ... COMMIT`
// are syntax errors, not a commit. This locks in the comment/whitespace vector.
test('pg: a transaction-control statement behind a leading comment or whitespace is still rejected (#10)', async (t) => {
	let commitSent = 0
	const fakeClient = {
		on(): void {},
		removeListener(): void {},
		release(): void {},
		connection: { stream: { destroy(): void {} } },
		query: async (arg: unknown): Promise<unknown> => {
			const text = typeof arg === 'string' ? arg : (arg as { text?: string }).text
			if (text === 'BEGIN') return { rows: [], rowCount: null, command: 'BEGIN' }
			if (text === 'COMMIT') { commitSent += 1; return { rows: [], rowCount: null, command: 'COMMIT' } }
			if (text === 'ROLLBACK') return { rows: [], rowCount: null, command: 'ROLLBACK' }
			return { rows: [], rowCount: 0, command: 'SELECT' }
		},
	}
	t.mock.method(Pool.prototype, 'connect', async () => fakeClient as unknown as PoolClient)
	const adapter = new PgAdapter({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)

	const sqls = [
		'/* c */ COMMIT',
		'/* c */COMMIT',
		'-- c\nCOMMIT',
		'\n	 COMMIT',
		'/* nested /* x */ y */ COMMIT',
		'SELECT 1; /* c */ COMMIT',
	]
	const results: Array<{ sql: string; caught?: { kind?: string; message?: string } }> = []
	const r = await adapter.execTxDynamic(async (exec) => {
		for (const sql of sqls) {
			let caught: { kind?: string; message?: string } | undefined
			try {
				await exec(sql, [])
			} catch (err) {
				caught = err as { kind?: string; message?: string }
			}
			results.push({ sql, caught })
		}
		return undefined
	})
	for (const { sql, caught } of results) {
		assert.ok(caught, `${sql}: exec() must reject the comment/whitespace-prefixed COMMIT`)
		assert.equal(caught!.kind, 'tx', `${sql}: rejected as tx control`)
		assert.match(caught!.message ?? '', /transaction-control statement \(COMMIT\)/, `${sql}: names COMMIT`)
	}
	assert.equal(r.ok, false, 'the transaction reports the tx-control rejection')
	if (!r.ok) assert.equal(r.error.kind, 'tx', 'the transaction reports the tx-control rejection')
	assert.equal(commitSent, 0, 'COMMIT must never reach the driver')
})

// scan-20261206-0003 #11: the quoted-name guard stopped at the closing quote and only
// rejected a following identifier character, so a name whose quoted spelling CONTINUES past
// the quote the regex matched - `""` is an escaped quote, so `"standard_conforming_strings""`
// is a different, longer identifier - was still flagged as the pinned parameter. The closing
// quote boundary now also rejects a following double quote, so only the exact quoted spelling
// (any ASCII casing) is the pinned parameter; a continued or glued name is not.
test('pg: a quoted parameter name continued past its closing quote is not the pinned name (#11)', async (t) => {
	const adapter = new PgAdapter({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	let connected = 0
	t.mock.method(Pool.prototype, 'connect', async () => { connected += 1; throw new Error('unreachable') })
	// The exact quoted spelling is the pinned parameter and stays rejected.
	for (const sql of ['SET "standard_conforming_strings" = off', 'RESET "standard_conforming_strings"']) {
		const events: { kind: string; error?: { kind?: string; message?: string } }[] = []
		await adapter.execStream(sql, [], (e) => events.push(e))
		assert.equal(events.length, 1, `${sql}: exactly one finish`)
		assert.equal(events[0]!.kind, 'finish')
		assert.equal(events[0]!.error?.kind, 'query', `${sql}: the guard reports a query error`)
		assert.match(events[0]!.error?.message ?? '', /standard_conforming_strings is pinned/, `${sql}: the pinned-mode message`)
	}
	// A quoted identifier that continues past the matched closing quote (`""` is an escaped
	// quote, so the identifier is longer) or is glued to a further token is a DIFFERENT
	// parameter - it must reach connect(), not be rejected as the pinned name.
	for (const sql of [
		'SET "standard_conforming_strings"" = off',
		'SET "standard_conforming_strings"foo = off',
		'RESET "standard_conforming_strings""',
		'RESET "standard_conforming_strings"foo',
	]) {
		const events: { kind: string; error?: { kind?: string; message?: string } }[] = []
		await adapter.execStream(sql, [], (e) => events.push(e))
		assert.equal(events.length, 1, `${sql}: exactly one finish`)
		assert.equal(events[0]!.kind, 'finish')
		assert.doesNotMatch(events[0]!.error?.message ?? '', /standard_conforming_strings is pinned/, `${sql}: a different parameter must not be rejected`)
	}
	assert.equal(connected, 4, 'only the different parameters reached connect()')
})

// scan-20261206-0004 #12: `SELECT 1 AS case` inside a BEGIN ATOMIC body pushed a phantom CASE
// whose END popped the CASE instead of the body, leaving the body open - the ';' after the
// body's real END was then swallowed and the trailing COMMIT slipped through to the driver. A
// CASE that is an AS alias must not open a phantom CASE: the body's END closes the body, and
// the COMMIT after it surfaces as tx control.
test('pg: a CASE alias inside a BEGIN ATOMIC body does not hide a trailing COMMIT (#12)', async (t) => {
	let commitSent = 0
	const fakeClient = {
		on(): void {},
		removeListener(): void {},
		release(): void {},
		connection: { stream: { destroy(): void {} } },
		query: async (arg: unknown): Promise<unknown> => {
			const text = typeof arg === 'string' ? arg : (arg as { text?: string }).text
			if (text === 'BEGIN') return { rows: [], rowCount: null, command: 'BEGIN' }
			if (text === 'COMMIT') { commitSent += 1; return { rows: [], rowCount: null, command: 'COMMIT' } }
			if (text === 'ROLLBACK') return { rows: [], rowCount: null, command: 'ROLLBACK' }
			return { rows: [], rowCount: 0, command: 'SELECT' }
		},
	}
	t.mock.method(Pool.prototype, 'connect', async () => fakeClient as unknown as PoolClient)
	const adapter = new PgAdapter({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)

	let caught: { kind?: string; message?: string } | undefined
	const r = await adapter.execTxDynamic(async (exec) => {
		try {
			await exec('CREATE FUNCTION f() RETURNS int LANGUAGE SQL BEGIN ATOMIC SELECT 1 AS case; SELECT 2; END; COMMIT', [])
		} catch (err) {
			caught = err as { kind?: string; message?: string }
		}
		return undefined
	})

	assert.ok(caught, 'exec() must reject the batch whose COMMIT follows a CASE-alias body')
	assert.equal(caught!.kind, 'tx')
	assert.match(caught!.message ?? '', /transaction-control statement \(COMMIT\)/)
	assert.equal(r.ok, false)
	if (!r.ok) assert.equal(r.error.kind, 'tx', 'the transaction reports the tx-control rejection')
	assert.equal(commitSent, 0, 'COMMIT must never reach the driver')
})

// scan-20261206-0025 #1: PostgreSQL also allows a reserved keyword as a bare column alias
// WITHOUT AS, so inside a BEGIN ATOMIC body `SELECT 1 end` and `SELECT 1 case` are aliases, not
// the body's closing END / a CASE expression. The scanner used to close the body on the bare
// `end` (leaving the real END to be read as transaction control) and to push a phantom CASE on
// the bare `case`. Both must be recognised as aliases: the whole DDL parses as ONE statement.
test('pg: a bare (no-AS) END/CASE alias inside a BEGIN ATOMIC body is not a structural keyword (#25)', async (t) => {
	const sent: string[] = []
	const fakeClient = {
		on(): void {},
		removeListener(): void {},
		release(): void {},
		connection: { stream: { destroy(): void {} } },
		query: async (arg: unknown): Promise<unknown> => {
			const text = typeof arg === 'string' ? arg : (arg as { text?: string }).text ?? ''
			sent.push(text)
			if (text === 'BEGIN' || text === 'COMMIT' || text === 'ROLLBACK') return { rows: [], rowCount: null, command: text }
			return { rows: [], rowCount: 0, command: 'CREATE' }
		},
	}
	t.mock.method(Pool.prototype, 'connect', async () => fakeClient as unknown as PoolClient)
	const adapter = new PgAdapter({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	const ddls = [
		'CREATE FUNCTION f() RETURNS int LANGUAGE SQL BEGIN ATOMIC SELECT 1 end; END',
		'CREATE FUNCTION g() RETURNS int LANGUAGE SQL BEGIN ATOMIC SELECT 1 case; SELECT 2; END',
		// a bare alias after a parenthesised expression (closing ')') is an alias too
		'CREATE FUNCTION h() RETURNS int LANGUAGE SQL BEGIN ATOMIC SELECT (1) end; END',
	]
	const r = await adapter.execTxDynamic(async (exec) => {
		for (const ddl of ddls) await exec(ddl, [])
		return undefined
	})
	assert.equal(r.ok, true, r.ok ? '' : r.error.message)
	for (const ddl of ddls) assert.ok(sent.includes(ddl), `the DDL reached the driver: ${ddl}`)
})

// scan-20261206-0026 #1: `SELECT 1. end` - the '.' terminates a float literal, so `end` is still
// a bare column alias; the scanner must not read it as the body's closing END. Same for `1. case`.
test('pg: a bare END/CASE alias after a float literal (trailing dot) inside a BEGIN ATOMIC body is not structural (#26)', async (t) => {
	const sent: string[] = []
	const fakeClient = {
		on(): void {},
		removeListener(): void {},
		release(): void {},
		connection: { stream: { destroy(): void {} } },
		query: async (arg: unknown): Promise<unknown> => {
			const text = typeof arg === 'string' ? arg : (arg as { text?: string }).text ?? ''
			sent.push(text)
			if (text === 'BEGIN' || text === 'COMMIT' || text === 'ROLLBACK') return { rows: [], rowCount: null, command: text }
			return { rows: [], rowCount: 0, command: 'CREATE' }
		},
	}
	t.mock.method(Pool.prototype, 'connect', async () => fakeClient as unknown as PoolClient)
	const adapter = new PgAdapter({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	const ddls = [
		'CREATE FUNCTION f() RETURNS int LANGUAGE SQL BEGIN ATOMIC SELECT 1. end; END',
		'CREATE FUNCTION g() RETURNS int LANGUAGE SQL BEGIN ATOMIC SELECT 1. case; SELECT 2; END',
	]
	const r = await adapter.execTxDynamic(async (exec) => {
		for (const ddl of ddls) await exec(ddl, [])
		return undefined
	})
	assert.equal(r.ok, true, r.ok ? '' : r.error.message)
	for (const ddl of ddls) assert.ok(sent.includes(ddl), `the DDL reached the driver: ${ddl}`)
})

// scan-20261206-0026 #2: a dotted GUC name is a DIFFERENT (custom) parameter, not the pinned
// standard_conforming_strings. The boundary accepted '.' as the end of the name, so
// `SET standard_conforming_strings.example = 'on'` was rejected as a pinned-mode change. The
// dotted name (quoted first component included) must reach connect(), not be rejected.
test('pg: a dotted custom parameter is not the pinned standard_conforming_strings (#26)', async (t) => {
	const adapter = new PgAdapter({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	let connected = 0
	t.mock.method(Pool.prototype, 'connect', async () => { connected += 1; throw new Error('unreachable') })
	for (const sql of [
		'SET standard_conforming_strings.example = \'on\'',
		'SET standard_conforming_strings.off = \'on\'',
		'RESET standard_conforming_strings.example',
		'SET "standard_conforming_strings".example = \'on\'',
		'RESET "standard_conforming_strings".example',
	]) {
		const events: { kind: string; error?: { kind?: string; message?: string } }[] = []
		await adapter.execStream(sql, [], (e) => events.push(e))
		assert.equal(events.length, 1, `${sql}: exactly one finish`)
		assert.equal(events[0]!.kind, 'finish')
		assert.doesNotMatch(events[0]!.error?.message ?? '', /standard_conforming_strings is pinned/, `${sql}: a different parameter must not be rejected`)
	}
	assert.equal(connected, 5, 'only the dotted parameters reached connect()')
})

// scan-20261206-0025 #1 (reverse): a bare `case` alias must not swallow the ';' after the body's
// real END, which would hide a trailing COMMIT from tx control.
test('pg: a bare (no-AS) CASE alias inside a BEGIN ATOMIC body does not hide a trailing COMMIT (#25)', async (t) => {
	let commitSent = 0
	const fakeClient = {
		on(): void {},
		removeListener(): void {},
		release(): void {},
		connection: { stream: { destroy(): void {} } },
		query: async (arg: unknown): Promise<unknown> => {
			const text = typeof arg === 'string' ? arg : (arg as { text?: string }).text
			if (text === 'BEGIN') return { rows: [], rowCount: null, command: 'BEGIN' }
			if (text === 'COMMIT') { commitSent += 1; return { rows: [], rowCount: null, command: 'COMMIT' } }
			if (text === 'ROLLBACK') return { rows: [], rowCount: null, command: 'ROLLBACK' }
			return { rows: [], rowCount: 0, command: 'SELECT' }
		},
	}
	t.mock.method(Pool.prototype, 'connect', async () => fakeClient as unknown as PoolClient)
	const adapter = new PgAdapter({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)

	let caught: { kind?: string; message?: string } | undefined
	const r = await adapter.execTxDynamic(async (exec) => {
		try {
			await exec('CREATE FUNCTION f() RETURNS int LANGUAGE SQL BEGIN ATOMIC SELECT 1 case; SELECT 2; END; COMMIT', [])
		} catch (err) {
			caught = err as { kind?: string; message?: string }
		}
		return undefined
	})

	assert.ok(caught, 'exec() must reject the batch whose COMMIT follows a bare-alias body')
	assert.equal(caught!.kind, 'tx')
	assert.match(caught!.message ?? '', /transaction-control statement \(COMMIT\)/)
	assert.equal(r.ok, false)
	if (!r.ok) assert.equal(r.error.kind, 'tx', 'the transaction reports the tx-control rejection')
	assert.equal(commitSent, 0, 'COMMIT must never reach the driver')
})

// scan-20261206-0025 #2: the RowDescription marker was written as an enumerable field, so a
// consumer's own pg results (same process, same Query.prototype patch) gained `_vvRowDescription`
// in JSON.stringify / Object.keys. The marker must stay readable by the adapter but non-enumerable.
test('pg: the RowDescription marker is set non-enumerably (#25)', async () => {
	const mk = (text: string): {
		_result: Record<string, unknown>
		handleRowDescription(msg: { fields: unknown[] }): void
		handleCommandComplete(msg: { command: string }): void
	} => new Query(text) as unknown as {
		_result: Record<string, unknown>
		handleRowDescription(msg: { fields: unknown[] }): void
		handleCommandComplete(msg: { command: string }): void
	}
	// the adapter patched Query.prototype.handleRowDescription at import time
	const q = mk('SELECT 1 AS a')
	q.handleRowDescription({ fields: [{ name: 'a', dataTypeID: 23 }] })
	const result = q._result
	assert.equal(result._vvRowDescription, true, 'the marker is set for receivedRowDescription to read')
	assert.ok(!Object.keys(result).includes('_vvRowDescription'), 'the marker is non-enumerable and stays out of serialization')

	// a result that completes without a RowDescription is marked false, also non-enumerably
	const q2 = mk('SELECT 1 AS a')
	q2.handleCommandComplete({ command: 'SELECT 1' })
	const result2 = q2._result
	assert.equal(result2._vvRowDescription, false, 'a completed-without-RowDescription result is marked false')
	assert.ok(!Object.keys(result2).includes('_vvRowDescription'), 'the false marker is non-enumerable too')
})

// scan-20261206-0004 #13: the quoted-name guard recognised only the standard `"..."` spelling,
// so a SET/RESET written with PostgreSQL's Unicode-escape quoted identifier `U&"..."` (with the
// default backslash escapes or a UESCAPE-named escape character) slipped through and could flip
// the pinned mode. Both spellings name the SAME identifier after decoding, so both must be
// rejected before connect().
test('pg: SET/RESET with the pinned name in U& Unicode-escape quotes is rejected (#13)', async (t) => {
	const adapter = new PgAdapter({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	let connected = 0
	t.mock.method(Pool.prototype, 'connect', async () => { connected += 1; throw new Error('unreachable') })
	for (const sql of [
		'SET U&"standard_conforming_strings" = off',
		'SET U&"STANDARD_CONFORMING_STRINGS" = off',
		'SET u&"standard_conforming_strings" TO off',
		'SET U&"standard_conforming_\\0073trings" = off',
		'SET U&"standard_conforming_!0073trings" UESCAPE \'!\' = off',
		'SET U&"standard_conforming_$0073trings" UESCAPE \'$\' TO off',
		'SET U&"standard_conforming_\\+000073trings" = off',
		'RESET U&"standard_conforming_strings"',
		'RESET U&"standard_conforming_\\0073trings"',
	]) {
		const events: { kind: string; error?: { kind?: string; message?: string } }[] = []
		await adapter.execStream(sql, [], (e) => events.push(e))
		assert.equal(events.length, 1, `${sql}: exactly one finish`)
		assert.equal(events[0]!.kind, 'finish')
		assert.equal(events[0]!.error?.kind, 'query', `${sql}: the guard reports a query error`)
		assert.match(events[0]!.error?.message ?? '', /standard_conforming_strings is pinned/, `${sql}: the pinned-mode message`)
	}
	// A U& identifier that decodes to a DIFFERENT name must not be rejected as the pinned name.
	for (const sql of [
		'SET U&"standard_conforming_string" = off',
		'SET U&"some_other_param" = off',
		'RESET U&"standard_conforming_string"',
	]) {
		const events: { kind: string; error?: { kind?: string; message?: string } }[] = []
		await adapter.execStream(sql, [], (e) => events.push(e))
		assert.equal(events.length, 1, `${sql}: exactly one finish`)
		assert.equal(events[0]!.kind, 'finish')
		assert.doesNotMatch(events[0]!.error?.message ?? '', /standard_conforming_strings is pinned/, `${sql}: a different parameter must not be rejected`)
	}
	assert.equal(connected, 3, 'only the different parameters reached connect()')
})

// scan-20261206-0007 #11: the U& Unicode-escape scanner matched UESCAPE only across pure
// whitespace, so a UESCAPE clause written across a -- line comment (which PostgreSQL accepts
// as a single whitespace character there - its terminating newline satisfies the separator
// rule) was not recognised: the identifier was decoded under the default backslash escape, the
// decoded name no longer equalled the pinned parameter, and the SET/RESET slipped past the
// standard_conforming_strings guard. UESCAPE must be recognised by token, skipping comments
// as whitespace, so both spellings still name the same identifier. A vertical tab (pg
// whitespace the old [ 	\n\r\f] classes missed) separates the tokens too.
test('pg: a U& UESCAPE clause written across a -- comment is still the pinned name (#11)', async (t) => {
	const adapter = new PgAdapter({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	let connected = 0
	t.mock.method(Pool.prototype, 'connect', async () => { connected += 1; throw new Error('unreachable') })
	for (const sql of [
		'SET U&"standard_conforming_!0073trings" -- the escape character\n UESCAPE \'!\' = off',
		'SET U&"standard_conforming_$0073trings" UESCAPE -- the escape character\n \'$\' TO off',
		'SET U&"standard_conforming_!0073trings"\u000BUESCAPE \'!\' = off',
		'RESET U&"standard_conforming_!0073trings" -- c\n UESCAPE \'!\'',
	]) {
		const events: { kind: string; error?: { kind?: string; message?: string } }[] = []
		await adapter.execStream(sql, [], (e) => events.push(e))
		assert.equal(events.length, 1, `${sql}: exactly one finish`)
		assert.equal(events[0]!.kind, 'finish')
		assert.equal(events[0]!.error?.kind, 'query', `${sql}: the guard reports a query error`)
		assert.match(events[0]!.error?.message ?? '', /standard_conforming_strings is pinned/, `${sql}: the pinned-mode message`)
	}
	assert.equal(connected, 0, 'the guard rejects every spelling before connect()')
})

// scan-20261206-0004 #14: the confirmed-refusal branch compared err.severity to the English
// 'ERROR', but PostgreSQL localizes that field (lc_messages), so on a non-English server a
// deferred-constraint refusal at COMMIT was misread as an ambiguous COMMIT_ABORTED and the
// client was dropped instead of rolling back and surfacing the server's own error. Classify by
// SQLSTATE instead (the driver does not expose the protocol's non-localized 'V' severity): a
// digit-led SQLSTATE outside the connection/resource/shutdown/system classes is a normal ERROR
// (roll back + surface), while those classes - or a missing SQLSTATE - stay ambiguous.
test('pg: a localized COMMIT ERROR still rolls back and surfaces the server error (#14)', async (t) => {
	let rollbackCount = 0
	let released = 0
	let releasedArg: unknown
	const fakeClient = {
		on(): void {},
		removeListener(): void {},
		release(arg?: unknown): void { released += 1; releasedArg = arg },
		connection: { stream: { destroy(): void {} } },
		query: async (arg: unknown): Promise<unknown> => {
			const text = typeof arg === 'string' ? arg : (arg as { text?: string }).text
			if (text === 'BEGIN') return { rows: [], rowCount: null, command: 'BEGIN' }
			if (text === 'COMMIT') throw Object.assign(new DatabaseError('update or delete on table "t" violates check constraint "ck"', 0, 'error'), { severity: 'ERREUR', code: '23514' })
			if (text === 'ROLLBACK') { rollbackCount += 1; return { rows: [], rowCount: null, command: 'ROLLBACK' } }
			return { rows: [], rowCount: 0, command: 'SELECT' }
		},
	}
	t.mock.method(Pool.prototype, 'connect', async () => fakeClient as unknown as PoolClient)
	const adapter = new PgAdapter({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	const r = await adapter.execTxDynamic(async (exec) => {
		await exec('SELECT 1', [])
		return undefined
	})
	assert.equal(r.ok, false)
	if (!r.ok) {
		assert.equal(r.error.kind, 'tx', 'the server error is a tx error')
		assert.equal(r.error.code, '23514', 'the server SQLSTATE survives')
		assert.match(r.error.message ?? '', /violates check constraint/, 'the server message survives')
	}
	assert.equal(rollbackCount, 1, 'a confirmed refusal rolls back')
	assert.equal(released, 1, 'the client is released exactly once')
	assert.equal(releasedArg, false, 'the client returns to the pool healthy (not dropped)')
})

test('pg: a FATAL or connection-lost COMMIT stays ambiguous (COMMIT_ABORTED) (#14)', async (t) => {
	const cases: Array<{ name: string; error: unknown }> = [
		{ name: 'FATAL', error: Object.assign(new DatabaseError('terminating connection due to administrator command', 0, 'error'), { severity: 'FATAL', code: '57P01' }) },
		{ name: 'PANIC', error: Object.assign(new DatabaseError('the database system is in recovery mode', 0, 'error'), { severity: 'PANIC', code: 'XX000' }) },
		{ name: 'lost connection', error: Object.assign(new Error('Connection terminated unexpectedly'), { code: 'ECONNRESET' }) },
		{ name: 'no SQLSTATE', error: new Error('socket hang up') },
	]
	for (const c of cases) {
		let rollbackCount = 0
		let released = 0
		let releasedArg: unknown
		const fakeClient = {
			on(): void {},
			removeListener(): void {},
			release(arg?: unknown): void { released += 1; releasedArg = arg },
			connection: { stream: { destroy(): void {} } },
			query: async (arg: unknown): Promise<unknown> => {
				const text = typeof arg === 'string' ? arg : (arg as { text?: string }).text
				if (text === 'BEGIN') return { rows: [], rowCount: null, command: 'BEGIN' }
				if (text === 'COMMIT') throw c.error
				if (text === 'ROLLBACK') { rollbackCount += 1; return { rows: [], rowCount: null, command: 'ROLLBACK' } }
				return { rows: [], rowCount: 0, command: 'SELECT' }
			},
		}
		t.mock.method(Pool.prototype, 'connect', async () => fakeClient as unknown as PoolClient)
		const adapter = new PgAdapter({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
		const r = await adapter.execTxDynamic(async (exec) => {
			await exec('SELECT 1', [])
			return undefined
		})
		assert.equal(r.ok, false, `${c.name}: the transaction fails`)
		if (!r.ok) {
			assert.equal(r.error.kind, 'tx', `${c.name}: a tx error`)
			assert.equal(r.error.code, 'COMMIT_ABORTED', `${c.name}: the outcome is ambiguous`)
		}
		assert.equal(rollbackCount, 0, `${c.name}: no ROLLBACK on an ambiguous outcome`)
		assert.equal(released, 1, `${c.name}: the client is released exactly once`)
		assert.equal(releasedArg, true, `${c.name}: the client is dropped, not returned to the pool`)
	}
})

// scan-20261206-0008 #13: the confirmed-refusal branch required a digit-led SQLSTATE, so a
// deferred trigger ending in RAISE EXCEPTION (SQLSTATE P0001) at COMMIT was misread as an
// ambiguous COMMIT_ABORTED and the original SQLSTATE was lost. A server ErrorResponse is now
// detected by the driver's error type (a pg-protocol DatabaseError), not by the first letter
// of the SQLSTATE: P0001 is a confirmed refusal - the server evaluated the COMMIT and said no,
// so nothing was applied - and must roll back and surface the server's own code, while the
// connection/resource/operator/system/internal classes stay ambiguous.
test('pg: a deferred-trigger P0001 COMMIT refusal rolls back and keeps the SQLSTATE (#13)', async (t) => {
	let rollbackCount = 0
	let released = 0
	let releasedArg: unknown
	const fakeClient = {
		on(): void {},
		removeListener(): void {},
		release(arg?: unknown): void { released += 1; releasedArg = arg },
		connection: { stream: { destroy(): void {} } },
		query: async (arg: unknown): Promise<unknown> => {
			const text = typeof arg === 'string' ? arg : (arg as { text?: string }).text
			if (text === 'BEGIN') return { rows: [], rowCount: null, command: 'BEGIN' }
			if (text === 'COMMIT') throw Object.assign(new DatabaseError('Deferred trigger raised an exception', 0, 'error'), { severity: 'ERROR', code: 'P0001' })
			if (text === 'ROLLBACK') { rollbackCount += 1; return { rows: [], rowCount: null, command: 'ROLLBACK' } }
			return { rows: [], rowCount: 0, command: 'SELECT' }
		},
	}
	t.mock.method(Pool.prototype, 'connect', async () => fakeClient as unknown as PoolClient)
	const adapter = new PgAdapter({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	const r = await adapter.execTxDynamic(async (exec) => {
		await exec('SELECT 1', [])
		return undefined
	})
	assert.equal(r.ok, false)
	if (!r.ok) {
		assert.equal(r.error.kind, 'tx', 'the server error is a tx error')
		assert.equal(r.error.code, 'P0001', 'the P0001 SQLSTATE survives, not COMMIT_ABORTED')
		assert.match(r.error.message ?? '', /Deferred trigger raised an exception/, 'the server message survives')
	}
	assert.equal(rollbackCount, 1, 'a confirmed refusal rolls back')
	assert.equal(released, 1, 'the client is released exactly once')
	assert.equal(releasedArg, false, 'the client returns to the pool healthy (not dropped)')
})
