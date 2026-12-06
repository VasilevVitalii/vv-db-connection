import { test, type TestContext } from 'node:test'
import assert from 'node:assert/strict'
import { DbConnection } from '../src/db/index'
import { dbTitle, type TConnectionParam, type TConnOra, type TConnPg } from '../src/db/connection'
import type { IDbAdapter, TDbError, TDbParam, TDbRes, TDbStreamEvent, TExecOptions } from '../src/db/types'
import type { TResult } from '../src/tresult'
import { StreamAbort } from '../src/db/helpers'

const unknown = { kind: 'unknown' } as unknown as TConnectionParam

// A validation failure is a TypeError specifically - a plain Error with the right message
// is not the contract. Assert both the constructor and the message.
const typeErrorWith = (msg: RegExp) => (e: unknown): boolean => e instanceof TypeError && msg.test((e as Error).message)

// Flush pending microtasks (and their continuations) without advancing the mocked clock:
// process.nextTick is never mocked, so each round drains the nextTick queue and then the
// microtask queue; three rounds cover the deepest settle chain used here
// (barrier resolve -> adapter return -> run.then -> slot/probe release).
const flushMicrotasks = async (): Promise<void> => {
	for (let i = 0; i < 3; i++) await new Promise((resolve) => process.nextTick(resolve))
}

// Node 20.11+ takes { apis } to mock only the listed timers; the array form is deprecated
// there and on Node 26 enables the default set (incl. setImmediate), which hangs. The full
// suite runs on Node 22 (CI) and 26 (local), both of which have the object form; the cast
// is only because @types/node 18.19 predates the object signature.
const enableTimers = (t: TestContext, apis: string[]): void => {
	;(t.mock.timers as unknown as { enable: (o: { apis: string[] }) => void }).enable({ apis })
}

// The real performance.now, captured at module load BEFORE any test replaces it (several
// tests call t.mock.method(performance, 'now', ...)). waitFor's bound must follow neither a
// mocked clock (which never advances) nor the system wall clock (Date.now), which a stepped-
// backwards clock would stretch arbitrarily; the monotonic real timer does not have that hole.
const realPerformanceNow = performance.now.bind(performance)

// Wait until predicate() is true, yielding the event loop with real setImmediate turns and
// bounded by the real performance.now captured above. setImmediate is never mocked
// (enableTimers mocks only the listed timers), so this works both under mock timers and in
// plain tests; the bound makes a regression that never arms a timer fail fast instead of
// hanging the suite.
const waitFor = async (predicate: () => boolean, what: string, limitMs = 2_000): Promise<void> => {
	const start = realPerformanceNow()
	while (!predicate()) {
		if (realPerformanceNow() - start > limitMs) throw new Error(`timed out waiting for ${what}`)
		await new Promise((resolve) => setImmediate(resolve))
	}
}

// The real timers, captured at module load BEFORE any test calls enableTimers. node:test's
// mock timers replace both setTimeout AND clearTimeout (clearTimeout is setTimeout's counter-
// part), so a watchdog that must fire while the mock is active needs the real pair: the real
// setTimeout to arm it, and the real clearTimeout to disarm it once the await settles.
const realSetTimeout = setTimeout
const realClearTimeout = clearTimeout

// Await a promise but settle by a wall-clock deadline (a real setTimeout watchdog, cleared
// once p settles) so a cleanup await in a finally can never hang the suite. The real timers
// are used unconditionally: in the timer tests (enableTimers(['setTimeout'])) a setTimeout-
// based watchdog would itself be mocked and never fire, so a post-tick() await that a
// regression leaves unresolved would hang the suite instead of failing fast. Outside the
// timer tests the real pair is the very same setTimeout/clearTimeout, so this also works
// with no mocks at all (the barrier tests mock only performance.now).
const settleWithin = async <T>(p: Promise<T>, what: string, limitMs = 2_000): Promise<T> => {
	let watchdog: ReturnType<typeof setTimeout> | undefined
	try {
		return await Promise.race([
			p,
			new Promise<never>((_, reject) => { watchdog = realSetTimeout(() => reject(new Error(`timed out waiting for ${what}`)), limitMs) }),
		])
	} finally {
		if (watchdog !== undefined) realClearTimeout(watchdog)
	}
}

// After enableTimers(t, ['setTimeout']) replaces setTimeout with the mock, wrap it once more
// so a registration for a SPECIFIC delay is observable. A test must wait for the deadline
// TIMER itself to be armed before tick(): the adapter-entry signal (a write to calls/pingCount)
// does not prove the timer exists yet, and a tick() landing before the registration would move
// the clock past the deadline without ever firing it, leaving the await on that deadline
// hanging. The wrapper counts and calls through to the mock so tick() keeps working; node:test
// restores the real setTimeout at test end regardless.
const observeTimerRegistrations = (ms: number): (() => number) => {
	const mockSetTimeout = setTimeout
	let armed = 0
	globalThis.setTimeout = (((cb: (...args: unknown[]) => void, delay?: number, ...args: unknown[]) => {
		if (delay === ms) armed++
		return mockSetTimeout(cb, delay, ...args)
	}) as unknown) as typeof setTimeout
	return () => armed
}


// review3 §2.2: a missing/unloadable driver (or an unknown kind) must surface through the
// normal result contract - a finish event for execStream, { ok: false } for the rest -
// never a bare rejection that escapes the DbConnection layer.
test('execStream ends with a finish event when the driver kind is unknown', async () => {
	const db = new DbConnection(unknown)
	const events: TDbStreamEvent[] = []
	await db.execStream('SELECT 1', [], (e) => events.push(e))
	assert.equal(events.length, 1)
	const e = events[0] as { kind: 'finish'; error: TDbError }
	assert.equal(e.kind, 'finish')
	assert.equal(e.error.kind, 'connect')
})

test('version/ping/execTxDynamic return { ok: false } when the driver kind is unknown', async () => {
	const db = new DbConnection(unknown)
	const v = await db.version()
	assert.equal(v.ok, false)
	assert.equal((v.error as TDbError).kind, 'connect')
	// The same unknown driver must classify as 'connect' for ping and execTxDynamic too -
	// a regression that mislabels it 'query' or 'tx' would slip past an ok:false-only check.
	const p = await db.ping()
	assert.equal(p.ok, false)
	assert.equal((p.error as TDbError).kind, 'connect')
	const tx = await db.execTxDynamic(async () => {})
	assert.equal(tx.ok, false)
	assert.equal((tx.error as TDbError).kind, 'connect')
})

// review7 §2.7: an already-aborted signal fails execTxDynamic as 'aborted' without
// loading a driver, symmetric with execStream's early abort - a missing driver would
// otherwise surface as 'connect'.
test('execTxDynamic with an already-aborted signal fails as aborted without a driver', async () => {
	const db = new DbConnection(unknown)
	const controller = new AbortController()
	controller.abort()
	const r = await db.execTxDynamic(async () => {}, { signal: controller.signal })
	assert.equal(r.ok, false)
	assert.equal((r.error as TDbError).kind, 'aborted')
})

// review24 2.1: version()/ping() must also fail as 'aborted' on an already-aborted signal
// without loading a driver - a missing driver (unknown kind) would otherwise surface as 'connect'.
test('version/ping with an already-aborted signal fail as aborted without a driver', async () => {
	const db = new DbConnection(unknown)
	const controller = new AbortController()
	controller.abort()
	const v = await db.version({ signal: controller.signal })
	assert.equal(v.ok, false)
	assert.equal((v.error as TDbError).kind, 'aborted')
	const p = await db.ping({ signal: controller.signal })
	assert.equal(p.ok, false)
	assert.equal((p.error as TDbError).kind, 'aborted')
})

// review5 2.10: a negative / NaN / infinite silence deadline is a programming error and
// must fail up front with a TypeError, exactly like execTxDynamic's timeout validation -
// not be reported as a 'query' finish event.
test('execStream rejects with a TypeError on a negative, NaN or infinite silence timeout', async () => {
	const db = new DbConnection({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	for (const options of [
		{ firstDataTimeoutMs: -1 },
		{ firstDataTimeoutMs: 0.5 },
		{ firstDataTimeoutMs: NaN },
		{ firstDataTimeoutMs: Infinity },
		{ idleTimeoutMs: -1 },
		{ idleTimeoutMs: 0.5 },
		{ idleTimeoutMs: NaN },
		{ idleTimeoutMs: Infinity },
	]) {
		await assert.rejects(
			db.execStream('SELECT 1', [], () => {}, options),
			typeErrorWith(/must be a non-negative integer number of milliseconds/),
		)
	}
})

// review6 1.1: exec() is a TResult-returning convenience over execStream, so a bad
// silence deadline must reject from it too, not fold into a { ok: false, query } result.
test('exec rejects with a TypeError on a negative, NaN or infinite silence timeout', async () => {
	const db = new DbConnection({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	for (const options of [
		{ firstDataTimeoutMs: -1 },
		{ firstDataTimeoutMs: 0.5 },
		{ firstDataTimeoutMs: NaN },
		{ firstDataTimeoutMs: Infinity },
		{ idleTimeoutMs: -1 },
		{ idleTimeoutMs: 0.5 },
		{ idleTimeoutMs: NaN },
		{ idleTimeoutMs: Infinity },
	]) {
		await assert.rejects(
			db.exec('SELECT 1', [], options),
			typeErrorWith(/must be a non-negative integer number of milliseconds/),
		)
	}
})

// review6 2.1: a bad connectTimeout is a programming error too — it must reject at
// construction, not surface later as a 'connect' error after a driver has been loaded.
test('constructor rejects with a TypeError on a negative, NaN or infinite connectTimeout', () => {
	for (const connectTimeout of [-1, NaN, Infinity, 0.5]) {
		assert.throws(
			() => new DbConnection({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p', connectTimeout } as TConnPg),
			typeErrorWith(/must be a non-negative integer number of milliseconds/),
		)
	}
})

// review3 §2.4: the Oracle version fallback (v$version -> PRODUCT_COMPONENT_VERSION) must
// only run when the primary query failed as a query. A timeout or abort would just repeat
// the same failure against the fallback, so it must return the original error untouched.
test('version does not fall back to the second query on a timeout failure', async (t) => {
	const db = new DbConnection({ kind: 'ora', host: '127.0.0.1', service: 'x', user: 'u', password: 'p' } as TConnOra)
	const originalError: TDbError = { message: 'TIMEOUT', kind: 'timeout', code: 'ORA-03113' }
	const exec = t.mock.method(db, 'exec', async () =>
		({ ok: false, error: originalError }) as TResult<TDbRes[], TDbError>,
	)
	const v = await db.version()
	assert.equal(v.ok, false)
	assert.deepEqual(v.error, originalError, 'the timeout error must be returned untouched')
	assert.equal(exec.mock.callCount(), 1)
})

test('version still falls back to the second query on a query failure', async (t) => {
	const db = new DbConnection({ kind: 'ora', host: '127.0.0.1', service: 'x', user: 'u', password: 'p' } as TConnOra)
	const sql: string[] = []
	const exec = t.mock.method(db, 'exec', async (q: string) => {
		sql.push(q)
		if (sql.length === 1) {
			return { ok: false, error: { message: 'insufficient privileges', kind: 'query' } } as TResult<TDbRes[], TDbError>
		}
		return { ok: true, result: [{ schema: [], rows: [{ ver: '19.0.0.0.0' }] }] } as TResult<TDbRes[], TDbError>
	})
	const v = await db.version()
	assert.equal(v.ok, true)
	assert.equal(v.result, '19.0.0.0.0')
	assert.deepEqual(sql, [
		'SELECT banner AS ver FROM v$version WHERE rownum = 1',
		'SELECT version AS ver FROM PRODUCT_COMPONENT_VERSION WHERE rownum = 1',
	])
	assert.equal(exec.mock.callCount(), 2)
})

// review25 2.1: an abort that fires between the primary query failure and the fallback
// must not run the fallback - it would come back 'aborted' and get folded into the primary
// 'query' error as a confusing "fallback also failed" message.
test('version reports aborted when the signal aborts between the primary and the fallback', async (t) => {
	const db = new DbConnection({ kind: 'ora', host: '127.0.0.1', service: 'x', user: 'u', password: 'p' } as TConnOra)
	const controller = new AbortController()
	let calls = 0
	const exec = t.mock.method(db, 'exec', async () => {
		calls += 1
		if (calls === 1) {
			controller.abort()
			return { ok: false, error: { message: 'insufficient privileges', kind: 'query' } } as TResult<TDbRes[], TDbError>
		}
		return { ok: false, error: { message: 'fallback failed', kind: 'query' } } as TResult<TDbRes[], TDbError>
	})
	const v = await db.version({ signal: controller.signal })
	assert.equal(v.ok, false)
	assert.equal((v.error as TDbError).kind, 'aborted')
	assert.equal(calls, 1)
	assert.equal(exec.mock.callCount(), 1)
})

// review8 §2.8/2.12 (deferred): version/ping used to load the driver before validating the
// silence deadlines, so an unknown kind + bad timeout surfaced as 'connect' instead of the
// TypeError it is. The deadlines must be validated before _adapter().
test('version/ping reject a bad timeout as a TypeError before loading the driver', async () => {
	const db = new DbConnection(unknown)
	await assert.rejects(() => db.version({ firstDataTimeoutMs: -1 }), TypeError)
	await assert.rejects(() => db.ping({ idleTimeoutMs: NaN }), TypeError)
})

// review8 §2.13 (deferred): when both the primary and the fallback version query fail, the
// fallback's own reason was dropped. It must be kept in the message.
test('version reports both failures when the fallback also fails', async (t) => {
	const db = new DbConnection({ kind: 'ora', host: '127.0.0.1', service: 'x', user: 'u', password: 'p' } as TConnOra)
	let calls = 0
	t.mock.method(db, 'exec', async () => {
		calls += 1
		return calls === 1
			? { ok: false, error: { message: 'primary denied', kind: 'query', code: 'ORA-01031' } } as TResult<TDbRes[], TDbError>
			: { ok: false, error: { message: 'fallback denied', kind: 'query', code: 'ORA-01031' } } as TResult<TDbRes[], TDbError>
	})
	const v = await db.version()
	assert.equal(v.ok, false)
	assert.match(v.error.message, /primary denied/)
	assert.match(v.error.message, /fallback denied/)
})

// An abort that fires while the fallback query is already running (not before it) used to
// be folded into the primary 'query' error as "fallback also failed: ...". The abort is the
// whole story then - report it directly so the caller sees 'aborted', not a masked 'query'.
test('version reports aborted when the signal aborts during the fallback', async (t) => {
	const db = new DbConnection({ kind: 'ora', host: '127.0.0.1', service: 'x', user: 'u', password: 'p' } as TConnOra)
	const controller = new AbortController()
	let calls = 0
	let fallbackSignal: AbortSignal | undefined
	let fallbackListens!: () => void
	const fallbackReady = new Promise<void>((resolve) => { fallbackListens = resolve })
	const aborted = (): TResult<TDbRes[], TDbError> => ({ ok: false, error: { message: 'cancelled during fallback', kind: 'aborted' } })
	const exec = t.mock.method(db, 'exec', async (_q: string, _p: TDbParam[], options?: TExecOptions) => {
		calls += 1
		if (calls === 1) {
			return { ok: false, error: { message: 'insufficient privileges', kind: 'query' } } as TResult<TDbRes[], TDbError>
		}
		// The fallback must receive the caller's own signal: capture it and answer 'aborted'
		// only in response to THAT signal firing. A version() that forgot to forward the
		// signal leaves fallbackSignal undefined and fails the assertion below, instead of
		// passing because the mock aborted the controller itself.
		fallbackSignal = options?.signal
		return await new Promise<TResult<TDbRes[], TDbError>>((resolve) => {
			options?.signal?.addEventListener('abort', () => resolve(aborted()), { once: true })
			fallbackListens()
		})
	})
	const vP = db.version({ signal: controller.signal })
	// A rejection handler goes on immediately: a version() that rejects before ever running
	// the fallback must not surface as an unhandledRejection while we wait below.
	vP.catch(() => {})
	try {
		await settleWithin(fallbackReady, 'the fallback to run and listen on the forwarded signal')
		assert.equal(fallbackSignal, controller.signal, 'the fallback exec() must receive the caller signal')
	} finally {
		// If the readiness check above failed (e.g. the fallback never ran), the mock's
		// promise is still pending on the abort event: fire it so the mock and vP settle
		// independently of the assertion.
		controller.abort(new Error('cancelled during fallback'))
	}
	const v = await settleWithin(vP, 'version to settle as aborted')
	assert.equal(v.ok, false)
	assert.equal((v.error as TDbError).kind, 'aborted')
	assert.equal((v.error as TDbError).message, 'cancelled during fallback')
	assert.equal(calls, 2)
	assert.equal(exec.mock.callCount(), 2)
})

// review22 2.2: a NULL in the version column is "no version", not the string "null".
// The real column alias is `ver` (lowercase), so the NULL must live under that key: a
// version reader keyed on `ver` would otherwise never see the NULL and the test would pass
// through the "no column" branch even if NULL were wrongly stringified to "null".
test('version reports NO_VERSION when the version value is NULL', async (t) => {
	const db = new DbConnection({ kind: 'ora', host: '127.0.0.1', service: 'x', user: 'u', password: 'p' } as TConnOra)
	t.mock.method(db, 'exec', async () =>
		({ ok: true, result: [{ schema: [], rows: [{ ver: null }] }] }) as TResult<TDbRes[], TDbError>,
	)
	const v = await db.version()
	assert.equal(v.ok, false)
	assert.equal((v.error as TDbError).code, 'NO_VERSION')
})

// Control for the NO_VERSION test: the same `ver` alias with a non-empty value must read
// back as the version string, so the NULL branch is really about NULL and not about a
// reader that ignores the column entirely.
test('version reads the ver alias when it holds a value', async (t) => {
	const db = new DbConnection({ kind: 'ora', host: '127.0.0.1', service: 'x', user: 'u', password: 'p' } as TConnOra)
	t.mock.method(db, 'exec', async () =>
		({ ok: true, result: [{ schema: [], rows: [{ ver: '21.0.0' }] }] }) as TResult<TDbRes[], TDbError>,
	)
	const v = await db.version()
	assert.equal(v.ok, true)
	if (!v.ok) return
	assert.equal(v.result, '21.0.0')
})

// review4 §2.6: execTxDynamic validated its timeout after loading the driver, so an invalid
// timeout on an unknown kind surfaced as a connect error instead of the TypeError the docs
// promise. The validation must run first and reject before any driver is touched.
test('execTxDynamic rejects an invalid timeout before the driver is loaded', async () => {
	const db = new DbConnection(unknown)
	await assert.rejects(db.execTxDynamic(async () => {}, -5), typeErrorWith(/non-negative/))
	await assert.rejects(db.execTxDynamic(async () => {}, NaN), typeErrorWith(/non-negative/))
	await assert.rejects(db.execTxDynamic(async () => {}, Infinity), typeErrorWith(/non-negative/))
})

// review4 §2.8: close() awaited _adapterPromise bare, so a load that failed while close() was
// in flight rejected the close itself. It must swallow a failed adapter load - not just a
// synchronously-rejected one, but one still pending when close() runs.
test('close() does not reject when a concurrent adapter load fails', async () => {
	const db = new DbConnection(unknown)
	let rejectLoad!: (e: Error) => void
	let factoryCalled!: () => void
	const factoryCalledP = new Promise<void>((resolve) => { factoryCalled = resolve })
	const loadGate = new Promise<never>((_, reject) => { rejectLoad = reject })
	// Observe the load's rejection up front: it may reject before the factory signal is
	// awaited below (or never run the factory at all), and the handler must already be in
	// place so cleanup is safe regardless of how far the load got.
	loadGate.catch(() => {})
	// Replace the adapter factory with a controllable promise so the load is still in
	// flight - not already failed - when close() runs. The factory signal proves the load
	// has actually started before close() is called (a bare setImmediate would not).
	;(db as unknown as { _createAdapter: () => Promise<never> })._createAdapter = () => {
		factoryCalled()
		return loadGate
	}
	const execP = db.exec('SELECT 1', []) // starts the load, pending on loadGate
	// A rejection handler goes on immediately: an exec that rejects before the awaits below
	// must not surface as an unhandledRejection while the test waits on the barriers.
	execP.catch(() => {})
	let closeP: Promise<void> | undefined
	let primaryError: unknown
	let failed = false
	try {
		await settleWithin(factoryCalledP, 'the adapter factory to run') // the factory has run; the load is now in flight
		closeP = db.close() // must not reject; it waits on the in-flight load
		// While the barrier is still closed close() must remain pending - a broken close() that
		// returned immediately (ignoring the unfinished load) would settle here.
		let closeSettled = false
		// Mark settling in BOTH branches: a close() that rejects early must fail the "still
		// waiting" check below, not be hidden by a success-only handler (which would also leak
		// an unhandled rejection from the .then() child promise).
		closeP.then(
			() => { closeSettled = true },
			() => { closeSettled = true },
		)
		await flushMicrotasks()
		assert.equal(closeSettled, false, 'close() must wait for the in-flight load, not return immediately')
	} catch (e) {
		primaryError = e
		failed = true
	} finally {
		// Release the load barrier even if the factory never ran or the intermediate check
		// failed, so the pending exec/close promises below can settle instead of staying
		// unresolved.
		rejectLoad(new Error('driver load failed'))
	}
	// Boundedly await every operation that may have started, preserving the primary error:
	// Promise.all would stop at the first rejection and could leave a still-pending closeP
	// unawaited, so use allSettled. A cleanup error must not mask the primary assertion failure.
	let r: TResult<TDbRes[], TDbError> | undefined
	let closeFulfilled = closeP === undefined // trivially true when close() never got to run
	try {
		const settled = await settleWithin(
			Promise.allSettled([execP, ...(closeP === undefined ? [] : [closeP])]),
			'exec/close to settle once the failed load is swallowed',
		)
		const execSettled = settled[0]
		if (execSettled.status === 'fulfilled') r = execSettled.value as TResult<TDbRes[], TDbError>
		if (closeP !== undefined) closeFulfilled = settled[1].status === 'fulfilled'
	} catch (cleanupError) {
		if (!failed) throw cleanupError
	}
	if (failed) throw primaryError
	assert.ok(r !== undefined, 'exec() must settle once the failed load is swallowed')
	assert.equal(r.ok, false)
	assert.equal(r.error?.kind, 'connect')
	assert.equal(closeFulfilled, true, 'close() must settle without rejecting once the failed load is swallowed')
})

// review4 §2.9: rowsAffected/outParams may legally arrive with no preceding schema (a DML
// statement, an out-only bind); exec() used to drop them. They must attach to an empty result.
test('exec() keeps rowsAffected/outParams that arrive before any schema', async (t) => {
	const db = new DbConnection(unknown)
	t.mock.method(db, 'execStream', async (_q: string, _p: TDbParam[], cb: (e: TDbStreamEvent) => void) => {
		cb({ kind: 'rowsAffected', count: 5 })
		cb({ kind: 'outParams', params: { n: 1 } })
		cb({ kind: 'row', row: { x: 1 } })
		cb({ kind: 'finish' })
	})
	const r = await db.exec('UPDATE t SET x = 1', [])
	assert.equal(r.ok, true)
	if (!r.ok) return
	assert.equal(r.result.length, 1)
	assert.deepEqual(r.result[0]!.schema, [])
	assert.deepEqual(r.result[0]!.rows, [], 'a row with no schema is dropped, not attached to the empty result')
	assert.equal(r.result[0]!.rowsAffected, 5)
	assert.deepEqual(r.result[0]!.outParams, { n: 1 })
})

// review11 §2.1: invalid Oracle pool sizing must reject at construction (TypeError), the
// same contract as connectTimeout - before any driver is loaded. It must not surface
// later as a 'connect' error.
test('DbConnection rejects invalid Oracle pool sizing at construction', () => {
	const base = { kind: 'ora', host: '127.0.0.1', service: 'x', user: 'u', password: 'p' } as TConnOra
	assert.throws(() => new DbConnection({ ...base, poolMin: -1 }), TypeError)
	assert.throws(() => new DbConnection({ ...base, poolMax: 0 }), TypeError)
	assert.throws(() => new DbConnection({ ...base, poolIncrement: 0 }), TypeError)
	assert.throws(() => new DbConnection({ ...base, queueTimeout: -1 }), TypeError)
	assert.throws(() => new DbConnection({ ...base, poolMin: 5, poolMax: 2 }), TypeError)
})

// A fake adapter that records every query it is asked to run, so the liveness ping
// (SELECT 1 before a query that follows a long idle) is observable by its query text.
function makeFakeAdapter(calls: string[], pingImpl?: (cb: (e: TDbStreamEvent) => void) => void): IDbAdapter {
	return {
		versionQuery: () => 'SELECT 1',
		pingQuery: () => 'SELECT 1 AS p',
		execStream: async (query: string, _p: TDbParam[], cb: (e: TDbStreamEvent) => void) => {
			calls.push(query)
			if (query === 'SELECT 1 AS p' && pingImpl) { pingImpl(cb); return }
			cb({ kind: 'finish' })
		},
		execTxDynamic: async () => ({ ok: false, error: { message: 'n/a', kind: 'tx' } }),
		close: async () => {},
	}
}

// liveness ping: a query that follows a long idle is preceded by a SELECT 1 with its
// own short deadline, so a half-open socket (server/NAT dropped the idle connection
// without the client noticing) is torn down before the real query goes out - instead of
// the real query hanging until its first-data deadline.
test('a query after a long idle runs a liveness ping first', async (t) => {
	let now = 0
	t.mock.method(performance, 'now', () => now)
	const calls: string[] = []
	const db = new DbConnection({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	;(db as unknown as { _adapter: () => Promise<IDbAdapter> })._adapter = async () => makeFakeAdapter(calls)

	await db.exec('SELECT 1', [])
	assert.deepEqual(calls, ['SELECT 1'], 'a fresh connection must not be pinged')

	now = 31_000 // idle past the 30s threshold
	await db.exec('SELECT 2', [])
	assert.deepEqual(calls, ['SELECT 1', 'SELECT 1 AS p', 'SELECT 2'], 'the real query must be preceded by a liveness ping')
})

// Frequent queries stay under the idle threshold: no ping between them.
test('no liveness ping when queries are frequent', async (t) => {
	let now = 0
	t.mock.method(performance, 'now', () => now)
	const calls: string[] = []
	const db = new DbConnection({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	;(db as unknown as { _adapter: () => Promise<IDbAdapter> })._adapter = async () => makeFakeAdapter(calls)

	await db.exec('SELECT 1', [])
	now = 5_000 // well under the 30s threshold
	await db.exec('SELECT 2', [])
	assert.deepEqual(calls, ['SELECT 1', 'SELECT 2'])
})

// A liveness ping that fails (a dead socket surfaced as a driver error) must not fail
// the caller's real query: the ping error is swallowed, and the query runs regardless.
test('a failing liveness ping does not fail the real query', async (t) => {
	let now = 0
	t.mock.method(performance, 'now', () => now)
	const calls: string[] = []
	const db = new DbConnection({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	;(db as unknown as { _adapter: () => Promise<IDbAdapter> })._adapter = async () => makeFakeAdapter(calls, () => { throw new Error('socket hangup') })

	now = 31_000 // idle past the 30s threshold
	const r = await db.exec('SELECT 2', [])
	assert.equal(r.ok, true, 'the ping failure must be swallowed, not surfaced')
	assert.deepEqual(calls, ['SELECT 1 AS p', 'SELECT 2'])
})

// An adapter that fails one specific query with a structured error, to exercise the
// idle-clock reset on timeout/connect vs. keep on query errors.
function makeFailingAdapter(calls: string[], failOn: string, error: TDbError): IDbAdapter {
	return {
		versionQuery: () => 'SELECT 1',
		pingQuery: () => 'SELECT 1 AS p',
		execStream: async (query: string, _p: TDbParam[], cb: (e: TDbStreamEvent) => void) => {
			calls.push(query)
			if (query === failOn) { cb({ kind: 'finish', error }); return }
			cb({ kind: 'finish' })
		},
		execTxDynamic: async () => ({ ok: false, error: { message: 'n/a', kind: 'tx' } }),
		close: async () => {},
	}
}

// A timeout leaves the connection in an unknown state (it may be the half-open socket the
// ping is meant to catch), so the idle clock is reset and the very next query pings even
// though no wall-clock idle passed.
test('a timeout resets the idle clock so the next query pings', async (t) => {
	let now = 0
	t.mock.method(performance, 'now', () => now)
	const calls: string[] = []
	const db = new DbConnection({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	;(db as unknown as { _adapter: () => Promise<IDbAdapter> })._adapter = async () => makeFailingAdapter(calls, 'SELECT 1', { message: 'dead socket', kind: 'timeout', code: 'TIMEOUT' })

	const r1 = await db.exec('SELECT 1', [])
	assert.equal(r1.ok, false)
	assert.deepEqual(calls, ['SELECT 1'], 'a fresh connection must not be pinged before the failing query')

	const r2 = await db.exec('SELECT 2', [])
	assert.equal(r2.ok, true)
	assert.deepEqual(calls, ['SELECT 1', 'SELECT 1 AS p', 'SELECT 2'], 'the next query must ping after a timeout')
})

// A query error means the server answered: the connection is known-good, so the idle clock
// is NOT reset and the next query skips the ping.
test('a query error keeps the idle clock (no ping on the next query)', async (t) => {
	let now = 0
	t.mock.method(performance, 'now', () => now)
	const calls: string[] = []
	const db = new DbConnection({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	;(db as unknown as { _adapter: () => Promise<IDbAdapter> })._adapter = async () => makeFailingAdapter(calls, 'SELECT 1', { message: 'syntax error', kind: 'query', code: '2627' })

	// The query error must still advance the idle clock (the server answered): fail the
	// query at t=20s and run the next at t=40s. Only 20s passed since the error (< the 30s
	// threshold), but 40s since the connection was created (> threshold). No ping proves the
	// clock was updated by the error; a regression that left it at creation time would see
	// 40s of idle and ping.
	now = 20_000
	await db.exec('SELECT 1', [])
	now = 40_000
	await db.exec('SELECT 2', [])
	assert.deepEqual(calls, ['SELECT 1', 'SELECT 2'])
})

// A liveness ping that itself times out (the half-open socket the ping is meant to catch)
// flags the connection suspect. A later successful query clears that suspicion: a live
// query is the best proof there is, and relying only on the ping would loop forever on a
// slow-but-healthy connection. So the query after a success skips the ping.
test('a failed liveness ping flags suspect; a successful query clears it', async (t) => {
	let now = 0
	t.mock.method(performance, 'now', () => now)
	const calls: string[] = []
	let querySent!: () => void
	let releaseQuery!: () => void
	const sent = new Promise<void>((resolve) => { querySent = resolve })
	const gate = new Promise<void>((resolve) => { releaseQuery = resolve })
	const adapter = (): IDbAdapter => ({
		versionQuery: () => 'SELECT 1',
		pingQuery: () => 'SELECT 1 AS p',
		execStream: async (query: string, _p: TDbParam[], cb: (e: TDbStreamEvent) => void) => {
			calls.push(query)
			if (query === 'SELECT 1 AS p') { cb({ kind: 'finish', error: { message: 'dead socket', kind: 'timeout', code: 'TIMEOUT' } }); return }
			if (query === 'SELECT 2') { querySent(); await gate; cb({ kind: 'finish' }); return }
			cb({ kind: 'finish' })
		},
		execTxDynamic: async () => ({ ok: false, error: { message: 'n/a', kind: 'tx' } }),
		close: async () => {},
	})
	const db = new DbConnection({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	;(db as unknown as { _adapter: () => Promise<IDbAdapter> })._adapter = async () => adapter()

	now = 31_000 // idle past the 30s threshold: first query triggers a ping, which fails
	const p1 = db.exec('SELECT 2', [])
	p1.catch(() => {})
	let r1: TResult<TDbRes[], TDbError> | undefined
	try {
		await settleWithin(sent, 'the real query to reach the adapter after the failed ping')
		// The failed ping must flag the connection suspect BEFORE this query's own success
		// clears it; a regression that skips raising suspicion reads false here.
		assert.equal((db as unknown as { _suspect: boolean })._suspect, true, 'a failed ping flags the connection suspect')
	} finally {
		releaseQuery()
		try {
			r1 = await settleWithin(p1, 'SELECT 2 to settle after the barrier opens')
		} catch {
			r1 = undefined
		}
	}
	assert.ok(r1 !== undefined, 'SELECT 2 must settle once the barrier opens')
	assert.equal(r1.ok, true)
	assert.deepEqual(calls, ['SELECT 1 AS p', 'SELECT 2'], 'the idle clock fires a ping; it fails and the query still runs')

	// The query above succeeded, so the suspicion the failed ping left behind is cleared:
	// the next query does not ping again without further idle.
	const r2 = await db.exec('SELECT 3', [])
	assert.equal(r2.ok, true)
	assert.deepEqual(calls, ['SELECT 1 AS p', 'SELECT 2', 'SELECT 3'], 'a successful query clears the suspicion (no re-ping)')
})

// An aborted query left the connection in an unknown state too (the caller cancelled
// precisely because the query looked stuck - the half-open signature): the next query
// pings. The adapter's query is stuck until it is released, so the abort is the only way
// the call ends; only once the adapter call settles is its reserved slot freed for a ping.
test('an aborted query marks the connection suspect (next query pings)', async (t) => {
	let now = 0
	t.mock.method(performance, 'now', () => now)
	const calls: string[] = []
	let querySent!: () => void
	let releaseQuery!: () => void
	const sent = new Promise<void>((resolve) => { querySent = resolve })
	const gate = new Promise<void>((resolve) => { releaseQuery = resolve })
	const hanging = (): IDbAdapter => ({
		versionQuery: () => 'SELECT 1',
		pingQuery: () => 'SELECT 1 AS p',
		execStream: async (query: string, _p: TDbParam[], cb: (e: TDbStreamEvent) => void) => {
			calls.push(query)
			if (query === 'SELECT 1') { querySent(); await gate; cb({ kind: 'finish' }); return }
			cb({ kind: 'finish' })
		},
		execTxDynamic: async () => ({ ok: false, error: { message: 'n/a', kind: 'tx' } }),
		close: async () => {},
	})
	const db = new DbConnection({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	;(db as unknown as { _adapter: () => Promise<IDbAdapter> })._adapter = async () => hanging()

	const ac = new AbortController()
	const p = db.exec('SELECT 1', [], { signal: ac.signal })
	p.catch(() => {})
	try {
		await settleWithin(sent, 'the query to reach the (stuck) adapter before cancel')
		ac.abort()
		const r1 = await settleWithin(p, 'the aborted call to settle')
		assert.equal(r1.ok, false)
		assert.equal(r1.error?.kind, 'aborted')
	} finally {
		// Open the adapter's gate even if the abort regressed and p never settled: the stuck
		// adapter call must be released so its slot is freed for the next query below. A
		// cleanup error must not mask the real assertion failure above.
		releaseQuery()
	}

	// The adapter call now settles (its teardown finishes): only then is the reserved slot
	// released, and the next query pings on the still-suspect connection. The release only
	// resolves the adapter's gate; give the settle (and its run.then decrement) a turn before
	// the next query, which would otherwise start while the slot is still held.
	await new Promise((resolve) => setTimeout(resolve, 0))
	await db.exec('SELECT 2', [])
	assert.deepEqual(calls, ['SELECT 1', 'SELECT 1 AS p', 'SELECT 2'], 'an abort must leave the connection suspect, so the next query pings')
})

// A ping whose finish arrived must not wait out the adapter's teardown: a driver stuck in
// conn.close()/end()/detach() after the finish was already delivered must not hold the
// caller (the 30s hard deadline is only for a finish that never comes).
test('a ping ends on its finish even if the teardown hangs', async (t) => {
	let now = 0
	t.mock.method(performance, 'now', () => now)
	enableTimers(t, ['setTimeout'])
	const calls: string[] = []
	const hangingTeardown = (): IDbAdapter => ({
		versionQuery: () => 'SELECT 1',
		pingQuery: () => 'SELECT 1 AS p',
		execStream: async (query: string, _p: TDbParam[], cb: (e: TDbStreamEvent) => void) => {
			calls.push(query)
			if (query === 'SELECT 1 AS p') { cb({ kind: 'finish' }); await new Promise<never>(() => {}) }
			cb({ kind: 'finish' })
		},
		execTxDynamic: async () => ({ ok: false, error: { message: 'n/a', kind: 'tx' } }),
		close: async () => {},
	})
	const db = new DbConnection({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	;(db as unknown as { _adapter: () => Promise<IDbAdapter> })._adapter = async () => hangingTeardown()

	now = 31_000 // idle past the 30s threshold: a ping fires
	// The mocked clock never advances, so the deadline timer can never fire: exec resolving
	// is itself the proof that the finish (not the deadline) released the waiter.
	const r = await settleWithin(db.exec('SELECT 2', []), 'the ping finish to release the waiter')
	assert.equal(r.ok, true, 'the ping finish releases the waiter despite the hanging teardown')
	assert.deepEqual(calls, ['SELECT 1 AS p', 'SELECT 2'], 'the ping finish releases the waiter immediately, before the deadline timer fires')
})

// The root fix: a query that produces no first event must be bounded by the first-data
// deadline (the very symptom the incident showed), not by the adapter's silence.
test('a query that never emits data times out on the first-data deadline', async () => {
	const db = new DbConnection({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	;(db as unknown as { _adapter: () => Promise<IDbAdapter> })._adapter = async () => ({
		versionQuery: () => 'SELECT 1',
		pingQuery: () => 'SELECT 1 AS p',
		execStream: async () => { await new Promise<never>(() => {}) },
		execTxDynamic: async () => ({ ok: false, error: { message: 'n/a', kind: 'tx' } }),
		close: async () => {},
	})
	const r = await settleWithin(db.exec('SELECT 1', [], { firstDataTimeoutMs: 50 }), 'the query to time out on the first-data deadline')
	assert.equal(r.ok, false)
	assert.equal(r.error?.kind, 'timeout')
})

// While another query is in flight the connection is demonstrably alive, so a long idle on
// the clock must not trigger a ping: long streams would otherwise look "idle" and every
// concurrent query would pile a ping on top of them (and at pool saturation self-perpetuate).
test('no liveness ping while another query is in flight', async (t) => {
	let now = 0
	t.mock.method(performance, 'now', () => now)
	const calls: string[] = []
	let sent1!: () => void
	let release1!: () => void
	const sent = new Promise<void>((resolve) => { sent1 = resolve })
	const gate1 = new Promise<void>((resolve) => { release1 = resolve })
	const slowFirst = (): IDbAdapter => ({
		versionQuery: () => 'SELECT 1',
		pingQuery: () => 'SELECT 1 AS p',
		execStream: async (query: string, _p: TDbParam[], cb: (e: TDbStreamEvent) => void) => {
			calls.push(query)
			if (query === 'SELECT 1') { sent1(); await gate1; cb({ kind: 'finish' }); return }
			cb({ kind: 'finish' })
		},
		execTxDynamic: async () => ({ ok: false, error: { message: 'n/a', kind: 'tx' } }),
		close: async () => {},
	})
	const db = new DbConnection({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	;(db as unknown as { _adapter: () => Promise<IDbAdapter> })._adapter = async () => slowFirst()

	const p1 = db.exec('SELECT 1', []) // stays in flight
	p1.catch(() => {})
	let primaryError: unknown
	let failed = false
	try {
		await settleWithin(sent, 'SELECT 1 to reach the adapter')
		now = 31_000 // idle past the threshold, but a query is already in flight
		const r2 = await settleWithin(db.exec('SELECT 2', []), 'SELECT 2 to run without a ping')
		assert.equal(r2.ok, true)
		assert.deepEqual(calls, ['SELECT 1', 'SELECT 2'], 'no ping while a query is in flight')
	} catch (e) {
		primaryError = e
		failed = true
	} finally {
		// Open the barrier even if a check failed, then let the released query settle so its
		// deadline timer is cleared before the mocks are restored. A cleanup error must not
		// mask the real assertion failure above - but if the primary checks all passed, a
		// cleanup failure must fail the test on its own. The failure is tracked separately
		// from the thrown value so a rejection of `undefined` is not mistaken for "no error".
		release1()
		try {
			await settleWithin(p1, 'SELECT 1 to settle after release')
		} catch (cleanupError) {
			if (!failed) throw cleanupError
		}
	}
	if (failed) throw primaryError
})

// A suspicion does not override the in-flight guard: while another query runs, no ping is
// started even under suspicion - the ping probes the pool's *next* socket, not the one the
// running query holds, so it would test the wrong thing. The suspicion is kept and pings
// once the connection is free again.
test('no ping under suspicion while another query is in flight', async (t) => {
	let now = 0
	t.mock.method(performance, 'now', () => now)
	const calls: string[] = []
	let sentA!: () => void
	let releaseA!: () => void
	const sent = new Promise<void>((r) => { sentA = r })
	const gateA = new Promise<void>((r) => { releaseA = r })
	const adapter = (): IDbAdapter => ({
		versionQuery: () => 'SELECT 1',
		pingQuery: () => 'SELECT 1 AS p',
		execStream: async (query: string, _p: TDbParam[], cb: (e: TDbStreamEvent) => void) => {
			calls.push(query)
			if (query === 'SELECT A') { sentA(); await gateA; cb({ kind: 'finish' }); return }
			if (query === 'SELECT B') { cb({ kind: 'finish', error: { message: 'dead', kind: 'timeout', code: 'TIMEOUT' } }); return }
			if (query === 'SELECT C') { cb({ kind: 'finish', error: { message: 'n/a', kind: 'query', code: 'QRY' } }); return }
			cb({ kind: 'finish' })
		},
		execTxDynamic: async () => ({ ok: false, error: { message: 'n/a', kind: 'tx' } }),
		close: async () => {},
	})
	const db = new DbConnection({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	;(db as unknown as { _adapter: () => Promise<IDbAdapter> })._adapter = async () => adapter()

	// A goes out first and stays in flight (blocked on gateA).
	const pA = db.exec('SELECT A', [])
	pA.catch(() => {})
	// B runs while A is in flight and fails -> the connection becomes suspect.
	let primaryError: unknown
	let failed = false
	try {
		await settleWithin(sent, 'SELECT A to reach the adapter')
		const rB = await settleWithin(db.exec('SELECT B', []), 'SELECT B to run while A is in flight')
		assert.equal(rB.ok, false)
		// C faces suspicion while A is still in flight: no ping, C runs at once. C ends with a
		// plain query error (neither proof of life nor a fresh timeout), so it must not clear
		// the suspicion B raised.
		const rC = await settleWithin(db.exec('SELECT C', []), 'SELECT C to run under suspicion')
		assert.equal(rC.ok, false)
		assert.deepEqual(calls, ['SELECT A', 'SELECT B', 'SELECT C'], 'no ping under suspicion while a query is in flight')
	} catch (e) {
		primaryError = e
		failed = true
	} finally {
		// A finally finishes cleanly (it started before the suspicion, so its success does not
		// clear it) and the connection is free: the kept suspicion now forces a ping. Open the
		// barrier even if a check failed, then let A settle before the next query. A cleanup
		// error must not mask the real assertion failure above - but if the primary checks all
		// passed, a cleanup failure must fail the test on its own. The failure is tracked
		// separately from the thrown value so a rejection of `undefined` is not mistaken for
		// "no error".
		releaseA()
		try {
			await settleWithin(pA, 'SELECT A to settle after release')
		} catch (cleanupError) {
			if (!failed) throw cleanupError
		}
	}
	if (failed) throw primaryError
	// Counting only the ping would still pass if SELECT D never reached the adapter or
	// failed right after a successful ping. Assert the real query's success and the full
	// sequence, which must end with the kept suspicion's ping followed by SELECT D.
	const rD = await db.exec('SELECT D', [])
	assert.equal(rD.ok, true, 'SELECT D must succeed once the connection is free')
	assert.deepEqual(calls, ['SELECT A', 'SELECT B', 'SELECT C', 'SELECT 1 AS p', 'SELECT D'], 'the kept suspicion pings once the connection is free, then the real query runs')
})

// A ping that never answers (the half-open socket itself) must be cut off by its own 5s
// deadline, not wait out the 30s hard deadline: the timeout releases the ping's waiter on
// the spot. But the timeout condemns the socket, so the facade withholds the query until the
// adapter confirms its teardown - and a socket that never answers also never tears down, so
// the confirmation never arrives; once the orphan grace passes the query is failed with a
// connection error instead of being run on the half-open socket.
test('a never-answering liveness ping is cut off at its deadline and fails the query when teardown is unconfirmed', async (t) => {
	let now = 0
	t.mock.method(performance, 'now', () => now)
	enableTimers(t, ['setTimeout'])
	const calls: string[] = []
	const adapter = (): IDbAdapter => ({
		versionQuery: () => 'SELECT 1',
		pingQuery: () => 'SELECT 1 AS p',
		execStream: async (query: string, _p: TDbParam[], cb: (e: TDbStreamEvent) => void) => {
			calls.push(query)
			if (query === 'SELECT 1 AS p') { await new Promise<never>(() => {}) } // hang forever
			cb({ kind: 'finish' })
		},
		execTxDynamic: async () => ({ ok: false, error: { message: 'n/a', kind: 'tx' } }),
		close: async () => {},
	})
	const db = new DbConnection({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	const dbAny = db as unknown as { _livenessTimeoutMs: number; _orphanGraceMs: number; _adapter: () => Promise<IDbAdapter> }
	dbAny._livenessTimeoutMs = 30
	dbAny._orphanGraceMs = 40
	dbAny._adapter = async () => adapter()

	now = 31_000 // idle: the ping fires and never answers
	const armedDeadline = observeTimerRegistrations(30)
	const armedGrace = observeTimerRegistrations(40)
	const p = db.exec('SELECT 2', [])
	p.catch(() => {})
	await waitFor(() => armedDeadline() > 0, 'the ping deadline timer to be armed')
	// The ping is in flight and the real query must wait for the deadline, not run first.
	assert.deepEqual(calls, ['SELECT 1 AS p'], 'the ping must be in flight before the real query runs')
	// Right before the deadline the query must still be held back...
	t.mock.timers.tick(29)
	await flushMicrotasks() // let any promise continuations run before asserting the hold
	assert.deepEqual(calls, ['SELECT 1 AS p'], 'the query is still withheld a moment before the deadline')
	// ...at the deadline the timeout releases the ping's waiter, but the socket was condemned:
	// the query is now withheld until the adapter confirms its teardown, not run on the spot.
	t.mock.timers.tick(1)
	await flushMicrotasks()
	assert.deepEqual(calls, ['SELECT 1 AS p'], 'the query stays withheld after the deadline while teardown is unconfirmed')
	// The confirmation bound (and the orphan-slot grace) is armed...
	await waitFor(() => armedGrace() > 0, 'the confirmation/grace timer to be armed')
	// ...and the adapter never settles, so the confirmation never arrives: once the grace
	// passes the query fails with a connection error, and the real query never ran.
	t.mock.timers.tick(40)
	const r = await settleWithin(p, 'the query to fail once the confirmation times out')
	assert.equal(r.ok, false, 'an unconfirmed condemnation must fail the query')
	assert.equal(r.error?.kind, 'connect', 'the failure is reported as a connection error')
	assert.deepEqual(calls, ['SELECT 1 AS p'], 'the query never ran on the half-open socket')
})

// A ping answered with a query error is NOT proof of health: the probe could not be
// served (bad SQL, permissions, a dialect quirk in the ping itself), so the ping counts as
// "not alive" and leaves the connection suspect. The real query that follows still runs,
// and only its success clears the suspicion.
test('a ping answered with a query error leaves the connection suspect', async (t) => {
	let now = 0
	t.mock.method(performance, 'now', () => now)
	const calls: string[] = []
	let sent!: () => void
	let release!: () => void
	const sentP = new Promise<void>((r) => { sent = r })
	const gate = new Promise<void>((r) => { release = r })
	const adapter = (): IDbAdapter => ({
		versionQuery: () => 'SELECT 1',
		pingQuery: () => 'SELECT 1 AS p',
		execStream: async (query: string, _p: TDbParam[], cb: (e: TDbStreamEvent) => void) => {
			calls.push(query)
			if (query === 'SELECT 1 AS p') { cb({ kind: 'finish', error: { message: 'permission denied', kind: 'query', code: '42501' } }); return }
			if (query === 'SELECT 2') { sent(); await gate; cb({ kind: 'finish' }); return }
			cb({ kind: 'finish' })
		},
		execTxDynamic: async () => ({ ok: false, error: { message: 'n/a', kind: 'tx' } }),
		close: async () => {},
	})
	const db = new DbConnection({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	;(db as unknown as { _adapter: () => Promise<IDbAdapter> })._adapter = async () => adapter()

	now = 31_000
	const p = db.exec('SELECT 2', [])
	p.catch(() => {})
	let r: TResult<TDbRes[], TDbError> | undefined
	try {
		await settleWithin(sentP, 'the ping to run and the real query to reach the adapter')
		assert.equal((db as unknown as { _suspect: boolean })._suspect, true, 'a query-error ping answer leaves the connection suspect')
	} finally {
		// Open the barrier even if the check failed, then let the released query settle so its
		// deadline timer is cleared before the mocks are restored. A cleanup error must not
		// mask the real assertion failure above.
		release()
		try {
			r = await settleWithin(p, 'SELECT 2 to settle after release')
		} catch {
			r = undefined
		}
	}
	assert.ok(r !== undefined, 'SELECT 2 must settle once the barrier opens')
	assert.equal(r.ok, true)
	assert.equal((db as unknown as { _suspect: boolean })._suspect, false, 'the successful query clears the suspicion')
})

// A cancellation while the adapter is still loading (driver import, first pool connect) must
// end the call as aborted now, not wait out the load and then mislabel its outcome.
test('an abort while the adapter is still loading ends the call as aborted', async (t) => {
	const db = new DbConnection({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	let started!: () => void
	const loadStarted = new Promise<void>((r) => { started = r })
	// A load that never settles: the abort must cut THIS waiter short; the load keeps going.
	;(db as unknown as { _adapter: () => Promise<IDbAdapter> })._adapter = async () => {
		started()
		await new Promise<never>(() => {})
		throw new Error('unreachable')
	}
	const controller = new AbortController()
	const p = db.exec('SELECT 1', [], { signal: controller.signal })
	p.catch(() => {})
	await settleWithin(loadStarted, 'the adapter load to start')
	controller.abort()
	const r = await settleWithin(p, 'the aborted call to settle while the load is still pending')
	assert.equal(r.ok, false)
	assert.equal(r.error?.kind, 'aborted')
})

// A second caller arriving while a ping is in flight joins the SAME ping instead of
// starting a second probe: the shared promise is awaited by every caller, and only the
// first (the sole admitted one) started it.
test('a second caller joins the in-flight ping instead of starting its own', async (t) => {
	let now = 0
	t.mock.method(performance, 'now', () => now)
	const calls: string[] = []
	let pingStarted!: () => void
	let releasePing!: () => void
	const started = new Promise<void>((r) => { pingStarted = r })
	const gate = new Promise<void>((r) => { releasePing = r })
	const adapter = (): IDbAdapter => ({
		versionQuery: () => 'SELECT 1',
		pingQuery: () => 'SELECT 1 AS p',
		execStream: async (query: string, _p: TDbParam[], cb: (e: TDbStreamEvent) => void) => {
			calls.push(query)
			if (query === 'SELECT 1 AS p') { pingStarted(); await gate; cb({ kind: 'finish' }); return }
			cb({ kind: 'finish' })
		},
		execTxDynamic: async () => ({ ok: false, error: { message: 'n/a', kind: 'tx' } }),
		close: async () => {},
	})
	const db = new DbConnection({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	;(db as unknown as { _adapter: () => Promise<IDbAdapter> })._adapter = async () => adapter()

	now = 31_000 // idle: the first call starts the ping and waits on it
	const p1 = db.exec('SELECT 2', [])
	p1.catch(() => {})
	// The second call must join the SAME in-flight ping, not run its query nor start a
	// second probe: while the barrier is still closed exactly one probe is in flight and
	// no user query has reached the adapter.
	let both: [TResult<TDbRes[], TDbError>, TResult<TDbRes[], TDbError>] | undefined
	let p2: Promise<TResult<TDbRes[], TDbError>> | undefined
	let primaryError: unknown
	let failed = false
	try {
		// Confirm the first caller's ping is actually in flight BEFORE the second call is
		// launched: the scenario under test is "a new call joins the already-running check",
		// which a second call fired too early would never exercise.
		await settleWithin(started, 'the ping to be in flight')
		p2 = db.exec('SELECT 3', []) // a second call arrives once the ping is already running
		p2.catch(() => {})
		await new Promise((resolve) => setImmediate(resolve))
		assert.equal((db as unknown as { _probesInFlight: number })._probesInFlight, 1, 'exactly one ping in flight')
		assert.deepEqual(calls, ['SELECT 1 AS p'], 'the second caller must wait on the shared ping, not run its query')
	} catch (e) {
		primaryError = e
		failed = true
	} finally {
		// Open the ping barrier even if a check failed, then let BOTH callers settle before the
		// mocks are restored. Promise.all would stop at the first rejection and leave the second
		// caller running past the mock restore, so use allSettled. A caller rejection is surfaced
		// with its own reason instead of being masked by a cleanup error or a generic
		// "both !== undefined" assertion.
		releasePing() // the ping answers
		try {
			const settled = await settleWithin(
				Promise.allSettled([p1, ...(p2 === undefined ? [] : [p2])]),
				'the shared-ping callers to settle',
			)
			const values = settled.map((s) => (s.status === 'fulfilled' ? s.value : undefined))
			if (values[0] !== undefined && values[1] !== undefined) {
				both = [values[0] as TResult<TDbRes[], TDbError>, values[1] as TResult<TDbRes[], TDbError>]
			} else if (!failed) {
				const rejected = settled.find((s) => s.status === 'rejected') as PromiseRejectedResult | undefined
				throw rejected?.reason instanceof Error ? rejected.reason : new Error(String(rejected?.reason))
			}
		} catch (cleanupError) {
			if (!failed) throw cleanupError
		}
	}
	if (failed) throw primaryError
	assert.ok(both !== undefined, 'both callers must settle once the ping barrier opens')
	assert.equal(both[0].ok, true)
	assert.equal(both[1].ok, true)
	// Exactly one ping is shared by both callers, and each user query runs exactly once after
	// it. The relative order of the two user queries is not part of the contract (both merely
	// wait on the same ping), so count them rather than imposing an order.
	assert.equal(calls.filter((q) => q === 'SELECT 1 AS p').length, 1, 'only one ping is shared by both callers')
	assert.deepEqual([...calls.filter((q) => q !== 'SELECT 1 AS p')].sort(), ['SELECT 2', 'SELECT 3'], 'each user query runs exactly once after the shared ping')
})

// A cancellation that fires while the call waits on a shared ping must end the call as
// aborted and must NOT run the real query on a signal the caller already gave up on.
test('a cancel while waiting on the ping ends the call as aborted (no query)', async (t) => {
	let now = 0
	t.mock.method(performance, 'now', () => now)
	const calls: string[] = []
	let pingStarted!: () => void
	let releasePing!: () => void
	let probeSignal: AbortSignal | undefined
	const started = new Promise<void>((r) => { pingStarted = r })
	const gate = new Promise<void>((r) => { releasePing = r })
	const adapter = (): IDbAdapter => ({
		versionQuery: () => 'SELECT 1',
		pingQuery: () => 'SELECT 1 AS p',
		execStream: async (query: string, _p: TDbParam[], cb: (e: TDbStreamEvent) => void, signal?: AbortSignal) => {
			calls.push(query)
			if (query === 'SELECT 1 AS p') { probeSignal = signal; pingStarted(); await gate; cb({ kind: 'finish' }); return }
			cb({ kind: 'finish' })
		},
		execTxDynamic: async () => ({ ok: false, error: { message: 'n/a', kind: 'tx' } }),
		close: async () => {},
	})
	const db = new DbConnection({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	;(db as unknown as { _adapter: () => Promise<IDbAdapter> })._adapter = async () => adapter()

	now = 31_000 // idle: a ping starts and the call waits on it
	const ac = new AbortController()
	const pA = db.exec('SELECT 2', [], { signal: ac.signal })
	pA.catch(() => {})
	// A second caller joins the SAME in-flight ping, without a signal. Aborting the first
	// caller must not cancel the shared liveness check for the second, and the aborted call
	// must not send its SQL late once the barrier opens.
	const pB = db.exec('SELECT 3', [])
	pB.catch(() => {})
	let rB: TResult<TDbRes[], TDbError> | undefined
	try {
		// Confirm the shared ping is actually in flight and both callers have joined its wait
		// (a setImmediate turn lets the second caller reach the shared ping) BEFORE aborting:
		// an abort fired earlier could land while the first caller is still loading the adapter
		// and never exercise the cancel-while-waiting-on-the-ping path.
		await settleWithin(started, 'the ping to be in flight')
		await new Promise((resolve) => setImmediate(resolve))
		ac.abort()
		const rA = await settleWithin(pA, 'the aborted caller to settle')
		assert.equal(rA.ok, false)
		assert.equal(rA.error?.kind, 'aborted')
		// While the barrier is still closed: the probe runs on its OWN controller, so the first
		// caller's abort must not have cancelled it, and the second caller's SQL is not out yet.
		assert.equal(probeSignal?.aborted, false, 'the first caller abort must not cancel the shared probe')
		assert.deepEqual(calls, ['SELECT 1 AS p'], 'the real query must not run after a cancel during the ping')
	} finally {
		// Open the ping barrier even if a check failed, then let the surviving caller settle
		// before the mocks are restored. A cleanup error must not mask the real assertion.
		releasePing() // let the orphaned ping finish and its shared promise settle
		try {
			rB = await settleWithin(pB, 'the surviving caller to settle')
		} catch {
			rB = undefined
		}
	}
	assert.ok(rB !== undefined, 'the surviving caller must settle once the ping barrier opens')
	assert.equal(rB.ok, true, 'the second caller survives the first caller abort and still runs')
	assert.deepEqual(calls, ['SELECT 1 AS p', 'SELECT 3'], 'only the surviving caller SQL runs after the ping, never the aborted one')
})

// A ping whose adapter call never settles (a driver stuck in cancel past the 5s deadline)
// must not be followed by a second probe over the still-running one: the probe's lifetime
// is the adapter promise, not the 5s wait, so a degraded connection does not pile probes.
test('a timed-out ping does not spawn a second probe over the unfinished one', async (t) => {
	let now = 0
	t.mock.method(performance, 'now', () => now)
	enableTimers(t, ['setTimeout'])
	const calls: string[] = []
	let pingCount = 0
	const adapter = (): IDbAdapter => ({
		versionQuery: () => 'SELECT 1',
		pingQuery: () => 'SELECT 1 AS p',
		execStream: async (query: string, _p: TDbParam[], cb: (e: TDbStreamEvent) => void) => {
			calls.push(query)
			if (query === 'SELECT 1 AS p') {
				pingCount++
				if (pingCount === 1) { await new Promise<never>(() => {}) } // the first probe hangs forever
				// An unexpected second probe must complete so the assertion below fails fast
				// instead of the suite hanging on a regression that re-pings the unfinished probe.
				cb({ kind: 'finish' })
				return
			}
			cb({ kind: 'finish' })
		},
		execTxDynamic: async () => ({ ok: false, error: { message: 'n/a', kind: 'tx' } }),
		close: async () => {},
	})
	const db = new DbConnection({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	const dbAny = db as unknown as { _livenessTimeoutMs: number; _orphanGraceMs: number; _adapter: () => Promise<IDbAdapter> }
	dbAny._livenessTimeoutMs = 30
	dbAny._orphanGraceMs = 40
	dbAny._adapter = async () => adapter()

	now = 31_000
	const armedDeadline = observeTimerRegistrations(30)
	const armedGrace = observeTimerRegistrations(40)
	const r1 = db.exec('SELECT 2', []) // idle -> ping; the ping hangs, so its deadline ends the probe
	r1.catch(() => {})
	await waitFor(() => armedDeadline() > 0, 'the ping deadline timer to be armed')
	t.mock.timers.tick(30) // ping deadline (livenessTimeoutMs) fires, condemning the socket
	// The timed-out ping's adapter call is still unfinished (hanging forever), so the slot is
	// still held and the confirmation still outstanding: advance the idle clock past the
	// threshold and issue a second query. It must not spawn a second probe over the unfinished
	// one - it joins the still-pending first probe's outcome instead.
	now = 70_000
	const r2 = db.exec('SELECT 3', [])
	r2.catch(() => {})
	await flushMicrotasks()
	assert.equal(calls.filter((q) => q === 'SELECT 1 AS p').length, 1, 'no second probe while the first is still unfinished')

	// The first probe never settles, so its condemnation is never confirmed: once the grace
	// passes, both the withheld query and the joining query fail with a connection error
	// (and the slot is released).
	await waitFor(() => armedGrace() > 0, 'the confirmation/grace timer to be armed')
	t.mock.timers.tick(40)
	const rr1 = await settleWithin(r1, 'the withheld query to fail once the confirmation times out')
	assert.equal(rr1.ok, false, 'an unconfirmed condemnation must fail the withheld query')
	assert.equal(rr1.error?.kind, 'connect', 'the failure is reported as a connection error')
	const rr2 = await settleWithin(r2, 'the joining query to fail with the shared ping')
	assert.equal(rr2.ok, false, 'a query joining an unconfirmed condemnation must also fail')
	assert.equal(rr2.error?.kind, 'connect', 'the joining failure is also a connection error')
})

// A query that started BEFORE a suspicion was raised must not clear it when it later
// succeeds: the success predates the evidence of trouble, so it says nothing about it.
test('a success started before the suspicion does not clear it', async (t) => {
	let now = 0
	t.mock.method(performance, 'now', () => now)
	const calls: string[] = []
	let sentX!: () => void
	let releaseX!: () => void
	const sent = new Promise<void>((r) => { sentX = r })
	const gateX = new Promise<void>((r) => { releaseX = r })
	const adapter = (): IDbAdapter => ({
		versionQuery: () => 'SELECT 1',
		pingQuery: () => 'SELECT 1 AS p',
		execStream: async (query: string, _p: TDbParam[], cb: (e: TDbStreamEvent) => void) => {
			calls.push(query)
			if (query === 'SELECT X') { sentX(); await gateX; cb({ kind: 'finish' }); return }
			if (query === 'SELECT Y') { cb({ kind: 'finish', error: { message: 'dead', kind: 'timeout', code: 'TIMEOUT' } }); return }
			cb({ kind: 'finish' })
		},
		execTxDynamic: async () => ({ ok: false, error: { message: 'n/a', kind: 'tx' } }),
		close: async () => {},
	})
	const db = new DbConnection({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	;(db as unknown as { _adapter: () => Promise<IDbAdapter> })._adapter = async () => adapter()

	const pX = db.exec('SELECT X', []) // starts first, hangs
	pX.catch(() => {})
	let rX: TResult<TDbRes[], TDbError> | undefined
	try {
		await settleWithin(sent, 'SELECT X to reach the adapter')
		const rY = await settleWithin(db.exec('SELECT Y', []), 'SELECT Y to fail while X is in flight')
		assert.equal(rY.ok, false)
	} finally {
		// Open the barrier even if the check failed, then let X succeed AFTER the suspicion was
		// raised and settle before the next query. A cleanup error must not mask the assertion.
		releaseX()
		try {
			rX = await settleWithin(pX, 'SELECT X to settle after release')
		} catch {
			rX = undefined
		}
	}
	assert.ok(rX !== undefined, 'SELECT X must settle once the barrier opens')
	assert.equal(rX.ok, true)

	// X's success predates Y's failure: it must not clear the suspicion, so the next query
	// pings.
	await db.exec('SELECT Z', [])
	assert.equal(calls.filter((q) => q === 'SELECT 1 AS p').length, 1, 'a success that predates the suspicion must not clear it')
})

// A query that times out keeps its slot until the adapter call settles, not until the
// public call returns: the adapter may still be tearing the socket down and holding a pool
// slot, and a concurrent ping would test the wrong socket while it does. Symmetric with the
// probe's flight slot (_probesInFlight).
test('a timed-out query holds its slot until the adapter call settles', async (t) => {
	let now = 0
	t.mock.method(performance, 'now', () => now)
	enableTimers(t, ['setTimeout'])
	const calls: string[] = []
	let releaseX!: () => void
	const gate = new Promise<void>((r) => { releaseX = r })
	const adapter = (): IDbAdapter => ({
		versionQuery: () => 'SELECT 1',
		pingQuery: () => 'SELECT 1 AS p',
		execStream: async (query: string, _p: TDbParam[], cb: (e: TDbStreamEvent) => void) => {
			calls.push(query)
			if (query === 'SELECT X') { await gate; cb({ kind: 'finish' }); return } // hang until released
			cb({ kind: 'finish' })
		},
		execTxDynamic: async () => ({ ok: false, error: { message: 'n/a', kind: 'tx' } }),
		close: async () => {},
	})
	const db = new DbConnection({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	;(db as unknown as { _adapter: () => Promise<IDbAdapter> })._adapter = async () => adapter()

	const armedDeadline = observeTimerRegistrations(5_000)
	const pX = db.exec('SELECT X', [], { firstDataTimeoutMs: 5_000 })
	pX.catch(() => {})
	let primaryError: unknown
	let failed = false
	try {
		await waitFor(() => armedDeadline() > 0, 'the first-data deadline timer to be armed')
		t.mock.timers.tick(5_000) // first-data deadline: the outcome is published while the adapter hangs
		const r1 = await settleWithin(pX, 'the timeout outcome to be published')
		assert.equal(r1.ok, false)
		assert.equal(r1.error?.kind, 'timeout')

		// The adapter call for SELECT X is still hanging: its slot is held until it settles, so
		// the next query must not start a ping over it - it runs straight away. Move the idle
		// clock past the threshold BEFORE SELECT Y (while X is still blocked): the ping must
		// stay suppressed because the slot is held, not because the clock is fresh.
		now = 31_000
		await settleWithin(db.exec('SELECT Y', []), 'SELECT Y to run without a ping while the timed-out query holds its slot')
		assert.deepEqual(calls, ['SELECT X', 'SELECT Y'], 'no ping while the timed-out query still holds its slot')
	} catch (e) {
		primaryError = e
		failed = true
	} finally {
		// Open the gate even if a check failed, so the gated adapter call settles and its slot
		// is released before the mocks are restored. A cleanup error must not mask the primary
		// assertion failure.
		releaseX()
		try {
			await flushMicrotasks()
		} catch (cleanupError) {
			if (!failed) throw cleanupError
		}
	}
	if (failed) throw primaryError

	// Once the adapter call settles, the slot goes back and the next idle query can ping
	// again - the held slot must not leave liveness permanently disabled.
	now = 62_000
	await settleWithin(db.exec('SELECT Z', []), 'SELECT Z to run with a ping once the slot is released')
	assert.deepEqual(calls, ['SELECT X', 'SELECT Y', 'SELECT 1 AS p', 'SELECT Z'], 'the slot is released once the adapter settles, so the next idle query pings')
})

// A probe that timed out and whose adapter call hangs (a driver stuck in cancel) must not
// block close(): the probe's own deadline already ended the probe, and close() tears the
// whole connection down rather than waiting on the orphaned probe. The query itself was
// withheld (the condemned socket never confirmed its teardown), so it fails with a
// connection error - but close() still returns without waiting on the hanging adapter call.
test('close() returns while a timed-out probe still hangs', async (t) => {
	let now = 0
	t.mock.method(performance, 'now', () => now)
	const calls: string[] = []
	let closed = 0
	const adapter = (): IDbAdapter => ({
		versionQuery: () => 'SELECT 1',
		pingQuery: () => 'SELECT 1 AS p',
		execStream: async (query: string, _p: TDbParam[], cb: (e: TDbStreamEvent) => void) => {
			calls.push(query)
			if (query === 'SELECT 1 AS p') { await new Promise<never>(() => {}) } // hang forever
			cb({ kind: 'finish' })
		},
		execTxDynamic: async () => ({ ok: false, error: { message: 'n/a', kind: 'tx' } }),
		close: async () => { closed += 1 },
	})
	const db = new DbConnection({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	// Substitute the factory, not _adapter: the real _adapter caches its result in
	// _adapterPromise, and close() keys off that promise. Overriding _adapter alone would
	// leave _adapterPromise unset, making close() a no-op and this test vacuous.
	const dbAny = db as unknown as { _livenessTimeoutMs: number; _orphanGraceMs: number; _createAdapter: () => Promise<IDbAdapter>; _probesInFlight: number }
	dbAny._livenessTimeoutMs = 30
	dbAny._orphanGraceMs = 30
	dbAny._createAdapter = async () => adapter()

	now = 31_000
	// The condemned-socket teardown confirmation (and the probe grace that precedes it) are
	// unref'd timers, so a bare await here leaves the event loop with no ref'd handle during
	// the ~30 ms confirmation window. On Node 22 the runner's beforeExit then fires mid-test
	// and cancels the rest of the file. settleWithin arms a ref'd wall-clock watchdog that
	// keeps the loop alive until the connect error lands.
	const r = await settleWithin(db.exec('SELECT 2', []), 'the condemned-socket query to fail once the teardown is never confirmed')
	assert.equal(r.ok, false, 'the query fails when the condemned socket never confirms its teardown')
	assert.equal(r.error?.kind, 'connect', 'the failure is reported as a connection error')
	// The ping really ran (its adapter call still hangs) and the real query never followed it.
	assert.deepEqual(calls, ['SELECT 1 AS p'], 'the ping ran first and the query never ran on the half-open socket')
	assert.equal(dbAny._probesInFlight, 0, 'the grace released the orphaned probe slot')

	// The probe's adapter call is STILL hanging. close() must not wait on it: race it
	// against a real timer (performance.now is mocked, so the wall clock is the timer).
	// settleWithin clears its watchdog in a finally, so even if close() rejects the timer
	// cannot linger and hold the process open.
	await settleWithin(db.close(), 'close() to return without waiting on the orphaned probe')
	// The real caching path was exercised: close() resolved the cached adapter and closed
	// it, without waiting on the orphaned probe's adapter call.
	assert.equal(closed, 1, 'close() must close the cached adapter')
})

// The slot is released only after BOTH the outcome is published and the adapter call has
// settled. A successful finish does not settle the adapter call here: the query ends for
// the caller, but the gated adapter call still holds the slot, so the next query must not
// start a ping over it; once the gate opens and the call settles, the ping is allowed.
test('a finished query holds its slot until the adapter call settles', async (t) => {
	let now = 0
	t.mock.method(performance, 'now', () => now)
	const calls: string[] = []
	let release!: () => void
	const gate = new Promise<void>((r) => { release = r })
	const adapter = (): IDbAdapter => ({
		versionQuery: () => 'SELECT 1',
		pingQuery: () => 'SELECT 1 AS p',
		execStream: async (query: string, _p: TDbParam[], cb: (e: TDbStreamEvent) => void) => {
			calls.push(query)
			if (query === 'SELECT A') { cb({ kind: 'finish' }); await gate; return }
			cb({ kind: 'finish' })
		},
		execTxDynamic: async () => ({ ok: false, error: { message: 'n/a', kind: 'tx' } }),
		close: async () => {},
	})
	const db = new DbConnection({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	;(db as unknown as { _adapter: () => Promise<IDbAdapter> })._adapter = async () => adapter()

	let primaryError: unknown
	let failed = false
	try {
		const rA = await settleWithin(db.exec('SELECT A', []), 'SELECT A to finish while its adapter call stays gated')
		assert.equal(rA.ok, true)

		// Idle now, but A still holds its slot: the next query runs straight away, no ping.
		now = 40_000
		await settleWithin(db.exec('SELECT B', []), 'SELECT B to run without a ping while the finished query holds its slot')
		assert.deepEqual(calls, ['SELECT A', 'SELECT B'], 'no ping while the finished query still holds its slot')
	} catch (e) {
		primaryError = e
		failed = true
	} finally {
		// Open the gate even if a check failed: the gated adapter call must settle and its slot
		// must be released before the mocks are restored. A cleanup error must not mask the
		// primary assertion failure.
		release()
		try {
			await flushMicrotasks()
		} catch (cleanupError) {
			if (!failed) throw cleanupError
		}
	}
	if (failed) throw primaryError

	// A's adapter call settles, its slot is released; a later idle query pings.
	now = 90_000
	await settleWithin(db.exec('SELECT C', []), 'SELECT C to run with a ping once the finished query has settled')
	assert.equal(calls.filter((q) => q === 'SELECT 1 AS p').length, 1, 'the ping runs once the finished query has settled')
})

// A connect failure publishes its suspicion (via _markUsed in the finally) while the
// adapter call is still gated, so the next query - after the call settles - sees the
// suspicion and pings. This pins the order: suspicion before the slot is released.
test('a connect failure publishes suspicion before the slot is released', async (t) => {
	let now = 0
	t.mock.method(performance, 'now', () => now)
	const calls: string[] = []
	let release!: () => void
	const gate = new Promise<void>((r) => { release = r })
	const adapter = (): IDbAdapter => ({
		versionQuery: () => 'SELECT 1',
		pingQuery: () => 'SELECT 1 AS p',
		execStream: async (query: string, _p: TDbParam[], cb: (e: TDbStreamEvent) => void) => {
			calls.push(query)
			if (query === 'SELECT A') {
				cb({ kind: 'finish', error: { message: 'connection refused', kind: 'connect', code: 'ECONNREFUSED' } })
				await gate
				return
			}
			cb({ kind: 'finish' })
		},
		execTxDynamic: async () => ({ ok: false, error: { message: 'n/a', kind: 'tx' } }),
		close: async () => {},
	})
	const db = new DbConnection({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	;(db as unknown as { _adapter: () => Promise<IDbAdapter> })._adapter = async () => adapter()

	let primaryError: unknown
	let failed = false
	try {
		const rA = await settleWithin(db.exec('SELECT A', []), 'SELECT A to fail as connect while its adapter call stays gated')
		assert.equal(rA.ok, false)
		assert.equal(rA.error?.kind, 'connect')
		// The suspicion is already published even though the adapter call is still gated.
		assert.equal((db as unknown as { _suspect: boolean })._suspect, true, 'the connect failure is published before the slot is released')
	} catch (e) {
		primaryError = e
		failed = true
	} finally {
		// Open the gate even if a check failed, so the gated adapter call settles and its slot is
		// released before the mocks are restored. A cleanup error must not mask the primary.
		release()
		try {
			await flushMicrotasks()
		} catch (cleanupError) {
			if (!failed) throw cleanupError
		}
	}
	if (failed) throw primaryError

	await settleWithin(db.exec('SELECT B', []), 'SELECT B to run with a ping after the failed query has settled')
	assert.deepEqual(calls, ['SELECT A', 'SELECT 1 AS p', 'SELECT B'], 'the query after a settled connect failure pings on the suspect connection')
})

// A query hung in its driver (e.g. cancel on a dead socket) never settles its adapter call
// and would hold its slot forever, disabling the ping on every later query. The orphan
// grace releases the slot after ORPHAN_GRACE_MS (10 s), so liveness keeps working.
test('an orphaned query releases its slot after the grace so liveness is not disabled', async (t) => {
	let now = 0
	t.mock.method(performance, 'now', () => now)
	enableTimers(t, ['setTimeout'])
	const calls: string[] = []
	const adapter = (): IDbAdapter => ({
		versionQuery: () => 'SELECT 1',
		pingQuery: () => 'SELECT 1 AS p',
		execStream: async (query: string, _p: TDbParam[], cb: (e: TDbStreamEvent) => void) => {
			calls.push(query)
			if (query === 'SELECT X') { await new Promise<never>(() => {}) } // hang forever
			if (query === 'SELECT Y') { cb({ kind: 'finish', error: { message: 'n/a', kind: 'query', code: 'QRY' } }); return }
			cb({ kind: 'finish' })
		},
		execTxDynamic: async () => ({ ok: false, error: { message: 'n/a', kind: 'tx' } }),
		close: async () => {},
	})
	const db = new DbConnection({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	;(db as unknown as {	_adapter: () => Promise<IDbAdapter>; _orphanGraceMs: number })._orphanGraceMs = 50
	;(db as unknown as { _adapter: () => Promise<IDbAdapter> })._adapter = async () => adapter()

	const armed50 = observeTimerRegistrations(50)
	const r1P = db.exec('SELECT X', [], { firstDataTimeoutMs: 50 })
	r1P.catch(() => {})
	await waitFor(() => armed50() > 0, 'the first-data deadline timer to be armed')
	t.mock.timers.tick(50) // first-data deadline: the outcome is published while the adapter hangs
	const r1 = await settleWithin(r1P, 'the timeout outcome to be published')
	assert.equal(r1.ok, false)
	assert.equal(r1.error?.kind, 'timeout')

	// The orphan holds its slot through the (shrunk) grace. Just before it the slot is still
	// held (_active > 1 suppresses the ping), so the next query runs blind. It fails as a
	// query (not a success) so the suspicion X's timeout raised survives for the post-grace ping.
	await waitFor(() => armed50() >= 2, 'the orphan grace timer to be armed')
	t.mock.timers.tick(49)
	const r2 = await settleWithin(db.exec('SELECT Y', []), 'SELECT Y to run without a ping while the orphan holds its slot')
	assert.equal(r2.ok, false)
	assert.deepEqual(calls, ['SELECT X', 'SELECT Y'], 'no ping while the orphan still holds its slot')

	// Exactly at the grace the slot is released: the kept suspicion forces the next query to
	// ping before it runs.
	t.mock.timers.tick(1)
	await settleWithin(db.exec('SELECT Z', []), 'SELECT Z to run with a ping once the orphan grace passes')
	assert.deepEqual(calls, ['SELECT X', 'SELECT Y', 'SELECT 1 AS p', 'SELECT Z'], 'an orphaned query must not disable the ping forever')
})

// A probe whose adapter call never settles is released by the orphan grace, and its late
// settle must not release a newer probe's flight slot: the slot is owned per-probe (a
// counter), so P1 settling after its grace cannot silently drop P2's. This is the race
// from round 8 (a shared boolean let an old probe clear the next one's flag). Timers are
// mocked so the grace/deadline boundaries are deterministic - a CI pause must not let P2's
// grace expire before it is observed.
test('a late settle of an orphaned probe cannot release the next probe', async (t) => {
	let now = 0
	t.mock.method(performance, 'now', () => now)
	enableTimers(t, ['setTimeout'])
	const calls: string[] = []
	let resolveP1!: () => void
	// The P1 release barrier is created BEFORE the request is launched, so it can be opened
	// on the error path even if the adapter never reaches the P1 branch.
	const p1Gate = new Promise<void>((r) => { resolveP1 = r })
	let pingCount = 0
	const db = new DbConnection({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	const dbAny = db as unknown as {
		_adapter: () => Promise<IDbAdapter>
		_orphanGraceMs: number
		_livenessTimeoutMs: number
		_probesInFlight: number
	}
	dbAny._livenessTimeoutMs = 20
	dbAny._orphanGraceMs = 60
	dbAny._adapter = async () => ({
		versionQuery: () => 'SELECT 1',
		pingQuery: () => 'SELECT 1 AS p',
		execStream: async (query: string, _p: TDbParam[], cb: (e: TDbStreamEvent) => void) => {
			calls.push(query)
			if (query === 'SELECT 1 AS p') {
				pingCount++
				if (pingCount === 1) { await p1Gate; return } // P1: hangs until released, no finish
				if (pingCount === 2) { await new Promise<never>(() => {}) } // P2: hangs forever
				cb({ kind: 'finish' }) // P3 and later: healthy
				return
			}
			cb({ kind: 'finish' })
		},
		execTxDynamic: async () => ({ ok: false, error: { message: 'n/a', kind: 'tx' } }),
		close: async () => {},
	})

	// P1: the first idle query pings, the ping hangs and times out, condemning the socket.
	// The query is withheld (the teardown is never confirmed until the gate opens), so its
	// grace passes first and the query fails - then the gate opens (P1 settles late).
	const armed20 = observeTimerRegistrations(20)
	const armed60 = observeTimerRegistrations(60)
	let primaryError: unknown
	let failed = false
	try {
		now = 31_000
		const p1 = db.exec('SELECT 1', [])
		p1.catch(() => {})
		await waitFor(() => armed20() > 0, 'the P1 ping deadline timer to be armed')
		t.mock.timers.tick(20) // P1 ping deadline fires, condemning the socket
		await flushMicrotasks()
		assert.equal(dbAny._probesInFlight, 1, 'P1 is in flight until its grace passes')
		await waitFor(() => armed60() > 0, 'the P1 grace timer to be armed')
		t.mock.timers.tick(60) // P1 grace expires: slot released, confirmation bound reached
		const r1 = await settleWithin(p1, 'the P1 query to fail once the confirmation times out')
		assert.equal(r1.ok, false, 'P1 query fails when its teardown is unconfirmed')
		assert.equal(r1.error?.kind, 'connect', 'P1 failure is a connection error')
		assert.equal(dbAny._probesInFlight, 0, 'P1 grace released its flight slot')

		// P2: a second idle query pings again; the ping hangs and times out but stays in flight
		// (its grace has not passed yet).
		now = 70_000
		const p2 = db.exec('SELECT 2', [])
		p2.catch(() => {})
		await waitFor(() => armed20() >= 2, 'the P2 ping deadline timer to be armed')
		t.mock.timers.tick(20) // P2 ping deadline fires, condemning the socket
		await flushMicrotasks()
		assert.equal(dbAny._probesInFlight, 1, 'P2 is in flight')

		// P1 finally settles, late. It must not release P2's slot.
		resolveP1()
		await flushMicrotasks()
		assert.equal(dbAny._probesInFlight, 1, 'P1 late settle must not release P2 flight slot')
	} catch (e) {
		primaryError = e
		failed = true
	} finally {
		// Open P1's barrier unconditionally even if a check above failed, so its adapter call
		// settles (and its per-probe bookkeeping is released) before the mocks are restored.
		// A cleanup error must not mask the primary assertion failure.
		resolveP1()
		try {
			await flushMicrotasks()
		} catch (cleanupError) {
			if (!failed) throw cleanupError
		}
	}
	if (failed) throw primaryError

	// P3 must not start while P2 is still in flight: the next query joins P2's still-pending
	// ping (no third ping), and fails together with P2 once its confirmation times out.
	now = 100_000
	const r3 = db.exec('SELECT 3', [])
	r3.catch(() => {})
	await flushMicrotasks()
	assert.equal(calls.filter((q) => q === 'SELECT 1 AS p').length, 2, 'no third ping while P2 is in flight')

	// Once P2's grace passes, liveness is unblocked and P2's confirmation fails: both P2's own
	// query and the joining SELECT 3 fail, then the next idle query pings again.
	await waitFor(() => armed60() >= 2, 'the P2 grace timer to be armed')
	t.mock.timers.tick(60) // P2 grace expires
	assert.equal(dbAny._probesInFlight, 0, 'P2 grace released its flight slot')
	const rr3 = await settleWithin(r3, 'the joining SELECT 3 to fail with P2')
	assert.equal(rr3.ok, false, 'a query joining an unconfirmed condemnation must fail')
	assert.equal(rr3.error?.kind, 'connect', 'the joining failure is a connection error')
	await flushMicrotasks() // let P2's own query also release its slot before the next ping
	now = 150_000
	await settleWithin(db.exec('SELECT 4', []), 'SELECT 4 to run with a ping once P2 grace passes')
	assert.equal(calls.filter((q) => q === 'SELECT 1 AS p').length, 3, 'P3 starts only after P2 grace')
})

// --- Contract: exactly one public finish, whatever the adapter does -----------------------
// The consumer must see a single terminal finish per execStream call, and a later event or
// settle must never re-answer (change the already-published outcome) or duplicate it. Each
// test drives the same DbConnection through its real execStream path with a fresh adapter.

const pgConn = (): TConnPg => ({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)

function countFinishes(events: TDbStreamEvent[]): number {
	return events.filter((e) => e.kind === 'finish').length
}

function stubAdapter(execStream: IDbAdapter['execStream']): IDbAdapter {
	return {
		versionQuery: () => 'SELECT 1',
		pingQuery: () => 'SELECT 1 AS p',
		execStream,
		execTxDynamic: async () => ({ ok: false, error: { message: 'n/a', kind: 'tx' } }),
		close: async () => {},
	}
}

function quietDb(t: { mock: { method: (o: object, m: string, f: () => number) => unknown } }, execStream: IDbAdapter['execStream']): DbConnection {
	t.mock.method(performance, 'now', () => 0) // never idle -> no liveness ping
	const db = new DbConnection(pgConn())
	;(db as unknown as { _adapter: () => Promise<IDbAdapter> })._adapter = async () => stubAdapter(execStream)
	return db
}

test('a double finish is collapsed into one', async (t) => {
	const db = quietDb(t, async (_q, _p, cb) => { cb({ kind: 'finish' }); cb({ kind: 'finish' }) })
	const events: TDbStreamEvent[] = []
	await db.execStream('SELECT 1', [], (e) => events.push(e))
	assert.equal(countFinishes(events), 1, 'the second finish must be swallowed')
})

test('a non-terminal event after a finish is dropped', async (t) => {
	// Only the finish is terminal: a late rowsAffected after it must not leak into the
	// public stream. An implementation that suppresses only repeated finish would fail here.
	const db = quietDb(t, async (_q, _p, cb) => { cb({ kind: 'finish' }); cb({ kind: 'rowsAffected', count: 99 }) })
	const events: TDbStreamEvent[] = []
	await db.execStream('SELECT 1', [], (e) => events.push(e))
	assert.deepEqual(events.map((e) => e.kind), ['finish'], 'a late rowsAffected after finish must not be published')
})

test('an adapter that resolves without a finish yields exactly one error finish', async (t) => {
	const db = quietDb(t, async () => {}) // resolve, no finish
	const events: TDbStreamEvent[] = []
	await db.execStream('SELECT 1', [], (e) => events.push(e))
	assert.equal(countFinishes(events), 1)
	const fin = events.find((e) => e.kind === 'finish') as { error?: TDbError }
	assert.equal(fin.error?.kind, 'query')
	assert.match(fin.error?.message ?? '', /resolved without emitting/)
})

test('an adapter that rejects without a finish yields exactly one error finish', async (t) => {
	const db = quietDb(t, async () => { throw new Error('boom') })
	const events: TDbStreamEvent[] = []
	await db.execStream('SELECT 1', [], (e) => events.push(e))
	assert.equal(countFinishes(events), 1)
	assert.equal((events[0] as { error: TDbError }).error.kind, 'query')
})

test('a finish followed by a reject keeps the first (successful) outcome', async (t) => {
	let releaseReject!: () => void
	const gate = new Promise<void>((resolve) => { releaseReject = resolve })
	const db = quietDb(t, async (_q, _p, cb) => {
		cb({ kind: 'finish' })
		await gate // hold the adapter so its reject lands only after the finish is checked
		throw new Error('boom after finish')
	})
	const events: TDbStreamEvent[] = []
	let primaryError: unknown
	let failed = false
	try {
		await settleWithin(db.execStream('SELECT 1', [], (e) => events.push(e)), 'the first finish to be published')
		assert.equal(countFinishes(events), 1)
		assert.equal((events[0] as { error?: TDbError }).error, undefined, 'the first finish is the successful outcome')
	} catch (e) {
		primaryError = e
		failed = true
	} finally {
		// Release the adapter's gate even if a check failed, so its pending reject settles
		// before the mocks are restored, and boundedly await the rejection handling (the slot
		// release) on BOTH the success and failure paths. A cleanup error must not mask the
		// primary assertion failure.
		releaseReject()
		try {
			await waitFor(() => (db as unknown as { _active: number })._active === 0, 'the adapter rejection to be handled')
		} catch (cleanupError) {
			if (!failed) throw cleanupError
		}
	}
	if (failed) throw primaryError
	// The adapter's reject was handled (its slot released) without re-answering the already-
	// published finish: there is still exactly one finish.
	assert.equal(countFinishes(events), 1, 'the late reject must not emit a second finish')
})

test('a synchronous throw from the adapter yields exactly one error finish', async (t) => {
	const db = quietDb(t, () => { throw new Error('sync boom') })
	const events: TDbStreamEvent[] = []
	await db.execStream('SELECT 1', [], (e) => events.push(e))
	assert.equal(countFinishes(events), 1)
	assert.equal((events[0] as { error: TDbError }).error.kind, 'query')
})

test('a consumer callback that throws on finish still yields a single finish', async (t) => {
	const db = quietDb(t, async (_q, _p, cb) => { cb({ kind: 'finish' }) })
	const events: TDbStreamEvent[] = []
	await db.execStream('SELECT 1', [], (e) => { events.push(e); throw new Error('consumer bug') })
	assert.equal(countFinishes(events), 1)
})

test('a late finish after a timeout does not re-answer the timeout outcome', async (t) => {
	let lateFinish!: () => void
	// The release barrier is created BEFORE the request is launched, so the adapter can be
	// released on the error path even if the timeout check itself regresses.
	const gate = new Promise<void>((resolve) => { lateFinish = resolve })
	const db = quietDb(t, async (_q, _p, cb) => {
		await gate // hold the adapter; it emits its finish only once released, after the timeout
		cb({ kind: 'finish' })
	})
	const events: TDbStreamEvent[] = []
	let primaryError: unknown
	let failed = false
	try {
		await settleWithin(db.execStream('SELECT X', [], (e) => events.push(e), { firstDataTimeoutMs: 50 }), 'the query to time out on the first-data deadline')
		assert.equal(countFinishes(events), 1)
		assert.equal((events[0] as { error: TDbError }).error.kind, 'timeout')
	} catch (e) {
		primaryError = e
		failed = true
	} finally {
		// Open the adapter's barrier even if the timeout check failed, and boundedly await the
		// late finish handling (the slot release) before the mocks are restored. A cleanup
		// error must not mask the primary assertion failure.
		lateFinish()
		try {
			await waitFor(() => (db as unknown as { _active: number })._active === 0, 'the adapter late finish to be handled')
		} catch (cleanupError) {
			if (!failed) throw cleanupError
		}
	}
	if (failed) throw primaryError
	// The adapter emitted its finish after the timeout already won: it must be swallowed,
	// not published as a second finish.
	assert.equal(countFinishes(events), 1, 'the late finish must be swallowed, not published twice')
})

// A throw from liveness (before the inner try) must end the call as exactly one finish,
// never a bare rejection and never a duplicate - the surrounding catch shares the same
// settled guard as every other terminal path.
test('a throw from liveness ends the call as exactly one finish', async (t) => {
	t.mock.method(performance, 'now', () => 0)
	const db = new DbConnection(pgConn())
	;(db as unknown as { _adapter: () => Promise<IDbAdapter> })._adapter = async () => stubAdapter(async (_q, _p, cb) => cb({ kind: 'finish' }))
	;(db as unknown as { _ensureLiveness: () => Promise<void> })._ensureLiveness = async () => { throw new Error('liveness boom') }
	const events: TDbStreamEvent[] = []
	await db.execStream('SELECT 1', [], (e) => events.push(e))
	assert.equal(countFinishes(events), 1)
	assert.equal((events[0] as { error: TDbError }).error.kind, 'query')
})

// A cleanup error in the inner finally AFTER the finish is published must not re-answer it:
// _markUsed is wrapped so its throw is contained, the published outcome stands, and the
// structural slot guarantee still fires - a follow-up call gets the slot back.
test('a cleanup error after a published finish does not re-answer it', async (t) => {
	let now = 0
	t.mock.method(performance, 'now', () => now)
	const calls: string[] = []
	const db = new DbConnection(pgConn())
	;(db as unknown as { _adapter: () => Promise<IDbAdapter> })._adapter = async () => stubAdapter(async (q: string, _p, cb) => {
		calls.push(q)
		cb({ kind: 'finish' })
	})
	// _markUsed runs in the inner finally after the finish was published; make it throw to
	// prove the throw is contained and does not break the slot guarantee below it. Count the
	// invocation so the test proves the substituted method actually ran, not merely that the
	// finish stayed published regardless.
	let markUsedCalls = 0
	;(db as unknown as { _markUsed: () => void })._markUsed = () => { markUsedCalls += 1; throw new Error('cleanup boom') }
	const events: TDbStreamEvent[] = []
	await db.execStream('SELECT 1', [], (e) => events.push(e))
	assert.equal(countFinishes(events), 1)
	assert.equal(markUsedCalls, 1, 'the substituted _markUsed must be invoked (and throw) on the first call')
	assert.equal((events[0] as { error?: TDbError }).error, undefined, 'the published success must stand')
	// The thrown cleanup must not leak the reserved slot: a leaked slot (_active never
	// returning to 0) suppresses the liveness ping on the follow-up call. Advance the idle
	// clock past the threshold so the follow-up MUST ping, and prove it does.
	now = 31_000
	const events2: TDbStreamEvent[] = []
	await db.execStream('SELECT 2', [], (e) => events2.push(e))
	assert.equal(countFinishes(events2), 1)
	assert.deepEqual(calls, ['SELECT 1', 'SELECT 1 AS p', 'SELECT 2'], 'the ping fires before the second query, proving the slot was released')
})

// The try/catch around _markUsed must not only contain the throw but also let the orphan
// grace below it still arm: with a hung adapter call and a throwing _markUsed, the slot is
// released by the grace and the next query pings, exactly as when _markUsed does not throw.
// Without the wrap the throw skips outcomePublished/releaseSlot/grace, the slot leaks (_active
// never returns to 0), and the NEXT query still reaches the adapter but its liveness ping is
// blocked by the _active > 1 guard - so the observed regression is a missing ping (the
// expected array below), not a hang.
test('a throwing _markUsed does not break the orphan grace (H1 regression)', { timeout: 5000 }, async (t) => {
	let now = 0
	t.mock.method(performance, 'now', () => now)
	enableTimers(t, ['setTimeout'])
	const calls: string[] = []
	const adapter = (): IDbAdapter => ({
		versionQuery: () => 'SELECT 1',
		pingQuery: () => 'SELECT 1 AS p',
		execStream: async (query: string, _p: TDbParam[], cb: (e: TDbStreamEvent) => void) => {
			calls.push(query)
			if (query === 'SELECT X') { await new Promise<never>(() => {}) } // hang forever
			cb({ kind: 'finish' })
		},
		execTxDynamic: async () => ({ ok: false, error: { message: 'n/a', kind: 'tx' } }),
		close: async () => {},
	})
	const db = new DbConnection({ kind: 'pg', host: '127.0.0.1', database: 'x', user: 'u', password: 'p' } as TConnPg)
	;(db as unknown as { _orphanGraceMs: number })._orphanGraceMs = 50
	;(db as unknown as {	_markUsed: () => void })._markUsed = () => { throw new Error('cleanup boom') }
	;(db as unknown as { _adapter: () => Promise<IDbAdapter> })._adapter = async () => adapter()

	const armed50 = observeTimerRegistrations(50)
	const r1P = db.exec('SELECT X', [], { firstDataTimeoutMs: 50 })
	r1P.catch(() => {})
	await waitFor(() => armed50() > 0, 'the first-data deadline timer to be armed')
	t.mock.timers.tick(50) // first-data deadline: the outcome is published while the adapter hangs
	const r1 = await settleWithin(r1P, 'the timeout outcome to be published')
	assert.equal(r1.ok, false)
	assert.equal(r1.error?.kind, 'timeout')

	// The thrown _markUsed must not have aborted the orphan grace. Just before the grace the
	// orphan still holds its slot (_active > 1 suppresses the ping), so the next query runs
	// blind - even with the idle clock already past the threshold.
	now = 60_000
	await waitFor(() => armed50() >= 2, 'the orphan grace timer to be armed')
	t.mock.timers.tick(49)
	await settleWithin(db.exec('SELECT Y', []), 'SELECT Y to run without a ping while the orphan holds its slot')
	assert.deepEqual(calls, ['SELECT X', 'SELECT Y'], 'no ping while the orphan still holds its slot')

	// Exactly at the grace the slot is released. The substituted _markUsed never updated the
	// idle clock nor raised suspicion, so the stale _lastUseAt makes the idle clock fire the
	// ping the grace just unblocked.
	t.mock.timers.tick(1)
	await settleWithin(db.exec('SELECT Z', []), 'SELECT Z to run with a ping once the orphan grace passes')
	assert.deepEqual(calls, ['SELECT X', 'SELECT Y', 'SELECT 1 AS p', 'SELECT Z'], 'the orphan grace must still fire despite the throwing _markUsed')
})

// A hostile thrown value whose getters throw must still leave exactly one finish via the
// surrounding catch's fallback, never a rejection with zero finish. Both message and stack
// are made throwing so the test exercises the guard whichever property toDbError reads
// first: the access counter only asserts that at least one throwing getter was reached (the
// fallback path), never the property-read order inside helpers.ts.
test('a throwing value from liveness still yields exactly one finish (H2 fallback)', { timeout: 5000 }, async (t) => {
	t.mock.method(performance, 'now', () => 0)
	const db = new DbConnection(pgConn())
	;(db as unknown as { _adapter: () => Promise<IDbAdapter> })._adapter = async () => stubAdapter(async (_q, _p, cb) => cb({ kind: 'finish' }))
	let hits = 0
	// Built without the Error constructor so the throwing getters are own properties from
	// the start (no defineProperty over an engine-created property), and instanceof Error
	// still holds through the prototype chain.
	const boom = Object.create(Error.prototype, {
		message: { get() { hits++; throw new Error('getter boom') } },
		stack: { get() { hits++; throw new Error('getter boom') } },
	})
	;(db as unknown as { _ensureLiveness: () => Promise<void> })._ensureLiveness = async () => { throw boom }
	const events: TDbStreamEvent[] = []
	await db.execStream('SELECT 1', [], (e) => events.push(e))
	assert.equal(events.length, 1)
	assert.equal(countFinishes(events), 1)
	assert.ok(hits > 0, 'the fallback must be reached via at least one throwing getter')
	assert.equal((events[0] as { error: TDbError }).error.kind, 'query')
	assert.equal((events[0] as { error: TDbError }).error.message, 'unknown error')
})

// review29 #1: a COMMIT_ROLLED_BACK that reaches the facade as a promise rejection (the
// adapter rejects its execStream instead of emitting a finish) must keep its code after
// onCommitting() - the same code that already survives the finish path. Remapping it to
// COMMIT_ABORTED would tell a retry loop the outcome is ambiguous when the server actually
// rolled the transaction back.
test('a rejected COMMIT_ROLLED_BACK stays COMMIT_ROLLED_BACK after onCommitting', async () => {
	const db = new DbConnection(pgConn())
	;(db as unknown as { _adapter: () => Promise<IDbAdapter> })._adapter = async () => ({
		versionQuery: () => 'SELECT 1',
		pingQuery: () => 'SELECT 1 AS p',
		execStream: async (_q: string, _p: TDbParam[], _cb: (e: TDbStreamEvent) => void, _signal?: AbortSignal, onCommitting?: () => void) => {
			onCommitting?.()
			throw { message: 'rolled back', kind: 'tx', code: 'COMMIT_ROLLED_BACK' }
		},
		execTxDynamic: async () => ({ ok: false, error: { message: 'n/a', kind: 'tx' } }),
		close: async () => {},
	})
	const events: TDbStreamEvent[] = []
	await db.execStream('COMMIT', [], (e) => events.push(e))
	assert.equal(countFinishes(events), 1)
	const finish = events[events.length - 1] as { kind: 'finish'; error?: TDbError }
	assert.ok(finish.error, 'the rejection must surface as a finish error')
	assert.equal(finish.error.code, 'COMMIT_ROLLED_BACK')
	assert.notEqual(finish.error.code, 'COMMIT_ABORTED')
})

// review29 #2: an explicit ping() is itself a probe, so it must not start a fresh auto-probe
// first. The auto-probe is bounded by the fixed liveness deadline, not the caller's
// firstDataTimeoutMs, so an idle connection's ping() would otherwise fire two ping queries
// (one unbounded auto-probe, then the caller's bounded ping). Only the explicit ping runs.
test('an explicit ping does not start a fresh auto-probe', async (t) => {
	let now = 0
	t.mock.method(performance, 'now', () => now)
	const calls: string[] = []
	const db = new DbConnection(pgConn())
	;(db as unknown as { _adapter: () => Promise<IDbAdapter> })._adapter = async () => makeFakeAdapter(calls)
	await db.exec('SELECT 1', [])
	assert.deepEqual(calls, ['SELECT 1'], 'a fresh connection must not be pinged')
	now = 60_000 // beyond LIVENESS_IDLE_THRESHOLD_MS (30s): an auto-probe would now fire
	const r = await db.ping()
	assert.equal(r.ok, true, r.ok ? '' : r.error.message)
	assert.equal(calls.filter((q) => q === 'SELECT 1 AS p').length, 1, 'only the explicit ping, no auto-probe')
})

// scan-20261206-0001 #2: an explicit ping() that joins a shared auto-probe must be bounded
// by its own firstDataTimeoutMs, not by the shared probe's full liveness deadline plus its
// condemnation confirmation. A 100ms ping issued while the auto-probe is still in flight
// (and would take deadline+grace to condemn) must time out after its own 100ms budget and
// leave the shared probe running for the other waiter - the probe is not cancelled for the
// ping's sake.
test('an explicit ping bounded by its own budget does not wait out a shared auto-probe', async (t) => {
	let now = 0
	t.mock.method(performance, 'now', () => now)
	enableTimers(t, ['setTimeout'])
	let pingQueries = 0
	const db = new DbConnection(pgConn())
	const dbAny = db as unknown as {
		_adapter: () => Promise<IDbAdapter>
		_livenessTimeoutMs: number
		_orphanGraceMs: number
		_probesInFlight: number
	}
	// The shared auto-probe hangs forever: its own liveness deadline (1s) and condemnation
	// confirmation (1s) are far beyond the ping's 100ms budget, so ONLY the budget can
	// release the ping - never the probe's own completion.
	dbAny._livenessTimeoutMs = 1_000
	dbAny._orphanGraceMs = 1_000
	dbAny._adapter = async () => ({
		versionQuery: () => 'SELECT 1',
		pingQuery: () => 'SELECT 1 AS p',
		execStream: async (query: string, _p: TDbParam[], cb: (e: TDbStreamEvent) => void) => {
			if (query === 'SELECT 1 AS p') {
				pingQueries++
				if (pingQueries === 1) { await new Promise<never>(() => {}) } // the shared probe hangs
				cb({ kind: 'finish' }) // the explicit ping's own query (never reached here)
				return
			}
			cb({ kind: 'finish' })
		},
		execTxDynamic: async () => ({ ok: false, error: { message: 'n/a', kind: 'tx' } }),
		close: async () => {},
	})

	// Forge an idle connection so the first real query starts a shared auto-probe.
	now = 31_000
	const execP = db.exec('SELECT 2', [])
	execP.catch(() => {})
	await waitFor(() => pingQueries === 1, 'the shared auto-probe to be in flight')
	assert.equal(dbAny._probesInFlight, 1, 'the shared probe occupies its flight slot')

	// An explicit ping with a 100ms first-phase budget joins the in-flight probe. It must be
	// cut off by its own budget, not wait out the probe's 1s deadline + 1s confirmation.
	const armed100 = observeTimerRegistrations(100)
	const pingP = db.ping({ firstDataTimeoutMs: 100 })
	await waitFor(() => armed100() > 0, 'the ping budget timer to be armed')
	now += 100 // the mocked clock now reflects the elapsed wait before the budget fires
	t.mock.timers.tick(100) // the budget expires: the ping lets go of the shared probe
	const r = await settleWithin(pingP, 'the ping to settle once its budget expires')
	assert.equal(r.ok, false, 'a ping whose budget was fully consumed by the shared probe must fail')
	assert.equal(r.error?.kind, 'timeout', 'the failure is the ping\'s own first-data timeout')
	assert.equal(r.error?.code, 'TIMEOUT')
	assert.equal(dbAny._probesInFlight, 1, 'the shared probe must still be running for the other waiter')
	assert.equal(pingQueries, 1, 'the ping must not run its own query once its budget is exhausted')
})

// scan-20261206-0003 #3 (regression of scan-0016 #3): _ensureLiveness() used to return
// `true` both when the shared probe finished and when the wait-budget timer fired. Node
// truncates a fractional timer delay, so the timer can win the race while the measured
// elapsed time is still below the budget; the explicit ping then debited a still-positive
// remainder and sent its query without waiting for the shared probe's possible condemnation.
// A budget win must be a distinct outcome that fails the ping as TIMEOUT without sending the
// query. The mocked clock is NOT advanced before tick(100), which models exactly that
// truncation: the timer fires while performance.now() still reads the pre-wait value, so the
// debited remainder stays positive and only the distinct outcome can catch it.
test('an explicit ping whose budget timer wins the race fails as TIMEOUT without sending its query', async (t) => {
	let now = 0
	t.mock.method(performance, 'now', () => now)
	enableTimers(t, ['setTimeout'])
	let pingQueries = 0
	const db = new DbConnection(pgConn())
	const dbAny = db as unknown as {
		_adapter: () => Promise<IDbAdapter>
		_livenessTimeoutMs: number
		_orphanGraceMs: number
		_probesInFlight: number
	}
	// The shared auto-probe hangs forever: its own liveness deadline (1s) and condemnation
	// confirmation (1s) are far beyond the ping's 100ms budget, so ONLY the budget can
	// release the ping - never the probe's own completion.
	dbAny._livenessTimeoutMs = 1_000
	dbAny._orphanGraceMs = 1_000
	dbAny._adapter = async () => ({
		versionQuery: () => 'SELECT 1',
		pingQuery: () => 'SELECT 1 AS p',
		execStream: async (query: string, _p: TDbParam[], cb: (e: TDbStreamEvent) => void) => {
			if (query === 'SELECT 1 AS p') {
				pingQueries++
				if (pingQueries === 1) { await new Promise<never>(() => {}) } // the shared probe hangs
				cb({ kind: 'finish' }) // the explicit ping's own query (must never be reached)
				return
			}
			cb({ kind: 'finish' })
		},
		execTxDynamic: async () => ({ ok: false, error: { message: 'n/a', kind: 'tx' } }),
		close: async () => {},
	})

	// Forge an idle connection so the first real query starts a shared auto-probe.
	now = 31_000
	const execP = db.exec('SELECT 2', [])
	execP.catch(() => {})
	await waitFor(() => pingQueries === 1, 'the shared auto-probe to be in flight')
	assert.equal(dbAny._probesInFlight, 1, 'the shared probe occupies its flight slot')

	// An explicit ping with a 100ms first-phase budget joins the in-flight probe. The budget
	// timer is ticked WITHOUT advancing the mocked clock: performance.now() still reads the
	// pre-wait value, so the old code's recomputed remainder stays positive and it sends the
	// ping's own query instead of failing.
	const armed100 = observeTimerRegistrations(100)
	const pingP = db.ping({ firstDataTimeoutMs: 100 })
	await waitFor(() => armed100() > 0, 'the ping budget timer to be armed')
	t.mock.timers.tick(100) // the budget expires before the probe finishes
	const r = await settleWithin(pingP, 'the ping to settle once its budget expires')
	assert.equal(r.ok, false, 'a ping whose budget timer won the race must fail')
	assert.equal(r.error?.kind, 'timeout', 'the failure is the ping\'s own first-data timeout')
	assert.equal(r.error?.code, 'TIMEOUT')
	assert.equal(dbAny._probesInFlight, 1, 'the shared probe must still be running for the other waiter')
	assert.equal(pingQueries, 1, 'the ping must not run its own query once its budget expired')
})

// scan-20261206-0007 #3: a ping() that lets go of the shared probe because its own wait budget
// expired ('timed-out') used to run _markUsed, flagging the connection suspect and bumping the
// suspicion epoch. The budget timeout only means the ping did NOT wait out the shared probe -
// not that the connection failed - so the connection state must stay untouched: the shared
// probe's own outcome (here a healthy answer) must still be able to clear a suspicion a real
// failure raised earlier, and the next query must not run an extra ping.
test('a ping that times out on its own budget does not mark the connection suspect', async (t) => {
	let now = 0
	t.mock.method(performance, 'now', () => now)
	enableTimers(t, ['setTimeout'])
	const calls: string[] = []
	let pingQueries = 0
	let releaseProbe!: () => void
	const probeGate = new Promise<void>((r) => { releaseProbe = r })
	const db = new DbConnection(pgConn())
	const dbAny = db as unknown as {
		_adapter: () => Promise<IDbAdapter>
		_livenessTimeoutMs: number
		_orphanGraceMs: number
		_probesInFlight: number
		_suspect: boolean
		_suspectEpoch: number
	}
	dbAny._livenessTimeoutMs = 1_000
	dbAny._orphanGraceMs = 1_000
	dbAny._adapter = async () => ({
		versionQuery: () => 'SELECT 1',
		pingQuery: () => 'SELECT 1 AS p',
		execStream: async (query: string, _p: TDbParam[], cb: (e: TDbStreamEvent) => void) => {
			calls.push(query)
			if (query === 'SELECT 0') { cb({ kind: 'finish', error: { message: 'dead socket', kind: 'timeout', code: 'TIMEOUT' } }); return }
			if (query === 'SELECT 2') { cb({ kind: 'finish', error: { message: 'n/a', kind: 'query', code: 'QRY' } }); return }
			if (query === 'SELECT 1 AS p') {
				pingQueries++
				if (pingQueries === 1) { await probeGate; cb({ kind: 'finish' }); return } // shared probe: healthy once released
				cb({ kind: 'finish' }); return // an extra ping (the bug) answers at once so the assertion fails fast
			}
			cb({ kind: 'finish' })
		},
		execTxDynamic: async () => ({ ok: false, error: { message: 'n/a', kind: 'tx' } }),
		close: async () => {},
	})

	// Forge a real suspicion: a query that fails as a connection failure flags the connection
	// suspect and bumps the epoch once.
	now = 5_000
	const r0 = await settleWithin(db.exec('SELECT 0', []), 'the connection-failure query to settle')
	assert.equal(r0.ok, false)
	assert.equal(dbAny._suspect, true, 'a connection failure flags the connection suspect')
	const epochBefore = dbAny._suspectEpoch

	// The suspicion makes the next query start a shared probe, which is gated (in flight).
	now = 31_000
	const execP = db.exec('SELECT 2', [])
	execP.catch(() => {})
	await waitFor(() => pingQueries === 1, 'the shared probe to be in flight')
	assert.equal(dbAny._probesInFlight, 1, 'the shared probe occupies its flight slot')

	// An explicit ping with a 100ms budget joins the in-flight probe and lets go when its own
	// budget expires, before the shared probe finishes.
	const armed100 = observeTimerRegistrations(100)
	const pingP = db.ping({ firstDataTimeoutMs: 100 })
	pingP.catch(() => {})
	await waitFor(() => armed100() > 0, 'the ping budget timer to be armed')
	now += 100
	t.mock.timers.tick(100) // the budget expires before the shared probe finishes
	const r = await settleWithin(pingP, 'the ping to settle once its budget expires')
	assert.equal(r.ok, false)
	assert.equal(r.error?.kind, 'timeout')
	const epochAfterPing = dbAny._suspectEpoch

	// Release the shared probe: it answers healthy.
	releaseProbe()
	const rExec = await settleWithin(execP, 'the query that started the probe to settle')
	assert.equal(rExec.ok, false) // a plain query error: it must not itself clear the suspicion

	// The healthy probe cleared the suspicion the earlier failure raised; the query that
	// started the probe failed as a plain query error (which leaves suspicion alone), so the
	// next query must run straight away - no extra ping.
	now = 32_000
	const r3 = await settleWithin(db.exec('SELECT 3', []), 'SELECT 3 to run without an extra ping')
	assert.equal(r3.ok, true)

	// The budget timeout must NOT have bumped the epoch: had it done so, the healthy probe
	// above could not have cleared the suspicion and the next query would have pinged again.
	assert.equal(epochAfterPing, epochBefore, 'a budget timeout must not bump the suspicion epoch')
	assert.equal(dbAny._suspect, false, 'the healthy probe clears the suspicion left by the failure')
	assert.equal(calls.filter((q) => q === 'SELECT 1 AS p').length, 1, 'no extra ping once the healthy probe cleared the suspicion')
	assert.deepEqual(calls, ['SELECT 0', 'SELECT 1 AS p', 'SELECT 2', 'SELECT 3'])
})

// scan-20261206-0001 #2 (companion): when the shared auto-probe the ping is joining settles
// healthy before the ping's budget expires, the ping proceeds to run its own query with the
// time left over - it must not stay stuck on a probe that already finished, and must not be
// failed by the budget it did not exhaust.
test('an explicit ping runs its own query when the shared auto-probe finishes in time', async (t) => {
	let now = 0
	t.mock.method(performance, 'now', () => now)
	enableTimers(t, ['setTimeout'])
	let pingQueries = 0
	let resolveProbe!: () => void
	const probeGate = new Promise<void>((r) => { resolveProbe = r })
	const db = new DbConnection(pgConn())
	const dbAny = db as unknown as {
		_adapter: () => Promise<IDbAdapter>
		_livenessTimeoutMs: number
		_orphanGraceMs: number
	}
	dbAny._livenessTimeoutMs = 1_000
	dbAny._orphanGraceMs = 1_000
	dbAny._adapter = async () => ({
		versionQuery: () => 'SELECT 1',
		pingQuery: () => 'SELECT 1 AS p',
		execStream: async (query: string, _p: TDbParam[], cb: (e: TDbStreamEvent) => void) => {
			if (query === 'SELECT 1 AS p') {
				pingQueries++
				if (pingQueries === 1) { await probeGate; cb({ kind: 'finish' }); return } // shared probe, healthy once released
				cb({ kind: 'finish' }) // the explicit ping's own query
				return
			}
			cb({ kind: 'finish' })
		},
		execTxDynamic: async () => ({ ok: false, error: { message: 'n/a', kind: 'tx' } }),
		close: async () => {},
	})

	now = 31_000
	const execP = db.exec('SELECT 2', [])
	execP.catch(() => {})
	await waitFor(() => pingQueries === 1, 'the shared auto-probe to be in flight')

	const armed1000 = observeTimerRegistrations(1_000)
	const pingP = db.ping({ firstDataTimeoutMs: 1_000 })
	await waitFor(() => armed1000() > 0, 'the ping budget timer to be armed')
	resolveProbe() // the shared probe settles healthy BEFORE the ping's 1s budget expires
	const r = await settleWithin(pingP, 'the ping to run its own query once the probe finishes')
	assert.equal(r.ok, true, r.ok ? '' : r.error.message)
	assert.equal(pingQueries, 2, 'the ping runs its own query after the shared probe, no second auto-probe')
})

// scan-20261206-0002 #3 (regression of scan-0015 #2): an explicit ping() with NO shared probe
// in flight used to debit its first-data budget by the rounded-up elapsed time of the
// _ensureLiveness() call even though nothing was awaited. Any positive measurement rounds up
// to >= 1ms, so a 1ms ping() returned TIMEOUT without ever sending its query. The budget must
// be debited only when the ping actually joined a foreign probe.
test('an explicit ping with a 1ms budget is not eaten by a phantom probe wait', async (t) => {
	const calls: string[] = []
	const db = new DbConnection(pgConn())
	;(db as unknown as { _adapter: () => Promise<IDbAdapter> })._adapter = async () => makeFakeAdapter(calls)
	// Advance performance.now by a sub-millisecond amount per call: the no-join path's elapsed
	// time is positive but below 1ms, which the old Math.ceil rounded up to exactly 1ms - the
	// whole budget. With no shared probe in flight the ping must simply run its own query.
	let perfCalls = 0
	t.mock.method(performance, 'now', () => perfCalls++ * 0.5)
	const r = await settleWithin(db.ping({ firstDataTimeoutMs: 1 }), 'the ping to run its own query')
	assert.equal(r.ok, true, r.ok ? '' : r.error.message)
	assert.deepEqual(calls, ['SELECT 1 AS p'], 'the ping query must be sent, not skipped')
})

// scan-20261205-0011 #1: the liveness auto-probe toggle (startProbe) must not be a public
// parameter of execStream - a caller could otherwise disable the ping for an arbitrary
// statement. The public method keeps exactly (query, params, callback, options?); the probe
// flag lives on the private _execStream and only ping() passes false.
test('execStream keeps a 4-parameter public signature', () => {
	const db = new DbConnection(unknown)
	assert.equal(db.execStream.length, 4, 'execStream must expose exactly (query, params, callback, options?)')
})

// scan-20261205-0011 #2: an external abort landing while the adapter is inside COMMIT must be
// classified as COMMIT_ABORTED (ambiguous outcome), not a plain ABORTED a retry loop would
// double-apply. The classification lives in the signal handler; finishEarly no longer
// re-classifies by kind, so an already-classified error survives unchanged.
test('an external abort during COMMIT reports COMMIT_ABORTED', async (t) => {
	t.mock.method(performance, 'now', () => 0) // never idle -> no liveness ping
	const controller = new AbortController()
	const db = new DbConnection(pgConn())
	;(db as unknown as { _adapter: () => Promise<IDbAdapter> })._adapter = async () => ({
		versionQuery: () => 'SELECT 1',
		pingQuery: () => 'SELECT 1 AS p',
		execStream: async (_q: string, _p: TDbParam[], _cb: (e: TDbStreamEvent) => void, _signal?: AbortSignal, onCommitting?: () => void) => {
			onCommitting?.() // the adapter is now inside COMMIT
			controller.abort() // the caller cancels mid-COMMIT
			return new Promise<void>(() => {}) // the adapter never settles on its own
		},
		execTxDynamic: async () => ({ ok: false, error: { message: 'n/a', kind: 'tx' } }),
		close: async () => {},
	})
	const events: TDbStreamEvent[] = []
	await db.execStream('SELECT 1', [], (e) => events.push(e), { signal: controller.signal })
	const finish = events.find((e) => e.kind === 'finish') as { kind: 'finish'; error: TDbError } | undefined
	assert.ok(finish, 'the stream must end with a finish event')
	assert.equal(finish.error.kind, 'aborted')
	assert.equal(finish.error.code, 'COMMIT_ABORTED', 'an abort inside COMMIT is ambiguous, never a plain ABORTED')
})

// scan-20261205-0012 #1: a ping answered with a CONNECTION failure must abort the probe's
// signal so the adapter tears the socket down before the waiting query proceeds - otherwise
// the query that follows would grab exactly the half-open socket the probe just caught. The
// abort reason wraps the original error (StreamAbort) so the adapter's abortError() keeps the
// failure kind instead of relabelling it as a plain external abort.
test('a connection-failure ping aborts the probe signal', async (t) => {
	let now = 0
	t.mock.method(performance, 'now', () => now)
	const calls: string[] = []
	let probeSignal: AbortSignal | undefined
	const db = new DbConnection(pgConn())
	;(db as unknown as { _adapter: () => Promise<IDbAdapter> })._adapter = async () => ({
		versionQuery: () => 'SELECT 1',
		pingQuery: () => 'SELECT 1 AS p',
		execStream: async (query: string, _p: TDbParam[], cb: (e: TDbStreamEvent) => void, signal?: AbortSignal) => {
			calls.push(query)
			if (query === 'SELECT 1 AS p') {
				probeSignal = signal
				cb({ kind: 'finish', error: { message: 'dead socket', kind: 'connect', code: 'ECONNRESET' } })
				return
			}
			cb({ kind: 'finish' })
		},
		execTxDynamic: async () => ({ ok: false, error: { message: 'n/a', kind: 'tx' } }),
		close: async () => {},
	})
	now = 31_000
	const r = await db.exec('SELECT 2', [])
	assert.equal(r.ok, true, r.ok ? '' : r.error.message)
	assert.deepEqual(calls, ['SELECT 1 AS p', 'SELECT 2'])
	assert.ok(probeSignal, 'the ping must pass its signal to the adapter')
	assert.equal(probeSignal?.aborted, true, 'a connection-failure ping must abort the probe signal')
	assert.ok(probeSignal?.reason instanceof StreamAbort, 'the abort reason must wrap the failure, not a bare throw')
	assert.equal((probeSignal?.reason as StreamAbort).error.kind, 'connect')
})

// scan-20261205-0012 #1 (counterpart): a plain SQL error is NOT a connection failure - the
// server answered, so the socket is healthy and must not be condemned. Only the timeout path
// and a genuine connection failure abort the probe.
test('a plain SQL error ping does not abort the probe signal', async (t) => {
	let now = 0
	t.mock.method(performance, 'now', () => now)
	const calls: string[] = []
	let probeSignal: AbortSignal | undefined
	const db = new DbConnection(pgConn())
	;(db as unknown as { _adapter: () => Promise<IDbAdapter> })._adapter = async () => ({
		versionQuery: () => 'SELECT 1',
		pingQuery: () => 'SELECT 1 AS p',
		execStream: async (query: string, _p: TDbParam[], cb: (e: TDbStreamEvent) => void, signal?: AbortSignal) => {
			calls.push(query)
			if (query === 'SELECT 1 AS p') {
				probeSignal = signal
				cb({ kind: 'finish', error: { message: 'permission denied', kind: 'query', code: '42501' } })
				return
			}
			cb({ kind: 'finish' })
		},
		execTxDynamic: async () => ({ ok: false, error: { message: 'n/a', kind: 'tx' } }),
		close: async () => {},
	})
	now = 31_000
	const r = await db.exec('SELECT 2', [])
	assert.equal(r.ok, true, r.ok ? '' : r.error.message)
	assert.deepEqual(calls, ['SELECT 1 AS p', 'SELECT 2'])
	assert.ok(probeSignal, 'the ping must pass its signal to the adapter')
	assert.equal(probeSignal?.aborted, false, 'a plain SQL error is not a connection failure, so the socket must not be condemned')
})

// scan-20261205-0012 #2: a value in the positional slot that is neither a number nor a
// settings object (a JSON string like "5000") used to read options?.timeoutMs === undefined
// and start the transaction with no deadline. It must be rejected as a TypeError before any
// driver is loaded.
test('execTxDynamic rejects a malformed options shape before loading a driver', async () => {
	const db = new DbConnection(unknown)
	let factoryRan = false
	;(db as unknown as { _adapter: () => Promise<IDbAdapter> })._adapter = async () => {
		factoryRan = true
		throw new Error('the adapter must not be loaded for a malformed options shape')
	}
	await assert.rejects(db.execTxDynamic(async () => {}, '5000' as unknown as number), typeErrorWith(/options must be a number/))
	await assert.rejects(db.execTxDynamic(async () => {}, true as unknown as number), typeErrorWith(/options must be a number/))
	await assert.rejects(db.execTxDynamic(async () => {}, null as unknown as number), typeErrorWith(/options must be a number/))
	await assert.rejects(db.execTxDynamic(async () => {}, [] as unknown as number), typeErrorWith(/options must be a number/))
	assert.equal(factoryRan, false, 'the malformed options must fail before the adapter is loaded')
})

// scan-20261205-0012 #4: dbTitle() used to append :1433 to a named instance (host\instance),
// misreporting the endpoint - the instance's port is resolved via SQL Browser and may differ.
// A named instance is printed verbatim (no port); a plain host keeps the host:port format.
test('dbTitle prints a named mssql instance without a port', () => {
	assert.equal(
		dbTitle({ kind: 'mssql', server: 'dbsrv\\SQLEXPRESS', auth: { kind: 'mssql', user: 'u', password: 'p' } }),
		'dbsrv\\SQLEXPRESS [default]',
	)
	assert.equal(
		dbTitle({ kind: 'mssql', server: 'dbsrv', auth: { kind: 'mssql', user: 'u', password: 'p' } }),
		'dbsrv:1433 [default]',
	)
	assert.equal(
		dbTitle({ kind: 'mssql', server: 'dbsrv', port: 1499, auth: { kind: 'mssql', user: 'u', password: 'p' } }),
		'dbsrv:1499 [default]',
	)
})

// scan-20261205-0013 #2: version() used to run the fallback query for ANY kind:'query'
// failure, but a connection loss reported under kind 'query' (FB_CONN_LOST / CONNECTION_LOST)
// is a dead socket, not a permission problem: the fallback would fail the same way, so the
// original failure must be returned untouched and the fallback must not run.
test('version does not fall back on a query-kind connection loss', async (t) => {
	const db = new DbConnection({ kind: 'ora', host: '127.0.0.1', service: 'x', user: 'u', password: 'p' } as TConnOra)
	for (const code of ['FB_CONN_LOST', 'CONNECTION_LOST'] as const) {
		const originalError: TDbError = { message: 'connection lost', kind: 'query', code }
		const exec = t.mock.method(db, 'exec', async () => ({ ok: false, error: originalError }) as TResult<TDbRes[], TDbError>)
		const v = await db.version()
		assert.equal(v.ok, false)
		assert.deepEqual(v.error, originalError, `${code} must be returned untouched`)
		assert.equal(exec.mock.callCount(), 1, `the fallback must not run on ${code}`)
		exec.mock.restore()
	}
})

// scan-20261205-0013 #2 (counterpart): a connection loss under kind 'query' must flag the
// connection suspect through the SAME predicate the auto-probe uses - a dead socket surfaced
// as a query failure is not a plain SQL error, so the next query re-probes instead of
// reusing it.
test('a query-kind connection loss flags the connection suspect', async (t) => {
	let now = 0
	t.mock.method(performance, 'now', () => now)
	const calls: string[] = []
	const db = new DbConnection(pgConn())
	;(db as unknown as { _adapter: () => Promise<IDbAdapter> })._adapter = async () => ({
		versionQuery: () => 'SELECT 1',
		pingQuery: () => 'SELECT 1 AS p',
		execStream: async (query: string, _p: TDbParam[], cb: (e: TDbStreamEvent) => void) => {
			calls.push(query)
			if (query === 'SELECT A') {
				cb({ kind: 'finish', error: { message: 'pg: connection lost', kind: 'query', code: 'CONNECTION_LOST' } })
				return
			}
			cb({ kind: 'finish' })
		},
		execTxDynamic: async () => ({ ok: false, error: { message: 'n/a', kind: 'tx' } }),
		close: async () => {},
	})
	const rA = await db.exec('SELECT A', [])
	assert.equal(rA.ok, false)
	assert.equal(rA.error?.kind, 'query', 'the failure surfaces with its own query kind')
	assert.equal((db as unknown as { _suspect: boolean })._suspect, true, 'a query-kind connection loss flags the connection suspect')

	// The next query must re-probe the suspect connection instead of reusing the dead socket.
	now = 31_000
	const rB = await db.exec('SELECT B', [])
	assert.equal(rB.ok, true)
	assert.deepEqual(calls, ['SELECT A', 'SELECT 1 AS p', 'SELECT B'], 'the next query pings before reusing the suspect connection')
})

// scan-20261205-0013 #3: a rowsAffected event landing after a SELECT result (which has a
// non-empty schema and no counter) belongs to a following DML statement, not to the SELECT.
// The schema boundary must split them into two results instead of misattributing the count
// to the SELECT and dropping the separate DML result.
test('exec() separates a rowsAffected after a SELECT result into its own result', async (t) => {
	const db = new DbConnection(unknown)
	t.mock.method(db, 'execStream', async (_q: string, _p: TDbParam[], cb: (e: TDbStreamEvent) => void) => {
		cb({ kind: 'schema', schema: [{ name: 'id', kind: 'int' }] })
		cb({ kind: 'row', row: { id: 1 } })
		cb({ kind: 'rowsAffected', count: 3 })
		cb({ kind: 'finish' })
	})
	const r = await db.exec('SELECT 1; UPDATE t SET x = 1', [])
	assert.equal(r.ok, true)
	if (!r.ok) return
	assert.equal(r.result.length, 2, 'the SELECT result and the DML count must be two separate results')
	assert.deepEqual(r.result[0]!.schema, [{ name: 'id', kind: 'int' }])
	assert.deepEqual(r.result[0]!.rows, [{ id: 1 }])
	assert.equal(r.result[0]!.rowsAffected, undefined, 'the SELECT result must not carry the DML count')
	assert.deepEqual(r.result[1]!.schema, [])
	assert.deepEqual(r.result[1]!.rows, [])
	assert.equal(r.result[1]!.rowsAffected, 3, 'the DML count lands on its own result')
})

// scan-20261205-0013 #4: the external-abort handler used to read signal.reason BEFORE
// calling finishEarly(), so a hostile reason getter that throws stopped the cancellation
// from reaching the adapter and left the call with no finish (an unhandled exception). The
// reason must be read once under guard, so the internal signal still fires and the call
// still ends as aborted.
test('an external abort with a throwing reason getter still cancels the stream', { timeout: 5_000 }, async () => {
	const controller = new AbortController()
	Object.defineProperty(controller.signal, 'reason', {
		get() { throw new Error('hostile reason getter') },
		configurable: true,
	})
	let internalFired = false
	let release!: () => void
	const gate = new Promise<void>((r) => { release = r })
	const db = new DbConnection(pgConn())
	;(db as unknown as { _adapter: () => Promise<IDbAdapter> })._adapter = async () => ({
		versionQuery: () => 'SELECT 1',
		pingQuery: () => 'SELECT 1 AS p',
		execStream: async (_q: string, _p: TDbParam[], cb: (e: TDbStreamEvent) => void, signal?: AbortSignal) => {
			signal?.addEventListener('abort', () => { internalFired = true }, { once: true })
			await gate
			cb({ kind: 'finish' })
		},
		execTxDynamic: async () => ({ ok: false, error: { message: 'n/a', kind: 'tx' } }),
		close: async () => {},
	})
	const p = db.exec('SELECT 1', [], { signal: controller.signal })
	p.catch(() => {})
	let r: TResult<TDbRes[], TDbError> | undefined
	try {
		await flushMicrotasks() // the adapter starts and subscribes to the internal signal
		controller.abort(new Error('cancelled by caller'))
		r = await settleWithin(p, 'the aborted call to settle')
		assert.equal(r.ok, false)
		assert.equal(r.error?.kind, 'aborted', 'the call ends as aborted, not as an unhandled exception')
		assert.equal(internalFired, true, 'the internal signal must still fire despite the throwing reason getter')
	} finally {
		release() // let the gated adapter call settle so its slot and orphan grace are cleaned up
		await flushMicrotasks()
	}
})
