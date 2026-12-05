import { test } from 'node:test'
import assert from 'node:assert/strict'
import oracledb from 'oracledb'
import { OraAdapter } from '../src/db/adapters/ora'
import type { TConnOra } from '../src/db/connection'
import type { TDbStreamEvent } from '../src/db/types'

// Regression guards for review2 2.1: the pool was created with `this._pool = await
// createPool(...)`, so two concurrent calls both saw an empty _pool and built two pools,
// one of which leaked forever. The pool is now cached as a promise, and close() waits
// for an in-flight createPool instead of leaving the eventual pool behind.

const conn: TConnOra = {
	kind: 'ora',
	host: '127.0.0.1',
	port: 1521,
	service: 'x',
	user: 'u',
	password: 'p',
}

const fakeConn = {
	execute: async () => ({}),
	close: async () => {},
	break: async () => {},
	commit: async () => {},
}

// Bounds a wait for a launched operation so a regression that never settles (a gate left
// unopened, a deadlocked acquire) fails the test quickly instead of hanging the suite.
function withTimeout<T>(p: Promise<T>, ms: number, label: string): Promise<T> {
	return new Promise<T>((resolve, reject) => {
		const timer = setTimeout(() => reject(new Error(`${label} timed out after ${ms}ms`)), ms)
		p.then(
			(v) => { clearTimeout(timer); resolve(v) },
			(e) => { clearTimeout(timer); reject(e) },
		)
	})
}

test('concurrent queries share one pool (createPool is called once)', async (t) => {
	let releasePool!: () => void
	const poolGate = new Promise<void>((resolve) => { releasePool = resolve })
	let createPoolCalls = 0
	let getConnectionCalls = 0
	let bothAcquiring!: () => void
	const bothAcquiringP = new Promise<void>((resolve) => { bothAcquiring = resolve })
	// The readiness signal (bothAcquiringP) is separate from the barrier that holds the
	// two acquires open: a single promise used for both would let the second call's own
	// signal open the barrier the first call is still blocked on, so the test could never
	// observe both acquires parked at the barrier (which is the regression it guards).
	let releaseAcquire!: () => void
	const acquireBarrier = new Promise<void>((resolve) => { releaseAcquire = resolve })
	const fakePool = {
		getConnection: async () => {
			getConnectionCalls += 1
			if (getConnectionCalls === 2) bothAcquiring()
			await acquireBarrier
			return fakeConn
		},
		close: async () => {},
	}
	t.mock.method(oracledb, 'createPool', () => {
		createPoolCalls += 1
		return poolGate.then(() => fakePool)
	})

	const adapter = new OraAdapter(conn)
	// pool() is private; reach it through the runtime so the test can observe each call
	// entering the pool-getting path. The second call must arrive while createPool is
	// still in flight (seeing the cached in-flight promise), not just acquire in parallel
	// afterwards. Entry may be a microtask late (a benign refactor), so wait for BOTH
	// entries under a bound instead of asserting synchronous entry; holding getConnection
	// until both have arrived means a sequential execution deadlocks and fails fast.
	const target = adapter as unknown as { pool(): Promise<unknown> }
	const realPool = target.pool.bind(adapter)
	let poolCalls = 0
	let bothEntered!: () => void
	const bothEnteredP = new Promise<void>((resolve) => { bothEntered = resolve })
	target.pool = () => {
		poolCalls += 1
		if (poolCalls === 2) bothEntered()
		return realPool()
	}
	const finishes = new Map<string, number>()
	const failed = new Map<string, string>()
	const track = (key: string) => (e: TDbStreamEvent) => {
		if (e.kind === 'finish') {
			finishes.set(key, (finishes.get(key) ?? 0) + 1)
			if (e.error) failed.set(key, e.error.message)
		}
	}
	const p1 = adapter.execStream('UPDATE t SET x = 1', [], track('x1'))
	const p2 = adapter.execStream('UPDATE t SET x = 2', [], track('x2'))
	// Attach a handler the moment each call is launched: the two may settle (or reject)
	// before the bounded waits below run, and a rejection with no handler attached yet would
	// surface as an unhandledRejection. Record both outcomes so the final check can assert
	// them instead of re-awaiting bare promises that might reject early.
	const outcomes = new Map<string, { ok: boolean; err?: unknown }>()
	p1.then(
		() => { outcomes.set('x1', { ok: true }) },
		(err: unknown) => { outcomes.set('x1', { ok: false, err }) },
	)
	p2.then(
		() => { outcomes.set('x2', { ok: true }) },
		(err: unknown) => { outcomes.set('x2', { ok: false, err }) },
	)
	// reviewN #93: the failure fact is a boolean, not `caught: unknown` with an undefined
	// sentinel — `throw undefined` is a legal (if pathological) rejection value and would
	// otherwise be indistinguishable from "no error", silently skipping the rethrow.
	let caught = false
	let caughtErr: unknown = null
	try {
		await withTimeout(bothEnteredP, 5000, 'both calls to enter the pool-getting path')
		// Open the pool-creation barrier so both calls proceed to getConnection. The
		// getConnection barrier is STILL closed: both must arrive (concurrently) and
		// signal bothAcquiringP before the test unblocks them — a sequential execution
		// would park the first acquire forever and time out here, which is exactly the
		// regression this test promises to catch.
		releasePool()
		await withTimeout(bothAcquiringP, 5000, 'both queries to reach getConnection concurrently')
	} catch (err) {
		caught = true
		caughtErr = err
	} finally {
		// Force-open both gates and bounded-wait the launched calls on every path
		// (including a failed/timed-out wait above), so no acquire is left blocked while
		// node:test restores the mocks. allSettled (not all) waits for BOTH: all() would
		// reject at the first failure and leave the second operation in flight. A cleanup
		// timeout is secondary to the primary failure.
		releasePool()
		releaseAcquire()
		await withTimeout(Promise.allSettled([p1, p2]), 5000, 'concurrent queries cleanup').catch(() => {})
	}
	if (caught) throw caughtErr
	await withTimeout(Promise.all([p1, p2]), 5000, 'concurrent queries')

	assert.equal(createPoolCalls, 1, 'both requests must share a single pool')
	assert.equal(getConnectionCalls, 2, 'both requests must acquire from the same pool')
	assert.deepEqual(Object.fromEntries(finishes), { x1: 1, x2: 1 })
	assert.equal(failed.size, 0, `finishes must be successful, got errors: ${[...failed].join(', ')}`)
	assert.equal(outcomes.get('x1')?.ok, true, `x1 must not reject: ${String(outcomes.get('x1')?.err)}`)
	assert.equal(outcomes.get('x2')?.ok, true, `x2 must not reject: ${String(outcomes.get('x2')?.err)}`)
})

test('close() during pool creation closes the eventual pool', async (t) => {
	let release!: () => void
	const gate = new Promise<void>((resolve) => { release = resolve })
	let createPoolCalls = 0
	let createPoolEntered!: () => void
	const createPoolEnteredP = new Promise<void>((resolve) => { createPoolEntered = resolve })
	let closed = 0
	let closeResolved = false
	const fakePool = { getConnection: async () => fakeConn, close: async () => { closed += 1 } }
	t.mock.method(oracledb, 'createPool', () => {
		createPoolCalls += 1
		createPoolEntered()
		return gate.then(() => fakePool)
	})

	const adapter = new OraAdapter(conn)
	const p = adapter.execStream('UPDATE t SET x = 1', [], () => {})
	// Attach a handler the moment the call is launched: the wait below (createPool start +
	// a setImmediate) gives p a window to reject before any handler is attached, which would
	// surface as an unhandledRejection. Record the outcome for the final check.
	let pOutcome: { ok: boolean; err?: unknown } | undefined
	p.then(
		() => { pOutcome = { ok: true } },
		(err: unknown) => { pOutcome = { ok: false, err } },
	)
	// Wait for createPool to actually start (not necessarily synchronously) before
	// close(), so close() genuinely races an in-flight createPool rather than a
	// not-yet-started one (which close() would skip and later leak).
	let closing: Promise<void> | undefined
	let closeOutcome: { ok: boolean; err?: unknown } | undefined
	// reviewN #93: boolean failure flag, not an undefined sentinel (see the first test).
	// If close() ever threw synchronously, `closing` would stay undefined and the
	// `if (closing !== undefined)` guard below prevents passing that uninitialized value
	// to withTimeout(), which would substitute the real cause with a TypeError.
	let caught = false
	let caughtErr: unknown = null
	try {
		await withTimeout(createPoolEnteredP, 5000, 'createPool to start during execStream')
		closing = adapter.close().then(() => { closeResolved = true })
		// Attach a rejection handler the moment closing is created: it stays pending on
		// the in-flight createPool (the gate is still closed), and the setImmediate +
		// waits below give it a window to reject before any handler is attached — which
		// would surface as an unhandledRejection. Record the outcome for the final check.
		closing.then(
			() => { closeOutcome = { ok: true } },
			(err: unknown) => { closeOutcome = { ok: false, err } },
		)
		// Let the promise handlers run while the gate is still closed: the check below must
		// be false because close() is genuinely pending on the in-flight createPool, not
		// because the .then() callback has not run yet in this same synchronous stack.
		await new Promise((resolve) => setImmediate(resolve))
		assert.equal(closeResolved, false, 'close() must wait for the in-flight createPool')
	} catch (err) {
		caught = true
		caughtErr = err
	} finally {
		// Open the barrier on every path: otherwise the launched execStream/close() would
		// hang forever on an unopened gate.
		release()
	}
	// Wait for ALL launched operations under a single bound on BOTH paths: waiting for p
	// then closing sequentially would let a rejection/timeout of p abort the test before
	// close() was awaited, leaving it in flight while node:test restores the mocks. On the
	// primary-failure path the same single allSettled is used (closing stays undefined only
	// when close() threw synchronously), and a cleanup timeout never replaces the original
	// error: it is swallowed so caughtErr is still rethrown. allSettled waits for both; each
	// outcome is asserted separately below.
	const ops: Promise<unknown>[] = [p]
	if (closing !== undefined) ops.push(closing)
	if (caught) {
		await withTimeout(Promise.allSettled(ops), 5000, 'execStream and close() during pool creation').catch(() => {})
		throw caughtErr
	}
	await withTimeout(Promise.allSettled(ops), 5000, 'execStream and close() during pool creation')

	assert.equal(createPoolCalls, 1, 'a single pool must be created')
	assert.equal(closeResolved, true, 'close() must settle once the pool is issued')
	assert.equal(closed, 1, 'the pool created after close() began must still be closed')
	assert.equal(pOutcome?.ok, true, `execStream must not reject: ${String(pOutcome?.err)}`)
	assert.equal(closeOutcome?.ok, true, `close() must not reject: ${String(closeOutcome?.err)}`)
})
