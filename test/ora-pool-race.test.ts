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
	const fakePool = {
		getConnection: async () => {
			getConnectionCalls += 1
			if (getConnectionCalls === 2) bothAcquiring()
			await bothAcquiringP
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
	// afterwards.
	const target = adapter as unknown as { pool(): Promise<unknown> }
	const realPool = target.pool.bind(adapter)
	let poolCalls = 0
	target.pool = () => {
		poolCalls += 1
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
	// Both calls must have entered the pool-getting path synchronously, while createPool
	// is still pending: only then is the race where a second caller sees the in-flight
	// pool promise actually exercised. Hold getConnection until BOTH have arrived, so a
	// sequential execution would deadlock (and fail) instead of passing. The gate is
	// opened in finally so a failed assertion still lets the launched calls settle, and
	// their outcome is awaited under a separate bound so a deadlock fails fast.
	try {
		assert.equal(poolCalls, 2, 'both calls must enter the pool-getting path before createPool resolves')
	} finally {
		releasePool()
	}
	await withTimeout(Promise.all([p1, p2]), 5000, 'concurrent queries')

	assert.equal(createPoolCalls, 1, 'both requests must share a single pool')
	assert.equal(getConnectionCalls, 2, 'both requests must acquire from the same pool')
	assert.deepEqual(Object.fromEntries(finishes), { x1: 1, x2: 1 })
	assert.equal(failed.size, 0, `finishes must be successful, got errors: ${[...failed].join(', ')}`)
})

test('close() during pool creation closes the eventual pool', async (t) => {
	let release!: () => void
	const gate = new Promise<void>((resolve) => { release = resolve })
	let createPoolCalls = 0
	let closed = 0
	let closeResolved = false
	const fakePool = { getConnection: async () => fakeConn, close: async () => { closed += 1 } }
	t.mock.method(oracledb, 'createPool', () => {
		createPoolCalls += 1
		return gate.then(() => fakePool)
	})

	const adapter = new OraAdapter(conn)
	const p = adapter.execStream('UPDATE t SET x = 1', [], () => {})
	// execStream has synchronously started pool creation; close() must now be in flight.
	let closing!: Promise<void>
	try {
		assert.equal(createPoolCalls, 1, 'pool creation must have started before close()')
		closing = adapter.close().then(() => { closeResolved = true })
		// Let the promise handlers run while the gate is still closed: the check below must
		// be false because close() is genuinely pending on the in-flight createPool, not
		// because the .then() callback has not run yet in this same synchronous stack.
		await new Promise((resolve) => setImmediate(resolve))
		assert.equal(closeResolved, false, 'close() must wait for the in-flight createPool')
	} finally {
		// Open the barrier even when an assertion above failed: otherwise the launched
		// execStream and close() would hang forever on an unopened gate.
		release()
	}
	// Wait for the launched operations under a separate bound so a regression that
	// deadlocks (createPool never issued) fails fast instead of hanging the suite.
	await withTimeout(p, 5000, 'execStream during pool creation')
	await withTimeout(closing, 5000, 'close() during pool creation')

	assert.equal(closeResolved, true, 'close() must settle once the pool is issued')
	assert.equal(closed, 1, 'the pool created after close() began must still be closed')
})
