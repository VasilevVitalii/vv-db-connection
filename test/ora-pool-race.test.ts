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
	// Both requests have synchronously reached the pool promise; only now let createPool
	// resolve, and hold getConnection until BOTH have arrived, so a sequential execution
	// would deadlock (and fail) instead of passing.
	releasePool()
	await bothAcquiringP
	await Promise.all([p1, p2])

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
	assert.equal(createPoolCalls, 1, 'pool creation must have started before close()')
	const closing = adapter.close().then(() => { closeResolved = true })
	// While the gate is closed the pool does not exist yet, so close() must stay pending.
	assert.equal(closeResolved, false, 'close() must wait for the in-flight createPool')
	release()
	await p
	await closing

	assert.equal(closeResolved, true, 'close() must settle once the pool is issued')
	assert.equal(closed, 1, 'the pool created after close() began must still be closed')
})
