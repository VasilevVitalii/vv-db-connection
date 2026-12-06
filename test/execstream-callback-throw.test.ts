import { test } from 'node:test'
import assert from 'node:assert/strict'
import sql from 'mssql'
import { DbConnection } from '../src/index'
import { MssqlAdapter } from '../src/db/adapters/mssql'
import type { TConnMssql } from '../src/db/connection'
import type { TDbStreamEvent } from '../src/db/types'

// Regression guard for review2 1.5: the consumer's callback runs synchronously inside
// the driver's own event handlers (mssql request.on('row'), pg q.on('row'), ora
// stream.on('data'), fb sequentially). A throw from it must become the error of the
// final finish (plus an abort), never propagate into the driver's EventEmitter, where it
// would crash the process as an uncaughtException or corrupt the driver's state.
const conn: TConnMssql = {
	kind: 'mssql',
	server: '127.0.0.1',
	auth: { kind: 'mssql', user: 'u', password: 'p' },
}

class FakeRequest {
	stream = false
	private handlers = new Map<string, Array<(...args: any[]) => void>>()
	private thrown: Error[] = []
	constructor(private readonly onCancel?: () => void) {}
	input(_name: string, _value: unknown): void {}
	on(event: string, cb: (...args: any[]) => void): void {
		// The driver's request is an EventEmitter: a repeated on() ADDS a handler rather than
		// replacing the previous one. Store an array per event so every subscription runs and
		// a second on('row') cannot silently drop the first handler's outcome.
		const list = this.handlers.get(event) ?? []
		list.push(cb)
		this.handlers.set(event, list)
	}
	cancel(): void { this.onCancel?.() }
	query(_q: string): void {
		// Emit a row and then finish synchronously, exactly as tedious does inside its
		// own event handlers. Every handler registered for an event runs (the driver calls
		// all of them, not just the last), and each handler's throw is captured separately
		// so one throwing handler cannot stop the others from running.
		for (const rowHandler of this.handlers.get('row') ?? []) {
			try {
				rowHandler({ id: 1 })
			} catch (err) {
				this.thrown.push(err as Error)
			}
		}
		for (const doneHandler of this.handlers.get('done') ?? []) {
			try {
				doneHandler()
			} catch (err) {
				this.thrown.push(err as Error)
			}
		}
	}
	batch(_q: string): void { this.query(_q) }
	
	// Expose the thrown errors for testing
	getThrown(): Error[] {
		return this.thrown
	}
}

// reviewN #90: awaiting execStream() directly would hang the run forever if the guard it
// checks regresses (a missed resolve() after the finish-callback throw). Bound every wait
// so a hang fails fast with a diagnostic instead of stalling the suite.
function withTimeout<T>(p: Promise<T>, ms: number, label: string): Promise<T> {
	let timer: ReturnType<typeof setTimeout> | undefined
	return new Promise<T>((resolve, reject) => {
		timer = setTimeout(() => reject(new Error(`${label} timed out after ${ms}ms`)), ms)
		p.then(
			(v) => { clearTimeout(timer); resolve(v) },
			(e) => { clearTimeout(timer); reject(e) },
		)
	})
}

test('a throw from the row callback becomes a finish error, not an uncaughtException', async (t) => {
	let canceled = 0
	let fakeRequest!: FakeRequest
	t.mock.method(sql.ConnectionPool.prototype, 'connect', function (this: sql.ConnectionPool) {
		return Promise.resolve(this)
	})
	t.mock.method(sql.ConnectionPool.prototype, 'request', function () {
		fakeRequest = new FakeRequest(() => { canceled += 1 })
		return fakeRequest as unknown as sql.Request
	})

	const db = new DbConnection(conn)
	const events: TDbStreamEvent[] = []
	await withTimeout(db.execStream('SELECT 1', [], (event) => {
		if (event.kind === 'row') throw new Error('consumer boom')
		events.push(event)
	}), 5_000, 'execStream (row throw)')

	const finishes = events.filter((e): e is Extract<TDbStreamEvent, { kind: 'finish' }> => e.kind === 'finish')
	assert.equal(finishes.length, 1, 'exactly one finish must be delivered after the throw')
	assert.equal(finishes[0]?.error?.message, 'consumer boom')
	assert.equal(finishes[0]?.error?.kind, 'query')
	assert.equal(canceled, 1, 'the abort must cancel the in-flight request')

	// The consumer's throw must be contained before it reaches the driver's event
	// handler: the fake request records any exception thrown out of a handler, and none
	// may have escaped.
	assert.equal(fakeRequest.getThrown().length, 0, 'no exception may escape a request handler into the driver')
})

test('a throw from the finish callback itself is dropped, not re-thrown', async (t) => {
	let fakeRequest!: FakeRequest
	t.mock.method(sql.ConnectionPool.prototype, 'connect', function (this: sql.ConnectionPool) {
		return Promise.resolve(this)
	})
	t.mock.method(sql.ConnectionPool.prototype, 'request', function () {
		fakeRequest = new FakeRequest()
		return fakeRequest as unknown as sql.Request
	})

	const db = new DbConnection(conn)
	let finishCalls = 0
	await withTimeout(db.execStream('SELECT 1', [], (event) => {
		if (event.kind === 'finish') {
			finishCalls += 1
			throw new Error('always throws')
		}
	}), 5_000, 'execStream (finish throw)')
	assert.equal(finishCalls, 1, 'the finish callback must run exactly once')
	// Reaching here is the assertion: the throw must not reject execStream nor propagate
	// into the driver. The fake request records any exception thrown out of a handler —
	// the finish-callback throw must be swallowed at the boundary, so none may have
	// escaped into the driver's done handler.
	assert.equal(fakeRequest.getThrown().length, 0, 'no exception may escape the finish callback into the driver')
})

// review12 §2.2: DbConnection contains the finish-callback throw, but a direct
// IDbAdapter consumer has no outer layer - the adapter's own settle() must swallow it so
// resolve() still runs (otherwise execStream hangs forever).
test('a throw from the finish callback on a direct adapter still resolves execStream', async (t) => {
	let fakeRequest!: FakeRequest
	t.mock.method(sql.ConnectionPool.prototype, 'connect', function (this: sql.ConnectionPool) {
		return Promise.resolve(this)
	})
	t.mock.method(sql.ConnectionPool.prototype, 'request', function () {
		fakeRequest = new FakeRequest()
		return fakeRequest as unknown as sql.Request
	})

	const adapter = new MssqlAdapter(conn)
	let finishCalls = 0
	await withTimeout(adapter.execStream('SELECT 1', [], (event) => {
		if (event.kind === 'finish') {
			finishCalls += 1
			throw new Error('finish boom')
		}
	}), 5_000, 'execStream (direct adapter finish throw)')
	assert.equal(finishCalls, 1, 'the finish callback must run exactly once')
	// Reaching here is the assertion: the throw must not reject execStream nor skip the
	// adapter's resolve() (which would hang the call forever). The fake request records
	// any exception thrown out of a handler — the adapter's settle() must swallow it, so
	// none may have escaped into the driver's done handler.
	assert.equal(fakeRequest.getThrown().length, 0, 'no exception may escape the finish callback into the driver')
})
