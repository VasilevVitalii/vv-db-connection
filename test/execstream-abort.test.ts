import { test } from 'node:test'
import type { TestContext } from 'node:test'
import assert from 'node:assert/strict'
import sql from 'mssql'
import { MssqlAdapter } from '../src/db/adapters/mssql'
import type { TConnMssql } from '../src/db/connection'
import type { TDbStreamEvent } from '../src/db/types'

// Regression guard for review2 1.2: on abort, execStream must tear the borrowed
// connection down hard (destroy the socket), not just send an ATTN via request.cancel()
// and wait for a server response that may never come — the tarn slot would be stranded.
const conn: TConnMssql = {
	kind: 'mssql',
	server: '127.0.0.1',
	auth: { kind: 'mssql', user: 'u', password: 'p' },
}

class FakeRequest {
	stream = false
	_currentRequest?: { connection: { close(): void } }
	private readonly handlers = new Map<string, Array<(...args: any[]) => void>>()
	constructor(
		private readonly onClose: () => void,
		private readonly onCancel: () => void,
		private readonly onQuery?: () => void,
		// Which terminal event(s) the destroyed socket emits. The real driver emits
		// 'error' then 'done', but either alone - or none at all - must still settle the
		// aborted call with exactly one finish: a handler that re-settles after the abort's
		// done guard would otherwise double-fire, and one that waits for a socket event
		// before publishing finish would never settle the 'none' variant.
		private readonly terminal: 'error' | 'done' | 'both' | 'none' = 'both',
	) {}
	input(_name: string, _value: unknown): void {}
	on(event: string, cb: (...args: any[]) => void): void {
		const list = this.handlers.get(event) ?? []
		list.push(cb)
		this.handlers.set(event, list)
	}
	private emit(event: string, ...args: any[]): void {
		const list = this.handlers.get(event) ?? []
		// A real EventEmitter (and the driver's request) throws when 'error' is emitted with
		// no listener; silently dropping it would let a hard-close scenario pass even after the
		// adapter removed its 'error' handler — the exact regression these tests guard against.
		if (list.length === 0 && event === 'error') throw args[0] instanceof Error ? args[0] : new Error(String(args[0]))
		for (const cb of list) cb(...args)
	}
	cancel(): void { this.onCancel() }
	query(_q: string): void {
		// The real driver destroys the socket synchronously inside conn.close(), which
		// emits 'error' then 'done' on the request. Reproduce each variant so a handler
		// that re-settles after the abort's `done = true` guard would be caught as a
		// second finish (or a query error replacing 'aborted').
		this._currentRequest = {
			connection: {
				close: () => {
					this.onClose()
					if (this.terminal === 'error' || this.terminal === 'both') this.emit('error', new Error('socket destroyed'))
					if (this.terminal === 'done' || this.terminal === 'both') this.emit('done')
				},
			},
		}
		this.onQuery?.()
	}
	batch(_q: string): void { this.query(_q) }
}

// The stream must end with exactly one finish carrying the abort error — not silence,
// not a query error, not a success.
function assertAbortedFinish(events: TDbStreamEvent[]): void {
	const finishes = events.filter((e): e is Extract<TDbStreamEvent, { kind: 'finish' }> => e.kind === 'finish')
	assert.equal(finishes.length, 1, 'exactly one finish event must be delivered')
	assert.equal(finishes[0]?.error?.kind, 'aborted', 'the finish must report the abort, not success or a query error')
}

// Bound the two unbounded waits of every scenario: query() being reached and the
// aborted run settling. If query() never starts, or the abort handler never completes,
// the test must fail with a clear message instead of hanging the suite.
async function within(p: Promise<unknown>, ms: number, what: string): Promise<void> {
	let timer: ReturnType<typeof setTimeout> | undefined
	try {
		await Promise.race([
			p,
			new Promise<never>((_, reject) => {
				timer = setTimeout(() => reject(new Error(`timed out waiting for ${what}`)), ms)
			}),
		])
	} finally {
		if (timer) clearTimeout(timer)
	}
}

// Flush the pending microtasks (and one macrotask) so a late connect() resolution — which
// settles through a microtask chain — has fully run before the post-release assertions.
// setImmediate is not mocked in these tests (unlike the timer mocks in withtx).
async function flushAsync(): Promise<void> {
	await new Promise<void>((resolve) => setImmediate(resolve))
}

// Wait for a barrier (query()/connect() being reached) while observing the launched run.
// The run's rejection must be subscribed the moment it is launched, not only when the
// settle wait below runs: a run that rejects before query()/connect() is reached would
// otherwise surface as an unhandledRejection, and the barrier wait would report a
// misleading timeout instead of the real error. Racing the barrier against the run's
// rejection fails this wait with the run's own reason.
async function awaitReached(barrier: Promise<void>, run: Promise<unknown>, ms: number, what: string): Promise<void> {
	await within(
		new Promise<void>((resolve, reject) => {
			barrier.then(() => resolve(), (err: unknown) => reject(err))
			run.then(
				() => {},
				(err: unknown) => { reject(err) },
			)
		}),
		ms,
		what,
	)
}

test('execStream tears the borrowed connection down hard on abort', async (t) => {
	let closed = 0
	let canceled = 0
	let request!: FakeRequest
	let queryReached!: () => void
	const queryReachedP = new Promise<void>((resolve) => { queryReached = resolve })

	t.mock.method(sql.ConnectionPool.prototype, 'connect', function (this: sql.ConnectionPool) {
		return Promise.resolve(this)
	})
	t.mock.method(sql.ConnectionPool.prototype, 'request', function () {
		request = new FakeRequest(() => { closed += 1 }, () => { canceled += 1 }, queryReached)
		return request as unknown as sql.Request
	})

	const adapter = new MssqlAdapter(conn)
	const controller = new AbortController()
	const events: TDbStreamEvent[] = []
	const run = adapter.execStream('SELECT 1', [], (e) => { events.push(e) }, controller.signal)

	// The adapter has sent the query and borrowed the connection (_currentRequest is
	// set); only now fire the abort, so the test fails if query() is ever deferred. The
	// run's rejection is observed from launch (see awaitReached), so an early rejection
	// surfaces here as its own error, not an unhandledRejection or a barrier timeout.
	await awaitReached(queryReachedP, run, 5_000, 'the query to be reached')
	controller.abort()
	await within(run, 5_000, 'the aborted run to settle')

	assert.equal(closed, 1, 'socket must be destroyed')
	assert.equal(canceled, 0, 'graceful ATTN cancel must not be used')
	assertAbortedFinish(events)
})

test('execStream reports a single aborted finish when abort fires before connect() completes', async (t) => {
	let closed = 0
	let canceled = 0
	let requests = 0
	let connectReached!: () => void
	let releaseConnect!: () => void
	const connectReachedP = new Promise<void>((resolve) => { connectReached = resolve })
	const connectGate = new Promise<void>((resolve) => { releaseConnect = resolve })

	t.mock.method(sql.ConnectionPool.prototype, 'connect', function (this: sql.ConnectionPool) {
		connectReached()
		// Hold the connect open so the abort fires while the caller is still waiting to
		// acquire the connection - the race the old scenario only faked by leaving
		// _currentRequest empty after query() had already run.
		return connectGate.then(() => this)
	})
	t.mock.method(sql.ConnectionPool.prototype, 'request', function () {
		requests += 1
		return new FakeRequest(() => { closed += 1 }, () => { canceled += 1 }) as unknown as sql.Request
	})

	const adapter = new MssqlAdapter(conn)
	const controller = new AbortController()
	const events: TDbStreamEvent[] = []
	const run = adapter.execStream('SELECT 1', [], (e) => { events.push(e) }, controller.signal)

	let bodyFailed = false
	let bodyErr: unknown = null
	try {
		// connect() has been entered; abort while it is still pending, so the caller must
		// let go of the acquire without waiting for it to finish. The run's rejection is
		// observed from launch (see awaitReached).
		await awaitReached(connectReachedP, run, 5_000, 'connect() to be reached')
		controller.abort()
		await within(run, 5_000, 'the aborted run to settle while connect() is still pending')

		// The call has settled while connect() was still pending: exactly one aborted finish
		// must already be published and no request may have been created yet. Asserting this
		// BEFORE releasing the gate proves the settle did not wait on the late connect.
		assertAbortedFinish(events)
		assert.equal(requests, 0, 'no request must be created before the acquire completes')
	} catch (err) {
		bodyFailed = true
		bodyErr = err
	} finally {
		// Release the gate on every path: if the settle wait or a pre-release assertion
		// fails, the late connect must not stay blocked while node:test restores the mocks.
		// A cleanup failure is secondary to the primary error (or becomes the error if the
		// body passed). Bounded so a late connect that never processes fails fast.
		releaseConnect()
		try {
			await within(flushAsync(), 5_000, 'the late connect to be processed')
		} catch (err) {
			if (!bodyFailed) { bodyFailed = true; bodyErr = err }
		}
	}
	if (bodyFailed) throw bodyErr

	// The gate was released in the finally above and the late connect was processed under
	// a bound: a late connect resolution must not double-settle the stream nor create a
	// request for a call that already ended as aborted. The zero cancel()/close() counters
	// alone would not catch a request that was created but whose teardown had not run yet.
	assert.equal(requests, 0, 'a late connect must not create a request for an already-aborted call')
	assert.equal(canceled, 0, 'no request was ever created, so cancel() must not be called')
	assert.equal(closed, 0, 'no connection was borrowed to destroy')
	assertAbortedFinish(events)
})

// The hard-close must yield exactly one 'aborted' finish whether the destroyed socket
// emits only 'error', only 'done', both, or nothing at all: the abort handler fixes the
// outcome before tearing the connection down, so whichever driver event arrives (or is
// missing) cannot double-settle the stream or leave it open. Each variant runs its own
// scenario rather than sharing one mock that always emits 'error' then 'done'.
async function runHardCloseAbort(t: TestContext, terminal: 'error' | 'done' | 'none'): Promise<void> {
	let closed = 0
	let canceled = 0
	let request!: FakeRequest
	let queryReached!: () => void
	const queryReachedP = new Promise<void>((resolve) => { queryReached = resolve })

	t.mock.method(sql.ConnectionPool.prototype, 'connect', function (this: sql.ConnectionPool) {
		return Promise.resolve(this)
	})
	t.mock.method(sql.ConnectionPool.prototype, 'request', function () {
		request = new FakeRequest(() => { closed += 1 }, () => { canceled += 1 }, queryReached, terminal)
		return request as unknown as sql.Request
	})

	const adapter = new MssqlAdapter(conn)
	const controller = new AbortController()
	const events: TDbStreamEvent[] = []
	const run = adapter.execStream('SELECT 1', [], (e) => { events.push(e) }, controller.signal)

	await awaitReached(queryReachedP, run, 5_000, 'the query to be reached')
	controller.abort()
	await within(run, 5_000, 'the aborted run to settle')

	assert.equal(closed, 1, 'socket must be destroyed')
	assert.equal(canceled, 0, 'graceful ATTN cancel must not be used')
	assertAbortedFinish(events)
}

test('execStream hard-close emitting only error still reports exactly one aborted finish', async (t) => {
	await runHardCloseAbort(t, 'error')
})

test('execStream hard-close emitting only done still reports exactly one aborted finish', async (t) => {
	await runHardCloseAbort(t, 'done')
})

test('execStream hard-close emitting no event still reports exactly one aborted finish', async (t) => {
	await runHardCloseAbort(t, 'none')
})
