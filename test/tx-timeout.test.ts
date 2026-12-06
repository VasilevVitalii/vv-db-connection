import { test, type TestContext } from 'node:test'
import assert from 'node:assert/strict'
import { EventEmitter } from 'node:events'
import sql from 'mssql'
import { MssqlAdapter } from '../src/db/adapters/mssql'
import type { TConnMssql } from '../src/db/connection'
import { setTimeout as realSetTimeout, clearTimeout as realClearTimeout } from 'node:timers'

// Regression guard for review2 1.1: when the tx deadline fires while connect() is still
// in flight, the abort listener is registered on an already-aborted signal (so it never
// runs) and the finally skips close() — the freshly connected pool would leak. The fix
// checks signal.aborted right after connect and tears the pool down at once.
const conn: TConnMssql = {
	kind: 'mssql',
	server: '127.0.0.1',
	auth: { kind: 'mssql', user: 'u', password: 'p' },
}

// Bounds a wait on a condition driven by the mocked setTimeout/setImmediate machinery.
// It never blocks on a bare `await promise` that would hang the suite if the event never
// came, and it never relies on the (mocked) timers themselves for the bound: it uses
// setImmediate (untouched by the tests) plus a wall-clock deadline, so a missing event
// fails the test instead of hanging it.
async function waitFor(pred: () => boolean, what: string): Promise<void> {
	const deadline = Date.now() + 5000
	while (!pred()) {
		if (Date.now() >= deadline) assert.fail(`timed out waiting for ${what}`)
		await new Promise((resolve) => setImmediate(resolve))
	}
}

// Bounds a wait on a RESULT promise with an independent wall-clock timer saved from
// `node:timers` before the global setTimeout/clearTimeout were mocked. The mocked timers
// must never be what bounds the result wait: if the deadline/watchdog/abort never settles
// the promise, a bare `await p` would hang the suite. This races the promise against a
// real 5s deadline and fails the test instead of hanging it.
async function bounded<T>(p: Promise<T>, what: string): Promise<T> {
	let timer: ReturnType<typeof realSetTimeout> | undefined
	const deadline = new Promise<never>((_, reject) => {
		timer = realSetTimeout(() => reject(new Error(`timed out waiting for ${what}`)), 5_000)
	})
	try {
		return await Promise.race([p, deadline])
	} finally {
		realClearTimeout(timer)
	}
}

// The @@TRANCOUNT probe the adapter runs on the transaction's own connection right before
// COMMIT (scan-20261206-0004 #9). Since scan-20261206-0006 #8 the adapter refuses COMMIT
// unless the probe CONFIRMS level 1, so every test whose transaction commits must answer the
// probe with 1. Without this mock the real query() fails against the fake connection and the
// adapter (correctly) tears the session down instead of committing — which would fail tests
// that model a clean transaction. Tests that exercise the probe itself (its timeout, a
// failed read, a missing value, or a non-1 level) mock query() directly instead.
function mockTranCountOne(t: TestContext): void {
	t.mock.method(sql.Request.prototype, 'query', function (this: sql.Request, cmd: string) {
		if (cmd.includes('@@TRANCOUNT')) return Promise.resolve({ recordset: [{ __vv_trancount: 1 }], rowsAffected: [1] })
		throw new Error(`unexpected query(): ${cmd}`)
	})
}

test('execTxDynamic tears the pool down when the deadline fires during connect', async (t) => {
	let release!: () => void
	const gate = new Promise<void>((resolve) => { release = resolve })
	let closed = 0

	// Signal entry into connect(): the deadline must fire only once connect() is
	// actually in flight (still blocked on the gate), not before the body started.
	let connectEntered = false
	t.mock.method(sql.ConnectionPool.prototype, 'connect', function (this: sql.ConnectionPool) {
		connectEntered = true
		return gate.then(() => this)
	})
	// The close must be controllable so the test can confirm it was invoked, complete it,
	// and only then assert on the background task's continuations (#74).
	let closeResolve!: () => void
	const closeGate = new Promise<void>((resolve) => { closeResolve = resolve })
	t.mock.method(sql.ConnectionPool.prototype, 'close', () => {
		closed += 1
		return closeGate
	})
	// A regression that starts a transaction on the just-connected pool and only then
	// notices the cancellation would still pass the close/body checks below (both observe
	// the teardown that eventually runs) — mock begin() and assert it is never reached, so
	// the cancellation is proven to win BEFORE the transaction begins.
	let begins = 0
	t.mock.method(sql.Transaction.prototype, 'begin', function (this: sql.Transaction) {
		begins += 1
		return Promise.resolve(this)
	})

	// Control the deadline directly: capture the timer callback and fire it only after
	// connect() is confirmed in flight, while the connect barrier is still closed.
	let deadlineFn!: () => void
	const setT = t.mock.method(globalThis, 'setTimeout', (fn: () => void) => {
		deadlineFn = fn
		return { fn }
	})
	const clearT = t.mock.method(globalThis, 'clearTimeout', () => {})

	const adapter = new MssqlAdapter(conn)
	// The callback must not run at all: the deadline fires while connect() hangs, and the
	// body is only invoked after connect resolves — by then the signal is aborted and the
	// pool is torn down without entering the body. Recording entry (not just throwing)
	// proves it: a throw after the race settled would not change the result.
	let bodyRan = false
	const p = adapter.execTxDynamic(async () => { bodyRan = true; throw new Error('body must not run') }, 50)
	p.catch(() => {}) // handled at launch: the result await comes only after the barrier waits

	let caught: unknown
	let failed = false
	try {
		await waitFor(() => connectEntered, 'connect() to be entered')
		deadlineFn() // fire the controlled deadline while the connect barrier is still closed
		const r = await bounded(p, 'the deadline to settle the call')

		assert.equal(r.ok, false)
		if (!r.ok) assert.equal(r.error.kind, 'timeout')
	} catch (err) {
		failed = true
		caught = err
	} finally {
		// Open the connect barrier and complete the pending pool.close() on every path: a
		// failed assertion above must not leave closeGate closed (the background teardown
		// would await it forever) or still running while node:test restores the mocks.
		release()
		closeResolve()
	}

	// Let connect finish: the body resumes on an aborted signal and must close the pool
	// itself, since the abort event has already fired and will not fire again. Confirm the
	// close was actually invoked, then complete it and check bodyRan only after the
	// background task's continuations have run — not at the first observation of close().
	// The cleanup wait below may itself fail (e.g. a broken teardown that never calls
	// close()); when it does, keep the earlier assertion failure as the primary error and
	// append the cleanup failure to its diagnostics, instead of letting waitFor()'s own
	// assert.fail mask the original cause.
	let cleanupErr: unknown
	let cleanupFailed = false
	try {
		await waitFor(() => closed === 1, 'the background pool.close() after connect resolves')
		await closeGate
		await new Promise((resolve) => setImmediate(resolve))
	} catch (err) {
		cleanupFailed = true
		cleanupErr = err
	}

	try {
		if (failed) {
			if (cleanupFailed) {
				const cause = cleanupErr instanceof Error ? cleanupErr.message : String(cleanupErr)
				if (caught instanceof Error) caught.message += `; background close cleanup also failed: ${cause}`
				else caught = new Error(`${String(caught)}; background close cleanup also failed: ${cause}`)
			}
			throw caught
		}
		if (cleanupFailed) throw cleanupErr

		assert.equal(closed, 1)
		assert.equal(bodyRan, false, 'the callback must not run once the deadline settled the call')
		assert.equal(begins, 0, 'begin() must not be reached: the cancellation wins before the transaction starts')
	} finally {
		setT.mock.restore()
		clearT.mock.restore()
	}
})

// Regression guard for review2 §2 "тело транзакции после таймаута": a graceful
// pool.close() waits for the busy connection, so a stuck statement would hold the slot
// forever. The teardown must rip the tedious socket instead; pool.close() then frees the
// dedicated pool at once.
test('execTxDynamic hard-breaks the socket when the deadline fires mid-transaction', async (t) => {
	let destroyed = 0
	let closed = 0
	// The callback parks on this barrier until the deadline tears the transaction down. It
	// must be released in the finally below (after the destroy→close order checks) so the
	// background callback finishes before the mocks are restored: a never-settling
	// `await never` would leave it dangling forever, and the destroy→close waits alone
	// cannot prove the background transaction actually ended.
	let releaseNever!: () => void
	const never = new Promise<void>((resolve) => { releaseNever = resolve })
	// Records the teardown call order: the socket must be destroyed BEFORE close() is called
	// (a graceful pool.close() waits for the busy connection). Both counters reaching 1 alone
	// would not prove the order — close(); destroy() opens the gate too.
	const order: Array<'destroy' | 'close'> = []

	// close() must not complete before the socket is destroyed: a graceful pool.close()
	// waits for the busy connection, so the teardown rips the socket first and only then
	// does close() free the pool. Gate close() on destroy() so the mock models that
	// dependency — a teardown that closed without destroying would leave the gate pending
	// and the bounded wait below would fail.
	let closeResolve!: () => void
	const closeGate = new Promise<void>((resolve) => { closeResolve = resolve })
	t.mock.method(sql.ConnectionPool.prototype, 'connect', function (this: sql.ConnectionPool) {
		return Promise.resolve(this)
	})
	t.mock.method(sql.ConnectionPool.prototype, 'close', () => {
		closed += 1
		order.push('close')
		return closeGate
	})
	t.mock.method(sql.Transaction.prototype, 'begin', function (this: sql.Transaction) {
		;(this as unknown as { _acquiredConnection: unknown })._acquiredConnection = {
			socket: { destroy: () => { destroyed += 1; order.push('destroy'); closeResolve() } },
		}
		return Promise.resolve()
	})

	// Fire the deadline only after the user callback is confirmed to have started: the
	// adapter could otherwise hang after begin() (with _acquiredConnection set) and before
	// calling cb, and the test would still report 'timeout' without exercising the socket
	// teardown.
	let cbEntered = false
	let deadlineFn!: () => void
	const setT = t.mock.method(globalThis, 'setTimeout', (fn: () => void) => {
		deadlineFn = fn
		return { fn }
	})
	const clearT = t.mock.method(globalThis, 'clearTimeout', () => {})

	const adapter = new MssqlAdapter(conn)
	// Signal the callback's exit: p settles on the deadline race, not on the callback, so
	// only this signal proves the background callback finished after the barrier opens.
	let callbackDone!: () => void
	const callbackDoneP = new Promise<void>((resolve) => { callbackDone = resolve })
	const p = adapter.execTxDynamic(async () => { cbEntered = true; await never; callbackDone() }, 50)
	p.catch(() => {}) // handled at launch: the result await comes only after the barrier waits

	let caught: unknown
	let failed = false
	try {
		await waitFor(() => cbEntered, 'the user callback to be entered')
		deadlineFn() // fire the deadline mid-transaction
		const r = await bounded(p, 'the deadline to settle the mid-transaction call')

		assert.equal(r.ok, false)
		if (!r.ok) assert.equal(r.error.kind, 'timeout')

		assert.equal(destroyed, 1)
		assert.equal(closed, 1)
		// destroy must precede close (see the order comment above): the sequence close();
		// destroy() opens the gate and gives both counters 1 too, so assert the order itself.
		assert.deepEqual(order, ['destroy', 'close'])
		// Verify the cleanup itself finished: p settles on the deadline race, not on the
		// background pool.close(), so await the close gate (opened by destroy()) to prove
		// the background close completed before the mocks are restored.
		await bounded(closeGate, 'the background pool.close() to finish after the socket was destroyed')
	} catch (err) {
		failed = true
		caught = err
	} finally {
		// Open the callback barrier AFTER the destroy→close order checks above so the
		// callback can finish, then bound the waits for the callback's exit and the
		// handling of its completion, the teardown and the pool.close with the real timer:
		// the mocks are never restored under a still-running callback. A cleanup wait that
		// times out is recorded, not swallowed: if the main scenario passed, a callback or
		// teardown that never finished is itself the failure, so surface it; if the main
		// scenario failed, keep that primary error instead.
		let cleanupFailed = false
		let cleanupErr: unknown
		releaseNever()
		try {
			await bounded(callbackDoneP, 'the callback to finish after the barrier opens')
			// Drain the completion handlers of the now-settled callback promise before the
			// mocks are restored (the race above already settled on the deadline).
			await new Promise((resolve) => setImmediate(resolve))
			await bounded(p, 'the mid-transaction teardown to finish')
			await bounded(closeGate, 'the background pool.close() to finish')
		} catch (err) {
			cleanupFailed = true
			cleanupErr = err
		} finally {
			setT.mock.restore()
			clearT.mock.restore()
		}
		// The callback's exit is the one thing the main checks above cannot observe (p
		// settles on the deadline race regardless), so a timeout here must fail the test
		// even when every assertion above passed — otherwise a callback that never
		// finishes would slip through on the swallowed catch.
		if (!failed && cleanupFailed) throw cleanupErr
	}
	if (failed) throw caught
})

// review2 §2 "классификация ошибок транзакций": begin/commit failures are 'tx'. The
// query/user kinds are covered by the integration runDbSuite in helpers.ts.
test('execTxDynamic reports a begin failure as kind tx', async (t) => {
	t.mock.method(sql.ConnectionPool.prototype, 'connect', function (this: sql.ConnectionPool) { return Promise.resolve(this) })
	t.mock.method(sql.ConnectionPool.prototype, 'close', () => Promise.resolve())
	t.mock.method(sql.Transaction.prototype, 'begin', () => Promise.reject(new Error('begin failed')))
	t.mock.method(sql.Transaction.prototype, 'rollback', () => Promise.resolve())

	const adapter = new MssqlAdapter(conn)
	// A throw from the callback cannot prove it was never entered: if begin() failed
	// AFTER the callback already started, the throw would mask that. Record entry and
	// assert it separately.
	let bodyRan = false
	const r = await bounded(adapter.execTxDynamic(async () => { bodyRan = true; throw new Error('body must not run') }), 'the begin failure to settle')

	assert.equal(bodyRan, false, 'the callback must not run when begin() fails')
	assert.equal(r.ok, false)
	if (!r.ok) assert.equal(r.error.kind, 'tx')
})

// scan-20261206-0008 #7 (regression): the mssql driver nulls `_acquiredConnection`
// (not undefined) once a failed BEGIN has already handed the borrow back to the pool.
// forceReleaseTx() checked only `undefined`, so on a begin() failure it dereferenced
// `c.socket` on null — the error handler itself threw, and teardown() never reached
// pool.close(), leaking the dedicated pool. Treating null as "absent" lets the handler
// fall through to pool.close() and keep the original begin failure as the reported error.
test('execTxDynamic closes the pool when begin() rejects after the driver nulls the acquired connection', async (t) => {
	let closed = 0
	t.mock.method(sql.ConnectionPool.prototype, 'connect', function (this: sql.ConnectionPool) { return Promise.resolve(this) })
	t.mock.method(sql.ConnectionPool.prototype, 'close', () => { closed += 1; return Promise.resolve() })
	t.mock.method(sql.Transaction.prototype, 'begin', function (this: sql.Transaction) {
		// Model the driver's failure path: it already returned the borrow to the pool and
		// NULLED the field (mssql uses null, not undefined, for a released connection).
		;(this as unknown as { _acquiredConnection: unknown })._acquiredConnection = null
		return Promise.reject(new Error('begin failed'))
	})
	t.mock.method(sql.Transaction.prototype, 'rollback', () => Promise.resolve())

	const adapter = new MssqlAdapter(conn)
	const r = await bounded(adapter.execTxDynamic(async () => {}), 'the begin failure to settle')

	assert.equal(r.ok, false)
	if (!r.ok) {
		assert.equal(r.error.kind, 'tx')
		assert.ok(r.error.message.includes('begin failed'), 'the original begin failure must survive, not the null-deref TypeError')
	}
	assert.equal(closed, 1, 'teardown() must reach pool.close() even when the driver nulled _acquiredConnection')
})

// review3 §2.1: buildMssqlQuery/mssqlInput throw synchronously on a missing/out/unknown
// param, before the promise is built. exec() must not throw synchronously (so
// exec(...).catch(...) works) and must classify the failure as 'query', not 'user' — the
// same query through exec() would be 'query'.
test('execTxDynamic turns a sync param throw from exec into a query error', async (t) => {
	t.mock.method(sql.ConnectionPool.prototype, 'connect', function (this: sql.ConnectionPool) { return Promise.resolve(this) })
	t.mock.method(sql.ConnectionPool.prototype, 'close', () => Promise.resolve())
	t.mock.method(sql.Transaction.prototype, 'begin', function (this: sql.Transaction) {
		;(this as unknown as { _acquiredConnection: unknown })._acquiredConnection = { socket: { destroy() {} } }
		return Promise.resolve()
	})
	t.mock.method(sql.Transaction.prototype, 'commit', () => Promise.resolve())
	t.mock.method(sql.Transaction.prototype, 'rollback', () => Promise.resolve())

	const adapter = new MssqlAdapter(conn)
	let rejected = false
	const r = await bounded(adapter.execTxDynamic(async (exec) => {
		// ':missing' is not in params, so buildMssqlQuery throws synchronously. exec()
		// must not throw synchronously: .catch() would never run on a sync throw. Record
		// that the rejection path was taken, then rethrow to keep the 'query' kind check.
		await exec('SELECT :missing AS x', []).catch((err) => { rejected = true; throw err })
	}), 'the sync param throw to settle')

	assert.equal(rejected, true, 'exec() must reject (not throw sync) so .catch() runs')
	assert.equal(r.ok, false)
	if (!r.ok) assert.equal(r.error.kind, 'query')
})

test('execTxDynamic reports a commit failure as kind tx', async (t) => {
	t.mock.method(sql.ConnectionPool.prototype, 'connect', function (this: sql.ConnectionPool) { return Promise.resolve(this) })
	t.mock.method(sql.ConnectionPool.prototype, 'close', () => Promise.resolve())
	t.mock.method(sql.Transaction.prototype, 'begin', function (this: sql.Transaction) {
		;(this as unknown as { _acquiredConnection: unknown })._acquiredConnection = { socket: { destroy() {} } }
		return Promise.resolve()
	})
	// Count the commit attempts so the test proves exactly one COMMIT was sent (a double
	// COMMIT after the refusal would be the real bug), and keep the message to verify it
	// survives into the reported result, not just the kind.
	let commits = 0
	t.mock.method(sql.Transaction.prototype, 'commit', () => { commits += 1; return Promise.reject(new Error('commit failed')) })
	t.mock.method(sql.Transaction.prototype, 'rollback', () => Promise.resolve())

	mockTranCountOne(t)
	const adapter = new MssqlAdapter(conn)
	const r = await bounded(adapter.execTxDynamic(async () => {}), 'the commit failure to settle')

	assert.equal(commits, 1, 'commit() must be called exactly once')
	assert.equal(r.ok, false)
	if (!r.ok) {
		assert.equal(r.error.kind, 'tx')
		assert.ok(r.error.message.includes('commit failed'), 'the result must carry the commit failure message')
	}
})

// review3 3.1: TDbTxResult carries rowsAffected so a transaction callback can see how
// many rows its DML changed (mssql res.rowsAffected[0]).
test('execTxDynamic exec returns rowsAffected for a DML statement', async (t) => {
	t.mock.method(sql.ConnectionPool.prototype, 'connect', function (this: sql.ConnectionPool) { return Promise.resolve(this) })
	t.mock.method(sql.ConnectionPool.prototype, 'close', () => Promise.resolve())
	t.mock.method(sql.Transaction.prototype, 'begin', function (this: sql.Transaction) {
		;(this as unknown as { _acquiredConnection: unknown })._acquiredConnection = { socket: { destroy() {} } }
		return Promise.resolve()
	})
	t.mock.method(sql.Transaction.prototype, 'commit', () => Promise.resolve())
	t.mock.method(sql.Transaction.prototype, 'rollback', () => Promise.resolve())
	t.mock.method(sql.Request.prototype, 'batch', function (this: sql.Request) {
		return new Promise((resolve) => {
			setImmediate(() => {
				const tedious = new EventEmitter()
				;(this as unknown as { _setCurrentRequest: (r: unknown) => void })._setCurrentRequest(tedious)
				tedious.emit('done', 5)
				this.emit('done', { rowsAffected: [5] })
				resolve({ recordset: undefined, rowsAffected: [5] })
			})
		})
	})

	mockTranCountOne(t)
	const adapter = new MssqlAdapter(conn)
	let affected: number | undefined
	const r = await bounded(adapter.execTxDynamic(async (exec) => {
		const res = await exec('UPDATE t SET x = 1', [])
		affected = res.rowsAffected
	}), 'the DML transaction to settle')

	assert.equal(r.ok, true, r.ok ? '' : r.error.message)
	assert.equal(affected, 5)
})

// review6 1.2: tx rowsAffected must count every SELECT's rows, not just the first
// recordset, so a SELECT-only batch reports no DML count (unset) instead of a phantom one.
test('execTxDynamic tx rowsAffected stays unset for a SELECT-only batch', async (t) => {
	t.mock.method(sql.ConnectionPool.prototype, 'connect', function (this: sql.ConnectionPool) { return Promise.resolve(this) })
	t.mock.method(sql.ConnectionPool.prototype, 'close', () => Promise.resolve())
	t.mock.method(sql.Transaction.prototype, 'begin', function (this: sql.Transaction) {
		;(this as unknown as { _acquiredConnection: unknown })._acquiredConnection = { socket: { destroy() {} } }
		return Promise.resolve()
	})
	t.mock.method(sql.Transaction.prototype, 'commit', () => Promise.resolve())
	t.mock.method(sql.Transaction.prototype, 'rollback', () => Promise.resolve())
	t.mock.method(sql.Request.prototype, 'batch', function (this: sql.Request) {
		const col = { v: { name: 'v', type: sql.Int, length: 4, scale: undefined, precision: 10 } }
		return new Promise((resolve) => {
			setImmediate(() => {
				const tedious = new EventEmitter()
				;(this as unknown as { _setCurrentRequest: (r: unknown) => void })._setCurrentRequest(tedious)
				this.emit('recordset', col)
				this.emit('row', { v: 1 })
				tedious.emit('done', 1)
				this.emit('recordset', col)
				this.emit('row', { v: 2 })
				tedious.emit('done', 1)
				this.emit('done', { rowsAffected: [1, 1] })
				resolve({ recordset: [{ v: 1 }], recordsets: [[{ v: 1 }], [{ v: 2 }]], rowsAffected: [1, 1] })
			})
		})
	})

	mockTranCountOne(t)
	const adapter = new MssqlAdapter(conn)
	// Return the count as the transaction result: a closure variable starts undefined, so
	// it would not catch a transaction that failed before the callback even ran.
	const r = await bounded(adapter.execTxDynamic(async (exec) => {
		return (await exec('SELECT 1; SELECT 2', [])).rowsAffected
	}), 'the SELECT-only transaction to settle')
	assert.equal(r.ok, true, r.ok ? '' : r.error.message)
	if (r.ok) assert.equal(r.result, undefined)
})

// review6 1.2 (companion): a batch that also ran DML reports total minus the SELECT rows,
// so a DML touching zero rows yields 0, not unset (the README rowsAffected contract).
test('execTxDynamic tx rowsAffected reports 0 for a DML that touched no rows', async (t) => {
	t.mock.method(sql.ConnectionPool.prototype, 'connect', function (this: sql.ConnectionPool) { return Promise.resolve(this) })
	t.mock.method(sql.ConnectionPool.prototype, 'close', () => Promise.resolve())
	t.mock.method(sql.Transaction.prototype, 'begin', function (this: sql.Transaction) {
		;(this as unknown as { _acquiredConnection: unknown })._acquiredConnection = { socket: { destroy() {} } }
		return Promise.resolve()
	})
	t.mock.method(sql.Transaction.prototype, 'commit', () => Promise.resolve())
	t.mock.method(sql.Transaction.prototype, 'rollback', () => Promise.resolve())
	t.mock.method(sql.Request.prototype, 'batch', function (this: sql.Request) {
		const col = { v: { name: 'v', type: sql.Int, length: 4, scale: undefined, precision: 10 } }
		return new Promise((resolve) => {
			setImmediate(() => {
				const tedious = new EventEmitter()
				;(this as unknown as { _setCurrentRequest: (r: unknown) => void })._setCurrentRequest(tedious)
				tedious.emit('done', 0)
				this.emit('recordset', col)
				this.emit('row', { v: 1 })
				this.emit('row', { v: 2 })
				tedious.emit('done', 2)
				this.emit('done', { rowsAffected: [0, 2] })
				resolve({ recordset: [{ v: 1 }, { v: 2 }], recordsets: [[{ v: 1 }, { v: 2 }]], rowsAffected: [0, 2] })
			})
		})
	})

	mockTranCountOne(t)
	const adapter = new MssqlAdapter(conn)
	const r = await bounded(adapter.execTxDynamic(async (exec) => {
		return (await exec('UPDATE t SET x = 1; SELECT 1', [])).rowsAffected
	}), 'the no-row DML transaction to settle')
	assert.equal(r.ok, true, r.ok ? '' : r.error.message)
	if (r.ok) assert.equal(r.result, 0)
})

// review13 2.2: under SET NOCOUNT ON a SELECT emits no rowsaffected, so the following
// DML's count arrives while the SELECT's recordset is still open. The non-streaming
// res.rowsAffected/res.recordsets bookkeeping lost the NOCOUNT-suppressed SELECT's slot
// and misread the DML as a SELECT (rowsAffected unset). The transaction path now streams
// and tells SELECT from DML per statement, so the DML count survives.
test('execTxDynamic tx rowsAffected survives a NOCOUNT-suppressed SELECT', async (t) => {
	t.mock.method(sql.ConnectionPool.prototype, 'connect', function (this: sql.ConnectionPool) { return Promise.resolve(this) })
	t.mock.method(sql.ConnectionPool.prototype, 'close', () => Promise.resolve())
	t.mock.method(sql.Transaction.prototype, 'begin', function (this: sql.Transaction) {
		;(this as unknown as { _acquiredConnection: unknown })._acquiredConnection = { socket: { destroy() {} } }
		return Promise.resolve()
	})
	t.mock.method(sql.Transaction.prototype, 'commit', () => Promise.resolve())
	t.mock.method(sql.Transaction.prototype, 'rollback', () => Promise.resolve())
	t.mock.method(sql.Request.prototype, 'batch', function (this: sql.Request) {
		const col = { v: { name: 'v', type: sql.Int, length: 4, scale: undefined, precision: 10 } }
		return new Promise((resolve) => {
			setImmediate(() => {
				const tedious = new EventEmitter()
				;(this as unknown as { _setCurrentRequest: (r: unknown) => void })._setCurrentRequest(tedious)
				this.emit('recordset', col)
				this.emit('row', { v: 1 })
				// The SELECT's count is suppressed by SET NOCOUNT ON — only the
				// UPDATE emits one.
				tedious.emit('done', 3)
				this.emit('done', { rowsAffected: [3] })
				resolve({ recordset: [{ v: 1 }], recordsets: [[{ v: 1 }]], rowsAffected: [3] })
			})
		})
	})

	mockTranCountOne(t)
	const adapter = new MssqlAdapter(conn)
	const r = await bounded(adapter.execTxDynamic(async (exec) => {
		return (await exec('SET NOCOUNT ON; SELECT v FROM t; SET NOCOUNT OFF; UPDATE b SET x = 2', [])).rowsAffected
	}), 'the NOCOUNT-suppressed transaction to settle')
	assert.equal(r.ok, true, r.ok ? '' : r.error.message)
	if (r.ok) assert.equal(r.result, 3)
})

// review-closing: the rowsaffected heuristic must not lose a DML counter when it
// numerically coincides with the SELECT's row count. The SELECT emits its own rowsaffected
// (equal to its row count, here 1) which is dropped, then the UPDATE's count — also 1 —
// arrives with no pending recordset and must still be reported: result 1, not unset.
test('execTxDynamic tx rowsAffected reports the DML count when it coincides with the SELECT row count', async (t) => {
	t.mock.method(sql.ConnectionPool.prototype, 'connect', function (this: sql.ConnectionPool) { return Promise.resolve(this) })
	t.mock.method(sql.ConnectionPool.prototype, 'close', () => Promise.resolve())
	t.mock.method(sql.Transaction.prototype, 'begin', function (this: sql.Transaction) {
		;(this as unknown as { _acquiredConnection: unknown })._acquiredConnection = { socket: { destroy() {} } }
		return Promise.resolve()
	})
	t.mock.method(sql.Transaction.prototype, 'commit', () => Promise.resolve())
	t.mock.method(sql.Transaction.prototype, 'rollback', () => Promise.resolve())
	t.mock.method(sql.Request.prototype, 'batch', function (this: sql.Request) {
		const col = { v: { name: 'v', type: sql.Int, length: 4, scale: undefined, precision: 10 } }
		return new Promise((resolve) => {
			setImmediate(() => {
				const tedious = new EventEmitter()
				;(this as unknown as { _setCurrentRequest: (r: unknown) => void })._setCurrentRequest(tedious)
				this.emit('recordset', col)
				this.emit('row', { v: 1 })
				// The SELECT's own count (equal to its row count) is dropped, then
				// the UPDATE's count — coincidentally the same value — must still be
				// reported as a DML.
				tedious.emit('done', 1)
				tedious.emit('done', 1)
				this.emit('done', { rowsAffected: [1, 1] })
				resolve({ recordset: [{ v: 1 }], recordsets: [[{ v: 1 }]], rowsAffected: [1, 1] })
			})
		})
	})

	mockTranCountOne(t)
	const adapter = new MssqlAdapter(conn)
	const r = await bounded(adapter.execTxDynamic(async (exec) => {
		return (await exec('SELECT v FROM t; UPDATE b SET x = 2', [])).rowsAffected
	}), 'the coinciding-count transaction to settle')
	assert.equal(r.ok, true, r.ok ? '' : r.error.message)
	if (r.ok) assert.equal(r.result, 1)
})

// review-closing: the tracker's accepted edge — a rowsaffected equal to the just-emitted
// SELECT's row count is attributed to the SELECT and dropped, NOT to a DML. The SQL here is
// a NOCOUNT-suppressed SELECT followed by an UPDATE: the SELECT emits no rowsaffected of its
// own, so the single rowsaffected(1) that follows the one-row recordset is the UPDATE's. That
// event stream is byte-identical to a lone NOCOUNT-OFF SELECT (`recordset → row →
// rowsaffected(1) → done`), which the driver cannot distinguish; resolving it to the SELECT
// (unset) keeps the common lone-SELECT case correct and can only be turned into `1` by
// parsing the SQL text, which this adapter deliberately avoids. This test pins that ambiguous
// NOCOUNT-suppressed SELECT/DML stream so it cannot silently flip.
test('execTxDynamic tx rowsAffected stays unset for an ambiguous NOCOUNT-suppressed SELECT/DML stream', async (t) => {
	t.mock.method(sql.ConnectionPool.prototype, 'connect', function (this: sql.ConnectionPool) { return Promise.resolve(this) })
	t.mock.method(sql.ConnectionPool.prototype, 'close', () => Promise.resolve())
	t.mock.method(sql.Transaction.prototype, 'begin', function (this: sql.Transaction) {
		;(this as unknown as { _acquiredConnection: unknown })._acquiredConnection = { socket: { destroy() {} } }
		return Promise.resolve()
	})
	t.mock.method(sql.Transaction.prototype, 'commit', () => Promise.resolve())
	t.mock.method(sql.Transaction.prototype, 'rollback', () => Promise.resolve())
	t.mock.method(sql.Request.prototype, 'batch', function (this: sql.Request) {
		const col = { v: { name: 'v', type: sql.Int, length: 4, scale: undefined, precision: 10 } }
		return new Promise((resolve) => {
			setImmediate(() => {
				const tedious = new EventEmitter()
				;(this as unknown as { _setCurrentRequest: (r: unknown) => void })._setCurrentRequest(tedious)
				this.emit('recordset', col)
				this.emit('row', { v: 1 })
				// The SELECT's own counter is suppressed by SET NOCOUNT ON; the only
				// count is the UPDATE's, whose value (1) coincides with the SELECT's
				// row count — the exact ambiguous stream the tracker resolves to the SELECT.
				tedious.emit('done', 1)
				this.emit('done', { rowsAffected: [1] })
				resolve({ recordset: [{ v: 1 }], recordsets: [[{ v: 1 }]], rowsAffected: [1] })
			})
		})
	})

	mockTranCountOne(t)
	const adapter = new MssqlAdapter(conn)
	const r = await bounded(adapter.execTxDynamic(async (exec) => {
		return (await exec('SET NOCOUNT ON; SELECT v FROM t; SET NOCOUNT OFF; UPDATE b SET x = 2', [])).rowsAffected
	}), 'the ambiguous NOCOUNT-suppressed transaction to settle')
	assert.equal(r.ok, true, r.ok ? '' : r.error.message)
	if (r.ok) assert.equal(r.result, undefined)
})

// #12 (scan-0013): a trigger's DML counter (DONEINPROC) must not be summed into
// rowsAffected. A parameterless statement is submitted via batch() (execSqlBatch), where
// tedious emits a top-level `done` for the UPDATE itself and a `doneInProc` for the
// trigger's nested INSERT, which precedes the statement's own token. Only the top-level
// `done` is the statement's count; tx exec() must report 1, not 2.
test('execTxDynamic tx rowsAffected ignores a trigger DML counter', async (t) => {
	t.mock.method(sql.ConnectionPool.prototype, 'connect', function (this: sql.ConnectionPool) { return Promise.resolve(this) })
	t.mock.method(sql.ConnectionPool.prototype, 'close', () => Promise.resolve())
	t.mock.method(sql.Transaction.prototype, 'begin', function (this: sql.Transaction) {
		;(this as unknown as { _acquiredConnection: unknown })._acquiredConnection = { socket: { destroy() {} } }
		return Promise.resolve()
	})
	t.mock.method(sql.Transaction.prototype, 'commit', () => Promise.resolve())
	t.mock.method(sql.Transaction.prototype, 'rollback', () => Promise.resolve())
	t.mock.method(sql.Request.prototype, 'batch', function (this: sql.Request) {
		return new Promise((resolve) => {
			setImmediate(() => {
				const tedious = new EventEmitter()
				;(this as unknown as { _setCurrentRequest: (r: unknown) => void })._setCurrentRequest(tedious)
				tedious.emit('doneInProc', 1) // trigger: logged 1 row (nested, precedes the statement)
				tedious.emit('done', 1)       // UPDATE: affected 1 row (top-level `done`)
				this.emit('done', { rowsAffected: [1, 1] })
				resolve({ recordset: undefined, rowsAffected: [1, 1] })
			})
		})
	})

	mockTranCountOne(t)
	const adapter = new MssqlAdapter(conn)
	const r = await bounded(adapter.execTxDynamic(async (exec) => {
		return (await exec('UPDATE t SET x = 1', [])).rowsAffected
	}), 'the trigger-laden transaction to settle')
	assert.equal(r.ok, true, r.ok ? '' : r.error.message)
	if (r.ok) assert.equal(r.result, 1, 'the trigger counter must not be added to the UPDATE count')
})

// scan-0015 #8 (regression): the old adapter submitted parameterless SQL via query()
// (sp_executesql), where a multi-statement batch arrives as a stream of doneInProc (no
// top-level `done`) and the adapter could only keep the LAST count — two UPDATEs affecting
// 2 and 3 rows returned 3, not 5. The fake models BOTH shapes — batch() (one top-level
// `done` per statement, the path now taken) and query() (the conflated doneInProc stream)
// — so the test fails on the old submission and passes on the new one.
test('execTxDynamic tx rowsAffected sums every DML statement, not just the last', async (t) => {
	t.mock.method(sql.ConnectionPool.prototype, 'connect', function (this: sql.ConnectionPool) { return Promise.resolve(this) })
	t.mock.method(sql.ConnectionPool.prototype, 'close', () => Promise.resolve())
	t.mock.method(sql.Transaction.prototype, 'begin', function (this: sql.Transaction) {
		;(this as unknown as { _acquiredConnection: unknown })._acquiredConnection = { socket: { destroy() {} } }
		return Promise.resolve()
	})
	t.mock.method(sql.Transaction.prototype, 'commit', () => Promise.resolve())
	t.mock.method(sql.Transaction.prototype, 'rollback', () => Promise.resolve())
	t.mock.method(sql.Request.prototype, 'batch', function (this: sql.Request) {
		return new Promise((resolve) => {
			setImmediate(() => {
				const tedious = new EventEmitter()
				;(this as unknown as { _setCurrentRequest: (r: unknown) => void })._setCurrentRequest(tedious)
				tedious.emit('done', 2) // first UPDATE: affected 2
				tedious.emit('done', 3) // second UPDATE: affected 3
				this.emit('done', { rowsAffected: [2, 3] })
				resolve({ recordset: undefined, rowsAffected: [2, 3] })
			})
		})
	})
	t.mock.method(sql.Request.prototype, 'query', function (this: sql.Request, cmd: string) {
		if (cmd.includes('@@TRANCOUNT')) return Promise.resolve({ recordset: [{ __vv_trancount: 1 }], rowsAffected: [1] })
		// The pre-fix sp_executesql stream: both statements conflated into doneInProc.
		return new Promise((resolve) => {
			setImmediate(() => {
				const tedious = new EventEmitter()
				;(this as unknown as { _setCurrentRequest: (r: unknown) => void })._setCurrentRequest(tedious)
				tedious.emit('doneInProc', 2)
				tedious.emit('doneInProc', 3)
				tedious.emit('doneProc')
				this.emit('done', { rowsAffected: [3] })
				resolve({ recordset: undefined, rowsAffected: [3] })
			})
		})
	})

	const adapter = new MssqlAdapter(conn)
	const r = await bounded(adapter.execTxDynamic(async (exec) => {
		return (await exec('UPDATE a SET x = 1; UPDATE b SET y = 2', [])).rowsAffected
	}), 'the two-UPDATE transaction to settle')
	assert.equal(r.ok, true, r.ok ? '' : r.error.message)
	if (r.ok) assert.equal(r.result, 5, 'both UPDATE counts are summed')
})

// scan-20261206-0002 #8 (regression, parameterised): a parameterised multi-statement batch
// still runs through query() (sp_executesql), where both UPDATEs arrive as doneInProc and
// the driver cannot tell the two statements apart. Publishing the LAST numeric doneInProc as
// the total would report 3 where the two UPDATEs actually affected 2 + 3 = 5 rows — a wrong
// total is worse than none. The adapter omits the count for a multi-statement sp_executesql
// batch, so exec() reports no rowsAffected rather than a wrong one.
test('execTxDynamic tx rowsAffected omits the partial count of a parameterised multi-statement batch', async (t) => {
	t.mock.method(sql.ConnectionPool.prototype, 'connect', function (this: sql.ConnectionPool) { return Promise.resolve(this) })
	t.mock.method(sql.ConnectionPool.prototype, 'close', () => Promise.resolve())
	t.mock.method(sql.Transaction.prototype, 'begin', function (this: sql.Transaction) {
		;(this as unknown as { _acquiredConnection: unknown })._acquiredConnection = { socket: { destroy() {} } }
		return Promise.resolve(this)
	})
	t.mock.method(sql.Transaction.prototype, 'commit', () => Promise.resolve())
	t.mock.method(sql.Transaction.prototype, 'rollback', () => Promise.resolve())
	t.mock.method(sql.Request.prototype, 'query', function (this: sql.Request, cmd: string) {
		if (cmd.includes('@@TRANCOUNT')) return Promise.resolve({ recordset: [{ __vv_trancount: 1 }], rowsAffected: [1] })
		// The sp_executesql stream: both statements conflated into doneInProc.
		return new Promise((resolve) => {
			setImmediate(() => {
				const tedious = new EventEmitter()
				;(this as unknown as { _setCurrentRequest: (r: unknown) => void })._setCurrentRequest(tedious)
				tedious.emit('doneInProc', 2)
				tedious.emit('doneInProc', 3)
				tedious.emit('doneProc')
				this.emit('done', { rowsAffected: [3] })
				resolve({ recordset: undefined, rowsAffected: [3] })
			})
		})
	})

	const adapter = new MssqlAdapter(conn)
	const r = await bounded(adapter.execTxDynamic(async (exec) => {
		return (await exec('UPDATE a SET x = :v; UPDATE b SET y = :w', [{ name: 'v', value: 1 }, { name: 'w', value: 2 }])).rowsAffected
	}), 'the parameterised two-UPDATE transaction to settle')
	assert.equal(r.ok, true, r.ok ? '' : r.error.message)
	if (r.ok) assert.equal(r.result, undefined, 'the partial doneInProc count must not be published as the batch total')
})

// scan-20261206-0002 #9 (regression): under batch() tedious emits a top-level `done` for
// EVERY statement, including NOCOUNT statements with `count === undefined`. The old adapter
// dropped the undefined `done`, so the SELECT's completion never closed its recordset and
// the following UPDATE's count (1, colliding with the SELECT's one returned row) was
// swallowed as the SELECT's own. Forwarding the undefined `done` closes the recordset, so
// the UPDATE's count survives.
test('execTxDynamic tx rowsAffected survives a NOCOUNT SELECT whose own done closes the recordset', async (t) => {
	t.mock.method(sql.ConnectionPool.prototype, 'connect', function (this: sql.ConnectionPool) { return Promise.resolve(this) })
	t.mock.method(sql.ConnectionPool.prototype, 'close', () => Promise.resolve())
	t.mock.method(sql.Transaction.prototype, 'begin', function (this: sql.Transaction) {
		;(this as unknown as { _acquiredConnection: unknown })._acquiredConnection = { socket: { destroy() {} } }
		return Promise.resolve(this)
	})
	t.mock.method(sql.Transaction.prototype, 'commit', () => Promise.resolve())
	t.mock.method(sql.Transaction.prototype, 'rollback', () => Promise.resolve())
	t.mock.method(sql.Request.prototype, 'batch', function (this: sql.Request) {
		const col = { v: { name: 'v', type: sql.Int, length: 4, scale: undefined, precision: 10 } }
		return new Promise((resolve) => {
			setImmediate(() => {
				const tedious = new EventEmitter()
				;(this as unknown as { _setCurrentRequest: (r: unknown) => void })._setCurrentRequest(tedious)
				tedious.emit('done', undefined) // SET NOCOUNT ON: no count
				this.emit('recordset', col)
				this.emit('row', { v: 1 })
				tedious.emit('done', undefined) // SELECT: count suppressed by NOCOUNT ON
				tedious.emit('done', undefined) // SET NOCOUNT OFF: no count
				tedious.emit('done', 1)         // UPDATE: affected 1
				this.emit('done', { rowsAffected: [1] })
				resolve({ recordset: [{ v: 1 }], recordsets: [[{ v: 1 }]], rowsAffected: [1] })
			})
		})
	})

	mockTranCountOne(t)
	const adapter = new MssqlAdapter(conn)
	const r = await bounded(adapter.execTxDynamic(async (exec) => {
		return (await exec('SET NOCOUNT ON; SELECT v FROM t; SET NOCOUNT OFF; UPDATE b SET x = 2', [])).rowsAffected
	}), 'the full NOCOUNT stream transaction to settle')
	assert.equal(r.ok, true, r.ok ? '' : r.error.message)
	if (r.ok) assert.equal(r.result, 1, 'the UPDATE count survives the NOCOUNT-suppressed SELECT')
})

// review4 §3.2: execTxDynamic<T> returns the callback's resolved value as the result, so
// a value computed inside the transaction no longer needs a closure to escape.
test('execTxDynamic returns the callback value as result', async (t) => {
	t.mock.method(sql.ConnectionPool.prototype, 'connect', function (this: sql.ConnectionPool) { return Promise.resolve(this) })
	t.mock.method(sql.ConnectionPool.prototype, 'close', () => Promise.resolve())
	t.mock.method(sql.Transaction.prototype, 'begin', function (this: sql.Transaction) {
		;(this as unknown as { _acquiredConnection: unknown })._acquiredConnection = { socket: { destroy() {} } }
		return Promise.resolve()
	})
	t.mock.method(sql.Transaction.prototype, 'commit', () => Promise.resolve())
	t.mock.method(sql.Transaction.prototype, 'rollback', () => Promise.resolve())

	mockTranCountOne(t)
	const adapter = new MssqlAdapter(conn)
	const r = await bounded(adapter.execTxDynamic(async () => 42), 'the callback-value transaction to settle')

	assert.equal(r.ok, true)
	if (r.ok) assert.equal(r.result, 42)
})

// review14 2.1: some mssql releases reject the query() promise on a stream error BEFORE
// the 'done' event frees the connection. The .catch must record the error, not reject —
// rejecting there would run the rollback below on a connection the failed request still
// holds (a deadlock). exec() must reject only after 'done'.
test('execTxDynamic defers exec rejection to the done event, not the query() promise', async (t) => {
	t.mock.method(sql.ConnectionPool.prototype, 'connect', function (this: sql.ConnectionPool) { return Promise.resolve(this) })
	t.mock.method(sql.ConnectionPool.prototype, 'close', () => Promise.resolve())
	t.mock.method(sql.Transaction.prototype, 'begin', function (this: sql.Transaction) {
		;(this as unknown as { _acquiredConnection: unknown })._acquiredConnection = { socket: { destroy() {} } }
		return Promise.resolve()
	})
	t.mock.method(sql.Transaction.prototype, 'commit', () => Promise.resolve())

	let doneFired = false
	let rollbackCalled = false
	let rollbackBeforeDone = false
	t.mock.method(sql.Transaction.prototype, 'rollback', () => {
		rollbackCalled = true
		rollbackBeforeDone = !doneFired
		return Promise.resolve()
	})
	t.mock.method(sql.Request.prototype, 'batch', function (this: sql.Request) {
		return new Promise((_resolve, reject) => {
			// Error event first, then the promise rejects (a release whose promise rejects
			// on error), and only a later tick frees the connection via 'done'.
			setImmediate(() => {
				this.emit('error', new Error('boom'))
				reject(new Error('boom'))
				setImmediate(() => {
					doneFired = true
					this.emit('done', {})
				})
			})
		})
	})

	const adapter = new MssqlAdapter(conn)
	let execRejected = false
	let rejectedBeforeDone = false
	const r = await bounded(adapter.execTxDynamic(async (exec) => {
		try {
			await exec('SELECT 1', [])
		} catch {
			execRejected = true
			rejectedBeforeDone = !doneFired
			throw new Error('callback rethrow')
		}
	}), 'the transaction to settle after the done event')

	assert.equal(execRejected, true, 'the catch inside the callback must actually run')
	assert.equal(rejectedBeforeDone, false, 'exec must reject only after the done event frees the connection')
	assert.equal(rollbackCalled, true, 'the failed callback must trigger a rollback')
	assert.equal(rollbackBeforeDone, false, 'rollback must run only after done, not while the failed request holds the connection')
	assert.equal(r.ok, false)
	if (!r.ok) assert.equal(r.error.kind, 'user')
})

// review-scan0008 #60: some mssql releases reject the query() promise WITHOUT ever
// emitting 'error'; the rejection alone must be recorded (not settle the exec) while the
// connection is still held, and exec() must still wait for 'done' before rejecting — with
// the ORIGINAL rejection message preserved. A suppression that dropped the cause (swallowing
// the query() rejection and reporting a generic error) would pass both earlier scenarios
// but fail this one.
test('execTxDynamic surfaces the query() rejection with its message when done follows without an error event', async (t) => {
	t.mock.method(sql.ConnectionPool.prototype, 'connect', function (this: sql.ConnectionPool) { return Promise.resolve(this) })
	t.mock.method(sql.ConnectionPool.prototype, 'close', () => Promise.resolve())
	t.mock.method(sql.Transaction.prototype, 'begin', function (this: sql.Transaction) {
		;(this as unknown as { _acquiredConnection: unknown })._acquiredConnection = { socket: { destroy() {} } }
		return Promise.resolve()
	})
	t.mock.method(sql.Transaction.prototype, 'commit', () => Promise.resolve())

	let doneFired = false
	let rollbackCalled = false
	let rollbackBeforeDone = false
	t.mock.method(sql.Transaction.prototype, 'rollback', () => {
		rollbackCalled = true
		rollbackBeforeDone = !doneFired
		return Promise.resolve()
	})
	// The query() promise rejects WITHOUT an 'error' event, then 'done' frees the
	// connection a tick later. exec() must record the rejection and wait for 'done'
	// before rejecting, keeping the original message.
	t.mock.method(sql.Request.prototype, 'batch', function (this: sql.Request) {
		return new Promise((_resolve, reject) => {
			setImmediate(() => {
				reject(new Error('boom without error event'))
				setImmediate(() => {
					doneFired = true
					this.emit('done', {})
				})
			})
		})
	})

	const adapter = new MssqlAdapter(conn)
	let execRejected = false
	let rejectedBeforeDone = false
	let execMessage: unknown
	const r = await bounded(adapter.execTxDynamic(async (exec) => {
		try {
			await exec('SELECT 1', [])
		} catch (err) {
			execRejected = true
			rejectedBeforeDone = !doneFired
			execMessage = (err as { message?: unknown }).message
			throw new Error('callback rethrow')
		}
	}), 'the transaction to settle after the done event')

	assert.equal(execRejected, true, 'the catch inside the callback must actually run')
	assert.equal(rejectedBeforeDone, false, 'exec must reject only after the done event frees the connection')
	assert.equal(execMessage, 'boom without error event', 'exec must preserve the original query() rejection message')
	assert.equal(rollbackCalled, true, 'the failed callback must trigger a rollback')
	assert.equal(rollbackBeforeDone, false, 'rollback must run only after done, not while the failed request holds the connection')
	assert.equal(r.ok, false)
	if (!r.ok) assert.equal(r.error.kind, 'user')
})

// review15 2.1: if the driver emits 'error' (or rejects query()) but never emits
// 'done', exec() must not hang forever. A short fallback rips the socket and rejects
// with 'query', so the transaction ends instead of stranding the connection.
test('execTxDynamic rejects via fallback when done never follows the stream error', async (t) => {
	let destroyed = 0
	t.mock.method(sql.ConnectionPool.prototype, 'connect', function (this: sql.ConnectionPool) { return Promise.resolve(this) })
	t.mock.method(sql.ConnectionPool.prototype, 'close', () => Promise.resolve())
	t.mock.method(sql.Transaction.prototype, 'begin', function (this: sql.Transaction) {
		;(this as unknown as { _acquiredConnection: unknown })._acquiredConnection = {
			socket: { destroy: () => { destroyed += 1 } },
		}
		return Promise.resolve()
	})
	t.mock.method(sql.Transaction.prototype, 'rollback', () => Promise.resolve())
	t.mock.method(sql.Transaction.prototype, 'commit', () => Promise.resolve())

	// Track ACTIVE watchdog handles: setTimeout arms, clearTimeout disarms. Only the
	// currently-armed handle may be fired — firing a cleared one would test nothing.
	const armed: Array<{ fn: () => void }> = []
	const setT = t.mock.method(globalThis, 'setTimeout', (fn: () => void) => {
		const handle = { fn }
		armed.push(handle)
		return handle
	})
	const clearT = t.mock.method(globalThis, 'clearTimeout', (h: unknown) => {
		const i = armed.indexOf(h as { fn: () => void })
		if (i !== -1) armed.splice(i, 1)
	})

	// The watchdog is armed at send and re-armed on 'error'; firing it before the error
	// event is emitted would test a silent-from-start statement, not "done never follows
	// the error". Drive the error from the test and verify the re-arm actually replaced
	// the send-time handle — a bare `armed.length === 1` would also pass if the error
	// handler never re-armed at all (the send-time handle would still sit there).
	let savedReq!: sql.Request
	t.mock.method(sql.Request.prototype, 'batch', function (this: sql.Request) {
		// The statement fails and the driver never emits 'done' (it never releases the
		// connection), leaving the transaction borrowed forever without the fallback.
		savedReq = this
		return new Promise(() => {}) // never settles
	})

	const adapter = new MssqlAdapter(conn)
	// Signal from the callback's finally: p settling alone does not prove the callback
	// finished — the driver-level query() promise never settles — so wait for this signal
	// (with an independent bound) and for the watchdog timers to drain before the mocks
	// are restored below.
	let callbackDone!: () => void
	const callbackDoneP = new Promise<void>((resolve) => { callbackDone = resolve })
	const p = adapter.execTxDynamic(async (exec) => {
		try {
			await exec('SELECT 1', [])
		} finally {
			callbackDone()
		}
	})
	p.catch(() => {}) // handled at launch: the result await comes only after the barrier waits

	let caught: unknown
	let failed = false
	try {
		await waitFor(() => armed.length >= 1, 'the watchdog to be armed at statement send')
		const sendHandle = armed[0]
		savedReq.emit('error', new Error('boom'))
		// The error re-armed the watchdog: the send-time handle was cleared and a fresh one
		// armed, so exactly one active handle remains — fire that one, not a stale reference.
		assert.equal(armed.length, 1, 'the error must re-arm, leaving exactly one active handle')
		assert.ok(!armed.includes(sendHandle), 'the send-time handle must be cleared by the re-arm')
		assert.notEqual(armed[0], sendHandle, 'a fresh handle must be armed in place of the send-time one')
		// Fire the currently-armed fallback; a fired timer is no longer active, so model that
		// before invoking it and assert nothing re-arms afterwards.
		const active = armed[0]
		armed.splice(0, 1)
		active.fn()
		const r = await bounded(p, 'the fallback to settle the exec')

		assert.equal(r.ok, false)
		if (!r.ok) assert.equal(r.error.kind, 'query')
		assert.equal(destroyed, 1, 'the fallback must rip the socket so pool.close() can free it')
		await bounded(callbackDoneP, 'the callback to finish after the fallback')
		assert.equal(armed.length, 0, 'no watchdog timer may remain after the fallback settles')
	} catch (err) {
		failed = true
		caught = err
	} finally {
		// Separately bound the callback's exit so the mocks are never restored under a
		// still-running exec; a cleanup wait failure is secondary to the assertion error.
		await bounded(callbackDoneP, 'the callback to finish after the fallback').catch(() => {})
		setT.mock.restore()
		clearT.mock.restore()
	}
	if (failed) throw caught
})

// review16 2.1 (part 1): the done-watchdog window must follow the transaction's own
// deadline, not a fixed 1s — a fixed 1s ripped the socket out from under a still-running
// batch whose 'done' only arrived later. With a deadline the watchdog must not fire
// earlier than the deadline itself.
test('execTxDynamic watchdog window follows the transaction deadline, not a fixed 1s', async (t) => {
	t.mock.method(sql.ConnectionPool.prototype, 'connect', function (this: sql.ConnectionPool) { return Promise.resolve(this) })
	t.mock.method(sql.ConnectionPool.prototype, 'close', () => Promise.resolve())
	t.mock.method(sql.Transaction.prototype, 'begin', function (this: sql.Transaction) {
		;(this as unknown as { _acquiredConnection: unknown })._acquiredConnection = { socket: { destroy() {} } }
		return Promise.resolve()
	})
	t.mock.method(sql.Transaction.prototype, 'rollback', () => Promise.resolve())
	t.mock.method(sql.Transaction.prototype, 'commit', () => Promise.resolve())

	// Track ACTIVE timer handles (armed minus cleared): the deadline and the watchdog
	// must be disarmed on teardown, so mocking clearTimeout too is what models that
	// disarm — leaving the real clearTimeout in place would not observe the mock's plain
	// `{ fn }` descriptors at all.
	const delays: number[] = []
	const armed: Array<{ fn: () => void }> = []
	const setT = t.mock.method(globalThis, 'setTimeout', (fn: () => void, delay?: number) => {
		delays.push(delay as number)
		const handle = { fn }
		armed.push(handle)
		return handle
	})
	const clearT = t.mock.method(globalThis, 'clearTimeout', (h: unknown) => {
		const i = armed.indexOf(h as { fn: () => void })
		if (i !== -1) armed.splice(i, 1)
	})

	// The error is driven from the test (savedReq) so the send-time watchdog and the
	// re-armed one can be observed separately; the statement never 'done's.
	let savedReq!: sql.Request
	t.mock.method(sql.Request.prototype, 'batch', function (this: sql.Request) {
		savedReq = this
		return new Promise(() => {}) // never settles — the watchdog is the only way out
	})

	const adapter = new MssqlAdapter(conn)
	// The transaction hangs on a statement that never 'done's, so keep the promise and
	// abort it after the delay check to settle it before restoring the mocks. p settling
	// alone does not prove the callback's own exec() finished, so signal the callback's
	// exit and wait for it (bounded) before the mocks are restored.
	const controller = new AbortController()
	let callbackDone!: () => void
	const callbackDoneP = new Promise<void>((resolve) => { callbackDone = resolve })
	const p = adapter.execTxDynamic(async (exec) => {
		try {
			await exec('SELECT 1', [])
		} finally {
			callbackDone()
		}
	}, 5000, controller.signal)
	p.catch(() => {}) // handled at launch: the result await comes only after the barrier waits

	let caught: unknown
	let failed = false
	try {
		// The deadline timer (armed by withTxTimeout) and then the watchdog both go through
		// setTimeout; wait until both are armed (armed[0] = deadline, armed[1] = watchdog).
		await waitFor(() => armed.length >= 2, 'the deadline and the watchdog to be armed at statement send')
		const sendHandle = armed[1]
		assert.ok(!delays.includes(1000), 'the watchdog must not use a fixed 1s window')
		// delays[0] is withTxTimeout's own deadline timer (also 5000); assert the second
		// timer (the send-time watchdog) specifically — a bare includes() would pass on the
		// deadline alone even if the watchdog window were wrong.
		assert.equal(delays[1], 5000, 'the send-time watchdog must use the transaction deadline (5000ms)')

		// Drive the error from the test and verify the re-arm replaces the send-time
		// watchdog with a fresh one using the SAME deadline — the re-arm must not fall back
		// to the fixed 1s window.
		savedReq.emit('error', new Error('boom'))
		await waitFor(() => armed.length === 2 && armed[1] !== sendHandle, 'the error to re-arm the watchdog')
		assert.equal(delays[2], 5000, 'the error re-arm must also use the transaction deadline (5000ms)')
	} catch (err) {
		failed = true
		caught = err
	}

	// Settle the hanging transaction, await the callback's exit, then restore the mocks.
	// The restore lives in its own finally so a failing bounded wait or assert above cannot
	// skip it; a cleanup wait failure is secondary to the assertion error.
	let cleanupErr: unknown
	let cleanupFailed = false
	try {
		controller.abort(new Error('cancel'))
		const r = await bounded(p, 'the aborted transaction to settle')
		assert.equal(r.ok, false)
		await bounded(callbackDoneP, 'the callback to finish after the abort')
	} catch (err) {
		cleanupFailed = true
		cleanupErr = err
	} finally {
		setT.mock.restore()
		clearT.mock.restore()
	}

	if (failed) {
		if (cleanupFailed) {
			const cause = cleanupErr instanceof Error ? cleanupErr.message : String(cleanupErr)
			if (caught instanceof Error) caught.message += `; transaction cleanup also failed: ${cause}`
			else caught = new Error(`${String(caught)}; transaction cleanup also failed: ${cause}`)
		}
		throw caught
	}
	if (cleanupFailed) throw cleanupErr
})

// review16 2.1 (part 2): a statement-level error does not stop the batch, so the watchdog
// must be re-armed by the liveness events that follow (recordset/row/rowsaffected) instead
// of firing after a fixed delay armed on 'error' alone.
test('execTxDynamic re-arms the watchdog on liveness events', async (t) => {
	let destroyed = 0
	t.mock.method(sql.ConnectionPool.prototype, 'connect', function (this: sql.ConnectionPool) { return Promise.resolve(this) })
	t.mock.method(sql.ConnectionPool.prototype, 'close', () => Promise.resolve())
	t.mock.method(sql.Transaction.prototype, 'begin', function (this: sql.Transaction) {
		;(this as unknown as { _acquiredConnection: unknown })._acquiredConnection = {
			socket: { destroy: () => { destroyed += 1 } },
		}
		return Promise.resolve()
	})
	t.mock.method(sql.Transaction.prototype, 'rollback', () => Promise.resolve())
	t.mock.method(sql.Transaction.prototype, 'commit', () => Promise.resolve())

	// Track every arm and clear as distinct handles, and derive the ACTIVE set (armed
	// minus cleared): re-arming on each liveness event must replace (clear) the previous
	// timer, and 'done' must clear the last one so no timer outlives the exec.
	const armedAll: Array<{ fn: () => void }> = []
	const clearedAll: unknown[] = []
	const active = new Set<unknown>()
	const setT = t.mock.method(globalThis, 'setTimeout', (fn: () => void) => {
		const handle = { fn }
		armedAll.push(handle)
		active.add(handle)
		return handle
	})
	const clearT = t.mock.method(globalThis, 'clearTimeout', (h: unknown) => {
		clearedAll.push(h)
		active.delete(h)
	})

	// Emit each event on its own turn and signal it, so the test can assert the active
	// handle AFTER EVERY event (replaced = previous cleared, fresh armed) instead of
	// only once after 'done'.
	const order = ['error', 'recordset', 'row', 'rowsaffected', 'done'] as const
	const emitted: Array<() => void> = []
	const advance: Array<() => void> = []
	const emittedP: Array<Promise<void>> = []
	const advanceP: Array<Promise<void>> = []
	for (let i = 0; i < order.length; i++) {
		let e!: () => void
		emittedP.push(new Promise<void>((r) => { e = r }))
		emitted.push(() => e())
		let a!: () => void
		advanceP.push(new Promise<void>((r) => { a = r }))
		advance.push(() => a())
	}

	let resolveQuery!: (v: unknown) => void
	// Save the generator promise: opening the advance barriers only lets it continue, but
	// it still emits the remaining events and resolves query() on later setImmediates. The
	// failure path must await its completion (bounded) before the mocks are restored, or a
	// late event hits already-restored mocks. generatorFailure is a derived promise that
	// rejects as soon as the generator does (e.g. a throw from req.emit()); the event waits
	// below race against it so the generator's own error surfaces instead of a timeout on a
	// never-emitted event, and the immediate .catch keeps that rejection "handled" until an
	// await reaches it.
	let generator!: Promise<void>
	// generatorFailure is ONE error promise created BEFORE the transaction starts. The event
	// waits below (including the first waitFor race) are built before query() runs, so they
	// capture the value of this binding at build time — reassigning a derived promise inside
	// query() would not update a race that already holds the old (never-settling) promise.
	// Reject this single deferred from the generator's error handler instead, so every race
	// rejects with the generator's own error as soon as it fails.
	let rejectGeneratorFailure!: (err: unknown) => void
	const generatorFailure = new Promise<never>((_, reject) => { rejectGeneratorFailure = reject })
	// Mark it handled, or an early generator failure (before the first race below) surfaces
	// as an unhandledRejection while only a barrier timeout is reported.
	generatorFailure.catch(() => {})
	t.mock.method(sql.Request.prototype, 'batch', function (this: sql.Request) {
		const req = this
		const events: Array<() => void> = [
			() => req.emit('error', new Error('constraint violated')),
			() => req.emit('recordset', {}),
			() => req.emit('row', { v: 1 }),
			() => req.emit('rowsaffected', 1), // the SELECT's own count — dropped by the tracker
			() => req.emit('done', {}),
		]
		generator = (async () => {
			for (let i = 0; i < events.length; i++) {
				await new Promise((r) => setImmediate(r))
				events[i]()
				emitted[i]()
				if (i < events.length - 1) await advanceP[i]
			}
			resolveQuery({})
		})()
		// Surface a generator failure through the pre-created deferred, never a reassignment:
		// the races below already hold a reference to generatorFailure and must reject with
		// the generator's own error instead of timing out on a never-emitted event. The catch
		// also keeps the generator's rejection handled (it returns undefined).
		generator.catch(rejectGeneratorFailure)
		return new Promise((resolve) => { resolveQuery = resolve })
	})

	const adapter = new MssqlAdapter(conn)
	const controller = new AbortController()
	const p = adapter.execTxDynamic(async (exec) => {
		await exec('UPDATE t SET x = 1; SELECT 1', [])
	}, undefined, controller.signal)
	p.catch(() => {}) // handled at launch: the result await comes only after the barrier waits

	// Drive the event stream and assert the active timer after every event. Any failure
	// must unblock the generator and cancel the transaction, or the generator parks on
	// advanceP[i] and query() never settles while the mocked watchdog cannot fire alone.
	let caught: unknown
	let failed = false
	try {
		// After send the watchdog is armed once (no 'done' yet). Race the wait against the
		// generator's failure so an early throw surfaces here instead of as a barrier timeout
		// (the generator can fail before any event is emitted).
		await bounded(Promise.race([waitFor(() => active.size === 1, 'the watchdog to be armed at statement send'), generatorFailure]), 'the watchdog to be armed at statement send')
		let prevActive = active.values().next().value as unknown

		// A bare execTxDynamic (no deadline) arms a BEGIN fallback watchdog before the
		// statement watchdog (mssql #11): it is armed and cleared before the send, so the
		// statement's clears start at clearedAll[baseCleared] and its arms at
		// armedAll[baseArmed - 1]. Capture the baselines here (send already armed).
		const baseArmed = armedAll.length
		const baseCleared = clearedAll.length

		// After EACH event the active timer must be replaced: the previous one cleared and a
		// fresh one armed — assert per-event, not once after 'done'. Race each event wait
		// against the generator's failure so a throw from req.emit() surfaces here instead
		// of timing out on a never-emitted event.
		for (let i = 0; i < order.length - 1; i++) {
			await bounded(Promise.race([emittedP[i], generatorFailure]), `the ${order[i]} event to be emitted`)
			assert.equal(active.size, 1, `after ${order[i]}: exactly one active watchdog handle must remain`)
			const current = active.values().next().value as unknown
			assert.notEqual(current, prevActive, `after ${order[i]}: a fresh handle must be armed in place of the previous one`)
			assert.equal(clearedAll[baseCleared + i], prevActive, `after ${order[i]}: the previously active handle must be the one cleared`)
			prevActive = current
			advance[i]()
		}

		// 'done' must clear the last timer so none outlives the exec.
		await bounded(Promise.race([emittedP[order.length - 1], generatorFailure]), 'the done event to be emitted')
		assert.equal(active.size, 0, 'after done: no active watchdog timer may remain')
		// Arm at send + re-arm on error, recordset, row and rowsaffected = 5 statement arms,
		// excluding the BEGIN fallback watchdog (one arm before the send). Each re-arm clears
		// the previous handle, and 'done' clears the last: the statement clears must mirror
		// the statement arms exactly (no active timer remains). Assert HERE, before the
		// transaction settles: boundedRollback arms its own timer afterwards, which is a
		// rollback bound, not the watchdog, and must not be counted as a liveness re-arm.
		assert.equal(armedAll.length - baseArmed + 1, 5, `send + error + recordset + row + rowsaffected must each arm; got ${armedAll.length - baseArmed + 1}`)
		assert.deepEqual(clearedAll.slice(baseCleared), armedAll.slice(baseArmed - 1), 'each re-arm must clear the previous timer and done must clear the last')

		// Await the transaction result in the SAME protected block as the event checks: if
		// the events all passed but this wait times out, the failure must still cancel the
		// stuck transaction and wait for its cleanup below — not fall through to the finally
		// that would restore the mocks under a still-running transaction.
		const r = await bounded(p, 'the transaction to settle after done')
		// The statement error is still reported, but the connection must not be torn down:
		// 'done' arrived naturally and rollback ran on a healthy connection.
		assert.equal(r.ok, false)
		if (!r.ok) assert.equal(r.error.kind, 'query')
		assert.equal(destroyed, 0, 'the watchdog must not fire while the batch keeps emitting liveness events')
	} catch (err) {
		failed = true
		caught = err
	} finally {
		// Unblock the generator on every path, so a failed per-event assertion never
		// leaves query() unsettled. On the success path the generator has already emitted
		// 'done' and resolved query(), so this is a no-op there.
		for (const a of advance) a()
	}

	// On ANY failure (event checks OR the result wait) cancel the stuck transaction and
	// bounded-wait for its cleanup, keeping the primary assertion error; on success 'done'
	// settled the transaction with the recorded statement error (kind 'query'), so there is
	// no abort and the waits below are no-ops.
	try {
		if (failed) controller.abort(new Error('cancel'))
		// The generator was unblocked by the finally above but still finishes on later
		// setImmediates; bound both waits so the mocks are never restored under a
		// still-running stream or transaction, keeping the primary error as primary.
		await bounded(p, 'the transaction to settle').catch(() => {})
		await bounded(generator, 'the query generator to finish').catch(() => {})
	} finally {
		// Restore the mocks on every path; the transaction waits above are bounded so the
		// mocks are never restored under a still-running background task.
		setT.mock.restore()
		clearT.mock.restore()
	}

	if (failed) throw caught
})

// review16 2.2: after the watchdog tears the socket down, the rollback in the catch must
// be skipped — running it on the dead socket would (with no deadline to bound it) hang.
test('execTxDynamic skips rollback after the watchdog tears the socket down', async (t) => {
	let destroyed = 0
	let rollbacks = 0
	t.mock.method(sql.ConnectionPool.prototype, 'connect', function (this: sql.ConnectionPool) { return Promise.resolve(this) })
	t.mock.method(sql.ConnectionPool.prototype, 'close', () => Promise.resolve())
	t.mock.method(sql.Transaction.prototype, 'begin', function (this: sql.Transaction) {
		;(this as unknown as { _acquiredConnection: unknown })._acquiredConnection = {
			socket: { destroy: () => { destroyed += 1 } },
		}
		return Promise.resolve()
	})
	t.mock.method(sql.Transaction.prototype, 'rollback', () => { rollbacks += 1; return Promise.resolve() })
	t.mock.method(sql.Transaction.prototype, 'commit', () => Promise.resolve())

	// Track ACTIVE watchdog handles: setTimeout arms, clearTimeout disarms. Only the
	// currently-armed handle may be fired — firing a cleared one would test nothing.
	const armed: Array<{ fn: () => void }> = []
	const setT = t.mock.method(globalThis, 'setTimeout', (fn: () => void) => {
		const handle = { fn }
		armed.push(handle)
		return handle
	})
	const clearT = t.mock.method(globalThis, 'clearTimeout', (h: unknown) => {
		const i = armed.indexOf(h as { fn: () => void })
		if (i !== -1) armed.splice(i, 1)
	})

	// Firing the watchdog before the error is emitted would test a silent-from-start
	// statement, not "done never follows the error". Drive the error from the test and
	// verify the re-arm actually replaced the send-time handle.
	let savedReq!: sql.Request
	t.mock.method(sql.Request.prototype, 'batch', function (this: sql.Request) {
		savedReq = this
		return new Promise(() => {}) // never emits 'done' — the watchdog fires
	})

	const adapter = new MssqlAdapter(conn)
	const p = adapter.execTxDynamic(async (exec) => {
		await exec('SELECT 1', [])
	})
	p.catch(() => {}) // handled at launch: the result await comes only after the barrier waits

	let watchdogFired = false
	// Fire the currently-armed watchdog: remove the handle from the active list BEFORE
	// invoking its callback, so a throw from the callback cannot leave the handle in the
	// list for the cleanup below to fire a second time.
	const fireWatchdog = (): void => {
		const handle = armed.shift()
		if (!handle) return
		watchdogFired = true
		handle.fn()
	}
	let caught: unknown
	let failed = false
	try {
		await waitFor(() => armed.length >= 1, 'the watchdog to be armed at statement send')
		const sendHandle = armed[0]
		savedReq.emit('error', new Error('boom'))
		assert.equal(armed.length, 1, 'the error must re-arm, leaving exactly one active handle')
		assert.ok(!armed.includes(sendHandle), 'the send-time handle must be cleared by the re-arm')
		fireWatchdog() // fire the currently-armed watchdog (removed from the active list first)

		const r = await bounded(p, 'the watchdog to settle the exec')
		assert.equal(r.ok, false)
		if (!r.ok) assert.equal(r.error.kind, 'query')
		assert.equal(destroyed, 1, 'the watchdog must rip the socket')
		assert.equal(rollbacks, 0, 'rollback must be skipped on a socket the watchdog already tore down')
	} catch (err) {
		failed = true
		caught = err
	}

	// Fire the still-armed watchdog if an assertion above threw before it fired, so the
	// transaction settles; bound the wait for p with the real timer. The callback fire and
	// bounded wait are best-effort cleanup: a throw from either must not skip the mock
	// restore nor replace the primary assertion failure, so capture it as a secondary
	// cleanup failure and restore in a separate finally that runs on every path.
	let cleanupErr: unknown
	let cleanupFailed = false
	try {
		if (!watchdogFired) fireWatchdog()
		await bounded(p, 'the watchdog to settle the exec').catch(() => {})
	} catch (err) {
		cleanupFailed = true
		cleanupErr = err
	} finally {
		setT.mock.restore()
		clearT.mock.restore()
	}

	if (failed) {
		if (cleanupFailed) {
			const cause = cleanupErr instanceof Error ? cleanupErr.message : String(cleanupErr)
			if (caught instanceof Error) caught.message += `; watchdog cleanup also failed: ${cause}`
			else caught = new Error(`${String(caught)}; watchdog cleanup also failed: ${cause}`)
		}
		throw caught
	}
	if (cleanupFailed) throw cleanupErr
})

// review16 2.3: when the callback swallows the watchdog error and returns normally, the
// transaction must still surface the original watchdog error (not commit on a dead
// socket), and a subsequent exec() inside the callback must reject with that error
// without touching the driver again.
test('execTxDynamic surfaces the watchdog error when the callback swallows it', async (t) => {
	let destroyed = 0
	let commits = 0
	t.mock.method(sql.ConnectionPool.prototype, 'connect', function (this: sql.ConnectionPool) { return Promise.resolve(this) })
	t.mock.method(sql.ConnectionPool.prototype, 'close', () => Promise.resolve())
	t.mock.method(sql.Transaction.prototype, 'begin', function (this: sql.Transaction) {
		;(this as unknown as { _acquiredConnection: unknown })._acquiredConnection = {
			socket: { destroy: () => { destroyed += 1 } },
		}
		return Promise.resolve()
	})
	t.mock.method(sql.Transaction.prototype, 'rollback', () => Promise.resolve())
	t.mock.method(sql.Transaction.prototype, 'commit', () => { commits += 1; return Promise.resolve() })

	// Track ACTIVE watchdog handles: setTimeout arms, clearTimeout disarms. Fire only the
	// currently-armed handle after the error re-arms it.
	const armed: Array<{ fn: () => void }> = []
	const setT = t.mock.method(globalThis, 'setTimeout', (fn: () => void) => {
		const handle = { fn }
		armed.push(handle)
		return handle
	})
	const clearT = t.mock.method(globalThis, 'clearTimeout', (h: unknown) => {
		const i = armed.indexOf(h as { fn: () => void })
		if (i !== -1) armed.splice(i, 1)
	})

	// The statement fails with a driver error carrying a real code, then never 'done's:
	// the watchdog tears the socket down and must propagate that error's message and code.
	let queryCalls = 0
	let savedReq!: sql.Request
	t.mock.method(sql.Request.prototype, 'batch', function (this: sql.Request) {
		queryCalls += 1
		savedReq = this
		return new Promise(() => {}) // never emits 'done' — the watchdog fires
	})

	const adapter = new MssqlAdapter(conn)
	// Capture each exec's outcome instead of swallowing it in an empty catch, so the
	// second exec is proven to reject with the SAME watchdog error the first saw, and the
	// transaction result is proven to carry that error's message and code (not just kind).
	let exec1Error: unknown
	let exec2Error: unknown
	let callbackDone!: () => void
	const callbackDoneP = new Promise<void>((resolve) => { callbackDone = resolve })
	const p = adapter.execTxDynamic(async (exec) => {
		try {
			try { await exec('SELECT 1', []) } catch (err) { exec1Error = err }
			// A second exec after the watchdog tore the socket down must reject with the
			// same error without running a statement on the dead connection.
			try { await exec('SELECT 2', []) } catch (err) { exec2Error = err }
			return 'recovered'
		} finally {
			callbackDone()
		}
	})
	p.catch(() => {}) // handled at launch: the result await comes only after the barrier waits

	let caught: unknown
	let failed = false
	try {
		await waitFor(() => armed.length >= 1, 'the watchdog to be armed at statement send')
		const sendHandle = armed[0]
		savedReq.emit('error', Object.assign(new Error('constraint violated'), { number: 2627 }))
		assert.equal(armed.length, 1, 'the error must re-arm the watchdog, leaving one active handle')
		assert.ok(!armed.includes(sendHandle), 'the send-time handle must be cleared by the re-arm')
		// Fire the active watchdog; a fired timer is no longer active, so model that before
		// invoking it and assert nothing re-arms afterwards.
		const active = armed[0]
		armed.splice(0, 1)
		active.fn() // the first exec rejects, the callback swallows it

		const r = await bounded(p, 'the watchdog to settle the exec')
		assert.equal(r.ok, false)
		if (!r.ok) {
			assert.equal(r.error.kind, 'query')
			assert.equal(r.error.message, 'constraint violated')
			assert.equal(r.error.code, '2627')
		}
		assert.equal(exec2Error, exec1Error, 'the second exec must reject with the same watchdog error')
		if (!r.ok) assert.equal(exec1Error, r.error, 'the transaction must surface the very watchdog error the exec rejected with')
		assert.equal(destroyed, 1, 'the watchdog must rip the socket')
		assert.equal(commits, 0, 'the transaction must not commit after the watchdog tore the socket down')
		assert.equal(queryCalls, 1, 'the second exec must reject before reaching the driver')
		await bounded(callbackDoneP, 'the callback to finish after the watchdog')
		assert.equal(armed.length, 0, 'no watchdog timer may remain after the watchdog tears the socket down')
	} catch (err) {
		failed = true
		caught = err
	} finally {
		// Separately bound the callback's exit so the mocks are never restored under a
		// still-running callback; a cleanup wait failure is secondary to the assertion error.
		await bounded(callbackDoneP, 'the callback to finish after the watchdog').catch(() => {})
		setT.mock.restore()
		clearT.mock.restore()
	}
	if (failed) throw caught
})

// review17 2.2: an abort must clear the watchdog — otherwise the timer outlives the
// exec (up to windowMs) and holds the event loop after the transaction already
// settled (the same class review9 2.2 fixed for armCommitDeadline).
test('execTxDynamic clears the watchdog when the signal aborts mid-exec', async (t) => {
	let destroyed = 0
	t.mock.method(sql.ConnectionPool.prototype, 'connect', function (this: sql.ConnectionPool) { return Promise.resolve(this) })
	t.mock.method(sql.ConnectionPool.prototype, 'close', () => Promise.resolve())
	t.mock.method(sql.Transaction.prototype, 'begin', function (this: sql.Transaction) {
		;(this as unknown as { _acquiredConnection: unknown })._acquiredConnection = {
			socket: { destroy: () => { destroyed += 1 } },
		}
		return Promise.resolve()
	})
	t.mock.method(sql.Transaction.prototype, 'rollback', () => Promise.resolve())
	t.mock.method(sql.Transaction.prototype, 'commit', () => Promise.resolve())

	// No deadline: the watchdog is the only timer armed (windowMs = the 15s fallback),
	// so the deadline timer does not crowd the captured handles. Track ACTIVE handles
	// (armed minus cleared) so a late re-arm after the abort is caught.
	const armed: Array<{ fn: () => void }> = []
	const setT = t.mock.method(globalThis, 'setTimeout', (fn: () => void) => {
		const handle = { fn }
		armed.push(handle)
		return handle
	})
	const clearT = t.mock.method(globalThis, 'clearTimeout', (h: unknown) => {
		const i = armed.indexOf(h as { fn: () => void })
		if (i !== -1) armed.splice(i, 1)
	})

	let savedReq!: sql.Request
	t.mock.method(sql.Request.prototype, 'batch', function (this: sql.Request) {
		savedReq = this
		return new Promise(() => {}) // never emits 'done' — only abort can settle it
	})

	const adapter = new MssqlAdapter(conn)
	const controller = new AbortController()
	// Signal from the callback's finally: the abort settles p (the external call) but does
	// not prove the callback's own exec() has finished — a regression could leave it
	// running while the watchdog is already disarmed. Wait for this signal before the
	// late-'error' check so the test distinguishes a settled exec from a still-running one.
	let callbackDone!: () => void
	const callbackDoneP = new Promise<void>((resolve) => { callbackDone = resolve })
	const p = adapter.execTxDynamic(async (exec) => {
		try {
			await exec('SELECT 1', [])
		} finally {
			callbackDone()
		}
	}, undefined, controller.signal)
	p.catch(() => {}) // handled at launch: the result await comes only after the barrier waits

	let caught: unknown
	let failed = false
	try {
		await waitFor(() => armed.length >= 1, 'the watchdog to be armed at statement send')
		controller.abort(new Error('cancel'))

		const r = await bounded(p, 'the abort to settle the exec')
		assert.equal(r.ok, false)
		if (!r.ok) assert.equal(r.error.kind, 'aborted')
		assert.equal(destroyed, 1, 'abort must tear the socket down')
		await bounded(callbackDoneP, 'the callback to finish after the abort')

		// Emit the late 'error' explicitly AFTER the abort already settled — the late
		// armWatchdog must not re-arm once the exec has settled, so no watchdog may outlive it.
		savedReq.emit('error', new Error('boom'))
		assert.equal(armed.length, 0, 'no active watchdog timer may outlive the exec after the late error')
	} catch (err) {
		failed = true
		caught = err
	} finally {
		// Abort on every path (an assertion above may have thrown before the abort): the
		// exec and its callback must settle before the mocks are restored, or a still-running
		// callback would keep arming watchdogs through the mocked timers. A cleanup wait
		// failure is secondary to the assertion error, so both are swallowed here.
		controller.abort(new Error('cancel'))
		await bounded(p, 'the abort to settle the exec').catch(() => {})
		await bounded(callbackDoneP, 'the callback to finish after the abort').catch(() => {})
		setT.mock.restore()
		clearT.mock.restore()
	}
	if (failed) throw caught
})

// review18 2.1: the watchdog was armed only on liveness events, so a statement silent
// from the very first moment (a dead socket right after send, a WAITFOR with nothing to
// stream) was never cut without a deadline — the timer was never armed. The watchdog must
// be armed at send, covering the statement's whole lifetime.
test('execTxDynamic cuts a statement silent from the start (watchdog armed at send)', async (t) => {
	let destroyed = 0
	t.mock.method(sql.ConnectionPool.prototype, 'connect', function (this: sql.ConnectionPool) { return Promise.resolve(this) })
	t.mock.method(sql.ConnectionPool.prototype, 'close', () => Promise.resolve())
	t.mock.method(sql.Transaction.prototype, 'begin', function (this: sql.Transaction) {
		;(this as unknown as { _acquiredConnection: unknown })._acquiredConnection = {
			socket: { destroy: () => { destroyed += 1 } },
		}
		return Promise.resolve()
	})
	t.mock.method(sql.Transaction.prototype, 'rollback', () => Promise.resolve())
	t.mock.method(sql.Transaction.prototype, 'commit', () => Promise.resolve())

	// No deadline: the watchdog (windowMs = the 15s fallback) is the only timer. The
	// query emits NOTHING and never 'done', so the watchdog is the only way out. Track
	// ACTIVE handles (armed minus cleared) so the disarm on teardown is observable.
	const armed: Array<{ fn: () => void }> = []
	const setT = t.mock.method(globalThis, 'setTimeout', (fn: () => void) => {
		const handle = { fn }
		armed.push(handle)
		return handle
	})
	const clearT = t.mock.method(globalThis, 'clearTimeout', (h: unknown) => {
		const i = armed.indexOf(h as { fn: () => void })
		if (i !== -1) armed.splice(i, 1)
	})

	t.mock.method(sql.Request.prototype, 'batch', function () {
		return new Promise(() => {}) // emits no event, never 'done'
	})

	const adapter = new MssqlAdapter(conn)
	const p = adapter.execTxDynamic(async (exec) => { await exec('SELECT 1', []) })
	p.catch(() => {}) // handled at launch: the result await comes only after the barrier waits

	let caught: unknown
	let failed = false
	// Fire the currently-armed watchdog: remove the handle from the active list BEFORE
	// invoking its callback, so a throw from the callback cannot leave the handle in the
	// list for the cleanup below to fire a second time.
	const fireWatchdog = (): void => {
		const handle = armed.shift()
		if (handle) handle.fn()
	}
	try {
		// waitFor() bounds the wait with an independent wall-clock deadline: the counted
		// loop before could give up early under a loaded event loop (before the timer was
		// registered) and, on a regression, never waited with a diagnosable deadline.
		await waitFor(() => armed.length >= 1, 'the watchdog to be armed at statement send')
		assert.equal(armed.length, 1, 'the watchdog must be armed at statement send, not only after the first event')
		fireWatchdog() // remove the active handle from the list before firing its callback

		const r = await bounded(p, 'the watchdog to settle the silent statement')
		assert.equal(r.ok, false)
		if (!r.ok) assert.equal(r.error.kind, 'query')
		assert.equal(destroyed, 1, 'the watchdog must tear the socket down on a statement silent from the start')
		assert.equal(armed.length, 0, 'no active watchdog timer may remain after the watchdog tears the socket down')
	} catch (err) {
		failed = true
		caught = err
	}

	// Fire the still-armed watchdog if an assertion above threw before it fired, bound the
	// wait for the transaction with the real timer, then restore both mocks. The callback
	// fire and bounded wait are best-effort cleanup: a throw from either must not skip the
	// mock restore nor replace the primary assertion failure, so capture it as a secondary
	// cleanup failure and restore in a separate finally that runs on every path.
	let cleanupErr: unknown
	let cleanupFailed = false
	try {
		if (armed.length > 0) fireWatchdog()
		await bounded(p, 'the watchdog to settle the silent statement').catch(() => {})
	} catch (err) {
		cleanupFailed = true
		cleanupErr = err
	} finally {
		setT.mock.restore()
		clearT.mock.restore()
	}

	if (failed) {
		if (cleanupFailed) {
			const cause = cleanupErr instanceof Error ? cleanupErr.message : String(cleanupErr)
			if (caught instanceof Error) caught.message += `; watchdog cleanup also failed: ${cause}`
			else caught = new Error(`${String(caught)}; watchdog cleanup also failed: ${cause}`)
		}
		throw caught
	}
	if (cleanupFailed) throw cleanupErr
})

// scan-20261205-0012 #12: forceReleaseTx marked the borrow "handled" (releasedConn)
// BEFORE the socket teardown succeeded. When both socket.destroy() and close() threw, the
// connection was never torn down yet the mark was already set, so the begin() settle
// re-release skipped it and pool.close() could wait forever on a connection that was never
// returned. The mark must be set only after exclusion succeeds, and each teardown step must
// be retried, so a later force-release still tears the connection down.
test('forceReleaseTx retries a refused teardown on the begin() settle re-release', async (t) => {
	let destroyed = 0
	let closed = 0
	let released = 0
	// destroy() refuses the first two attempts (both retries of the first force-release
	// during teardown), then succeeds on the re-release; close() always refuses.
	const connObj = {
		socket: { destroy: () => { destroyed += 1; if (destroyed <= 2) throw new Error('destroy refused') } },
		close: () => { closed += 1; throw new Error('close refused') },
	}
	t.mock.method(sql.ConnectionPool.prototype, 'connect', function (this: sql.ConnectionPool) { return Promise.resolve(this) })
	t.mock.method(sql.ConnectionPool.prototype, 'close', () => Promise.resolve())
	t.mock.method(sql.ConnectionPool.prototype as unknown as { release(c: unknown): void }, 'release', () => { released += 1 })
	// begin() acquires its connection and then hangs (BEGIN sent, no answer): the fallback
	// BEGIN watchdog fires and tears the connection down; when begin() later settles, its
	// re-release is the SECOND forceReleaseTx on the same connection.
	let beginResolve!: () => void
	const beginGate = new Promise<void>((resolve) => { beginResolve = resolve })
	t.mock.method(sql.Transaction.prototype, 'begin', function (this: sql.Transaction) {
		;(this as unknown as { _acquiredConnection: unknown })._acquiredConnection = connObj
		return beginGate.then(() => this)
	})

	// Bare execTxDynamic (no deadline): the only timer is the fallback BEGIN watchdog.
	let watchdog!: () => void
	const setT = t.mock.method(globalThis, 'setTimeout', (fn: () => void) => { watchdog = fn; return { fn } })
	const clearT = t.mock.method(globalThis, 'clearTimeout', () => {})

	const adapter = new MssqlAdapter(conn)
	const p = adapter.execTxDynamic(async () => {})
	p.catch(() => {})

	let caught: unknown
	let failed = false
	try {
		await waitFor(() => watchdog !== undefined, 'the BEGIN fallback watchdog to be armed')
		watchdog() // fire it while begin() is still pending
		const r = await bounded(p, 'the hung BEGIN to settle the call')
		assert.equal(r.ok, false)
		if (!r.ok) assert.equal(r.error.kind, 'tx')

		// The first force-release (teardown) already refused destroy twice and close twice.
		// The begin() settle re-release must retry instead of skipping the marked borrow.
		beginResolve()
		await waitFor(() => released > 0, 'the re-release to hand the borrow back')
		assert.equal(destroyed, 3, 'the re-release must retry destroy after the first two attempts refused')
		assert.equal(closed, 2, 'close() must be retried once when it refuses')
		assert.equal(released, 1, 'the borrow must be released exactly once once the teardown succeeds')
	} catch (err) {
		failed = true
		caught = err
	} finally {
		beginResolve()
		setT.mock.restore()
		clearT.mock.restore()
	}
	if (failed) throw caught
})

// scan-20261205-0013 #13: forceReleaseTx marked the borrow "handled" (releasedConn) after
// the socket teardown succeeded but BEFORE pool.release(conn). If release() throws, the mark
// is already set, so the next forceReleaseTx skips the borrow and a background pool.close()
// waits forever. Closing and returning must be tracked separately: after a release() error
// the next call retries the release on the already-closed connection, without closing it a
// second time.
test('forceReleaseTx retries the release without re-closing when release() throws', async (t) => {
	let destroyed = 0
	let released = 0
	// destroy() always succeeds (the socket is torn down on the FIRST force-release); the
	// FIRST pool.release() throws, and the retry succeeds.
	const connObj = {
		socket: { destroy: () => { destroyed += 1 } },
	}
	t.mock.method(sql.ConnectionPool.prototype, 'connect', function (this: sql.ConnectionPool) { return Promise.resolve(this) })
	t.mock.method(sql.ConnectionPool.prototype, 'close', () => Promise.resolve())
	t.mock.method(sql.ConnectionPool.prototype as unknown as { release(c: unknown): void }, 'release', () => {
		released += 1
		if (released === 1) throw new Error('release refused')
	})
	// begin() acquires its connection and then hangs (BEGIN sent, no answer): the fallback
	// BEGIN watchdog fires and tears the connection down; when begin() later settles, its
	// re-release is the SECOND forceReleaseTx on the same connection.
	let beginResolve!: () => void
	const beginGate = new Promise<void>((resolve) => { beginResolve = resolve })
	t.mock.method(sql.Transaction.prototype, 'begin', function (this: sql.Transaction) {
		;(this as unknown as { _acquiredConnection: unknown })._acquiredConnection = connObj
		return beginGate.then(() => this)
	})

	// Bare execTxDynamic (no deadline): the only timer is the fallback BEGIN watchdog.
	let watchdog!: () => void
	const setT = t.mock.method(globalThis, 'setTimeout', (fn: () => void) => { watchdog = fn; return { fn } })
	const clearT = t.mock.method(globalThis, 'clearTimeout', () => {})

	const adapter = new MssqlAdapter(conn)
	const p = adapter.execTxDynamic(async () => {})
	p.catch(() => {})

	let caught: unknown
	let failed = false
	try {
		await waitFor(() => watchdog !== undefined, 'the BEGIN fallback watchdog to be armed')
		watchdog() // fire it while begin() is still pending
		const r = await bounded(p, 'the hung BEGIN to settle the call')
		assert.equal(r.ok, false)
		if (!r.ok) assert.equal(r.error.kind, 'tx')

		// The first force-release (teardown) already destroyed the socket once and then
		// failed release(). The begin() settle re-release must retry release() on the
		// ALREADY-closed connection — without destroying the socket a second time.
		beginResolve()
		await waitFor(() => released >= 2, 'the re-release to hand the borrow back after the refused release')
		assert.equal(destroyed, 1, 'the socket must not be torn down twice')
		assert.equal(released, 2, 'release() must be retried exactly once after the first attempt refused')
	} catch (err) {
		failed = true
		caught = err
	} finally {
		beginResolve()
		setT.mock.restore()
		clearT.mock.restore()
	}
	if (failed) throw caught
})

// scan-20261205-0012 #13: the fallback BEGIN watchdog (no deadline) did not gate a late
// connection issuance. If it fired while begin() was still waiting to borrow its connection,
// teardown() could not see the borrow, and the acquire wrapper only checked signal.aborted —
// so the late borrow was handed to begin() and BEGIN was sent after the caller already held
// the error. The watchdog expiry must be flagged before teardown() and re-checked with the
// signal when the connection is issued, so the late borrow is returned without sending BEGIN.
test('the BEGIN watchdog returns a late borrow without sending BEGIN', async (t) => {
	let begun = 0
	let released = 0
	// acquire() captures its callback and stays pending, simulating a pool with no free slot:
	// begin() is still waiting to borrow when the fallback watchdog fires.
	let lateAcquire!: (err: unknown, connection?: unknown, config?: unknown) => void
	t.mock.method(
		sql.ConnectionPool.prototype as unknown as { acquire(req: unknown, cb: (err: unknown, connection?: unknown, config?: unknown) => void): unknown },
		'acquire',
		(_req: unknown, cb: (err: unknown, connection?: unknown, config?: unknown) => void): unknown => {
			lateAcquire = cb
			return undefined
		},
	)
	t.mock.method(sql.ConnectionPool.prototype as unknown as { release(c: unknown): void }, 'release', () => { released += 1 })
	t.mock.method(sql.ConnectionPool.prototype, 'connect', function (this: sql.ConnectionPool) { return Promise.resolve(this) })
	t.mock.method(sql.ConnectionPool.prototype, 'close', () => Promise.resolve())
	// begin() routes through the adapter's wrapped acquire (installed on the pool instance):
	// only a successful borrow sets _acquiredConnection and "sends" BEGIN (counted by begun).
	t.mock.method(sql.Transaction.prototype, 'begin', function (this: sql.Transaction) {
		return new Promise<sql.Transaction>((resolve, reject) => {
			const parent = (this as unknown as { parent: { acquire(req: unknown, cb: (err: unknown, c?: unknown) => void): unknown } }).parent
			parent.acquire(this, (err, connection) => {
				if (err) return reject(err)
				;(this as unknown as { _acquiredConnection: unknown })._acquiredConnection = connection
				begun += 1
				resolve(this)
			})
		})
	})

	// Bare execTxDynamic (no deadline): the only timer is the fallback BEGIN watchdog.
	let watchdog!: () => void
	const setT = t.mock.method(globalThis, 'setTimeout', (fn: () => void) => { watchdog = fn; return { fn } })
	const clearT = t.mock.method(globalThis, 'clearTimeout', () => {})

	const adapter = new MssqlAdapter(conn)
	const p = adapter.execTxDynamic(async () => {})
	p.catch(() => {})

	let caught: unknown
	let failed = false
	try {
		await waitFor(() => watchdog !== undefined, 'the BEGIN fallback watchdog to be armed')
		watchdog() // fire it while the borrow is still pending
		const r = await bounded(p, 'the watchdog to settle the call')
		assert.equal(r.ok, false)
		if (!r.ok) assert.equal(r.error.kind, 'tx')

		// The late borrow arrives after the caller already holds the error: the wrapper must
		// hand it back and reject begin() WITHOUT sending BEGIN.
		lateAcquire(null, { socket: { destroy() {} } })
		assert.equal(begun, 0, 'BEGIN must not be sent on a late borrow after the watchdog fired')
		assert.equal(released, 1, 'the late borrow must be released back to the pool')
	} catch (err) {
		failed = true
		caught = err
	} finally {
		setT.mock.restore()
		clearT.mock.restore()
	}
	if (failed) throw caught
})

// scan-0014 #6: a borrow issued AFTER the deadline already fired is never captured by the
// transaction — the acquire wrapper hands it back and rejects begin() without setting
// _acquiredConnection, so forceReleaseTx() cannot see it. The wrapper's first hand-back must
// be retried on the begin() settle if pool.release() refuses it, otherwise the background
// pool.close() waits forever on a borrow the caller already abandoned.
test('execTxDynamic retries a refused late-borrow release when the deadline fires mid-acquire', async (t) => {
	let begun = 0
	let releases = 0
	// acquire() captures its callback and stays pending, so begin() is still waiting to
	// borrow when the deadline fires.
	let lateAcquire!: (err: unknown, connection?: unknown, config?: unknown) => void
	t.mock.method(
		sql.ConnectionPool.prototype as unknown as { acquire(req: unknown, cb: (err: unknown, connection?: unknown, config?: unknown) => void): unknown },
		'acquire',
		(_req: unknown, cb: (err: unknown, connection?: unknown, config?: unknown) => void): unknown => {
			lateAcquire = cb
			return undefined
		},
	)
	// The first hand-back (the wrapper, while teardown is already in flight) is refused;
	// the begin() settle retry must hand it back on the second attempt.
	t.mock.method(sql.ConnectionPool.prototype as unknown as { release(c: unknown): void }, 'release', () => {
		releases += 1
		if (releases === 1) throw new Error('release refused')
	})
	t.mock.method(sql.ConnectionPool.prototype, 'connect', function (this: sql.ConnectionPool) { return Promise.resolve(this) })
	t.mock.method(sql.ConnectionPool.prototype, 'close', () => Promise.resolve())
	// begin() routes through the adapter's wrapped acquire: only a successful borrow sets
	// _acquiredConnection and "sends" BEGIN (counted by begun).
	t.mock.method(sql.Transaction.prototype, 'begin', function (this: sql.Transaction) {
		return new Promise<sql.Transaction>((resolve, reject) => {
			const parent = (this as unknown as { parent: { acquire(req: unknown, cb: (err: unknown, c?: unknown) => void): unknown } }).parent
			parent.acquire(this, (err, connection) => {
				if (err) return reject(err)
				;(this as unknown as { _acquiredConnection: unknown })._acquiredConnection = connection
				begun += 1
				resolve(this)
			})
		})
	})

	// The deadline is the FIRST timer armed (withTxTimeout); the begin fallback watchdog is
	// armed only after begin() hangs on the pending borrow. Capture only the first callback.
	let deadlineFn!: () => void
	let armed = 0
	const setT = t.mock.method(globalThis, 'setTimeout', (fn: () => void) => { if (armed === 0) deadlineFn = fn; armed += 1; return { fn } })
	const clearT = t.mock.method(globalThis, 'clearTimeout', () => {})

	const adapter = new MssqlAdapter(conn)
	const p = adapter.execTxDynamic(async () => {}, 50)
	p.catch(() => {})

	let caught: unknown
	let failed = false
	try {
		await waitFor(() => lateAcquire !== undefined, 'begin() to reach the pending borrow')
		deadlineFn() // fire it while begin() is still waiting to borrow
		const r = await bounded(p, 'the deadline to settle the call')
		assert.equal(r.ok, false)
		if (!r.ok) assert.equal(r.error.kind, 'timeout')

		// Let the outer catch attach the begin() settle retry before the borrow arrives, so
		// the rejection handler is already in place when begin() is rejected.
		await new Promise((resolve) => setImmediate(resolve))
		lateAcquire(null, { socket: { destroy() {} } })
		await waitFor(() => releases >= 2, 'the refused hand-back to be retried on the begin() settle')
		assert.equal(begun, 0, 'BEGIN must not be sent on a borrow that arrived after the deadline')
		assert.equal(releases, 2, 'the refused hand-back must be retried exactly once')
	} catch (err) {
		failed = true
		caught = err
	} finally {
		setT.mock.restore()
		clearT.mock.restore()
	}
	if (failed) throw caught
})

// scan-0014 #5: in the ambiguous COMMIT_TIMEOUT branch teardown() hands pool.close() to the
// background but must first drop the abort listener. An external abort landing between
// teardown() and the finally would otherwise re-run teardown() and close the pool a second
// time.
test('an external abort during the COMMIT fallback does not close the pool twice', async (t) => {
	let commitCalled = false
	let closed = 0
	let external!: AbortController
	t.mock.method(sql.ConnectionPool.prototype, 'connect', function (this: sql.ConnectionPool) { return Promise.resolve(this) })
	// close() fires the external abort synchronously on its first invocation, simulating an
	// abort that lands exactly while the background pool.close() is running.
	t.mock.method(sql.ConnectionPool.prototype, 'close', () => {
		closed += 1
		if (closed === 1) external.abort()
		return Promise.resolve()
	})
	t.mock.method(sql.Transaction.prototype, 'begin', function (this: sql.Transaction) { return Promise.resolve(this) })
	t.mock.method(sql.Transaction.prototype, 'commit', function () {
		commitCalled = true
		return new Promise(() => {}) // hangs: the fallback watchdog fires
	})
	t.mock.method(sql.Transaction.prototype, 'rollback', function (this: sql.Transaction) { return Promise.resolve(this) })
	let watchdog!: () => void
	const setT = t.mock.method(globalThis, 'setTimeout', (fn: () => void) => { watchdog = fn; return { fn } })
	const clearT = t.mock.method(globalThis, 'clearTimeout', () => {})

	mockTranCountOne(t)
	const adapter = new MssqlAdapter(conn)
	external = new AbortController()
	const p = adapter.execTxDynamic(async () => {}, undefined, external.signal)
	p.catch(() => {})

	let caught: unknown
	let failed = false
	try {
		await waitFor(() => commitCalled, 'the COMMIT to be sent (and hang)')
		watchdog() // fire the fallback watchdog while COMMIT is in flight
		const r = await bounded(p, 'the external abort to settle the call')
		assert.equal(r.ok, false)
		assert.equal(closed, 1, 'the abort listener must be dropped before the background close so no second close happens')
	} catch (err) {
		failed = true
		caught = err
	} finally {
		setT.mock.restore()
		clearT.mock.restore()
	}
	if (failed) throw caught
})

// scan-20261206-0004 #9: the callback can change the managed transaction's nesting level
// through a raw batch (its own BEGIN TRANSACTION). The adapter's begin() set @@TRANCOUNT to
// 1, so a driver COMMIT now would decrement it from 2 to 1 — NOT committing the callback's
// INSERT — and the closing session would roll the INSERT back while the adapter reports
// success. The adapter must read @@TRANCOUNT on the same connection right before COMMIT and
// refuse success on any unexpected level, tearing the session down so every level rolls back.
test('execTxDynamic refuses COMMIT when the callback left a nested transaction (trancount 2)', async (t) => {
	let destroyed = 0
	let closed = 0
	let commits = 0

	t.mock.method(sql.ConnectionPool.prototype, 'connect', function (this: sql.ConnectionPool) { return Promise.resolve(this) })
	t.mock.method(sql.ConnectionPool.prototype, 'close', () => { closed += 1; return Promise.resolve() })
	t.mock.method(sql.Transaction.prototype, 'begin', function (this: sql.Transaction) {
		;(this as unknown as { _acquiredConnection: unknown })._acquiredConnection = { socket: { destroy() { destroyed += 1 } } }
		return Promise.resolve(this)
	})
	t.mock.method(sql.Transaction.prototype, 'commit', () => { commits += 1; return Promise.resolve() })
	t.mock.method(sql.Transaction.prototype, 'rollback', () => Promise.resolve())
	// The callback's raw batch (BEGIN TRANSACTION + INSERT) runs through batch() and settles.
	t.mock.method(sql.Request.prototype, 'batch', function (this: sql.Request) {
		return new Promise((resolve) => {
			setImmediate(() => {
				const tedious = new EventEmitter()
				;(this as unknown as { _setCurrentRequest: (r: unknown) => void })._setCurrentRequest(tedious)
				tedious.emit('done', 1)
				this.emit('done', { rowsAffected: [1] })
				resolve({ recordset: undefined, rowsAffected: [1] } as never)
			})
		})
	})
	// The pre-COMMIT @@TRANCOUNT probe answers 2: the callback's BEGIN raised the level
	// above the adapter's own begin() (1), so a COMMIT would leave the inner work uncommitted.
	t.mock.method(sql.Request.prototype, 'query', function (this: sql.Request, cmd: string) {
		if (cmd.includes('@@TRANCOUNT')) {
			return Promise.resolve({ recordset: [{ __vv_trancount: 2 }], rowsAffected: [1] } as never)
		}
		return Promise.resolve({ recordset: undefined, rowsAffected: [0] } as never)
	})

	const adapter = new MssqlAdapter(conn)
	const r = await bounded(adapter.execTxDynamic(async (exec) => {
		await exec('BEGIN TRANSACTION; INSERT INTO t VALUES (1)', [])
		return 'success'
	}), 'the nested-transaction refusal to settle')

	assert.equal(r.ok, false, 'success must not be reported over an unexpected nesting level')
	if (r.ok) return
	assert.equal(r.error.kind, 'tx', 'the refusal is a transaction error')
	assert.match(r.error.message, /nesting level 2/, 'the error names the unexpected nesting level')
	assert.equal(commits, 0, 'COMMIT must not be sent when the nesting level is unexpected')
	assert.equal(destroyed, 1, 'the session socket must be destroyed so every level rolls back')
	assert.equal(closed, 1, 'the dedicated pool must be closed')
})

// scan-20261206-0005 #4 (regression, scan-0018 #9): when the pre-COMMIT @@TRANCOUNT probe
// SELECT hangs (the server never answers), its timer used to release only the WAIT — the
// probe SELECT stayed active on the connection, so the driver then refused commit() for that
// active request and the adapter misreported COMMIT_ABORTED as if COMMIT had been sent. The
// fix must tear the session down and fail with the probe error BEFORE entering the COMMIT
// phase (no commit() call, no commit deadline).
test('execTxDynamic tears down and fails before COMMIT when the @@TRANCOUNT probe hangs', async (t) => {
	let destroyed = 0
	let closed = 0
	let commits = 0

	t.mock.method(sql.ConnectionPool.prototype, 'connect', function (this: sql.ConnectionPool) { return Promise.resolve(this) })
	t.mock.method(sql.ConnectionPool.prototype, 'close', () => { closed += 1; return Promise.resolve() })
	t.mock.method(sql.Transaction.prototype, 'begin', function (this: sql.Transaction) {
		;(this as unknown as { _acquiredConnection: unknown })._acquiredConnection = { socket: { destroy() { destroyed += 1 } } }
		return Promise.resolve(this)
	})
	t.mock.method(sql.Transaction.prototype, 'commit', () => { commits += 1; return Promise.resolve() })
	t.mock.method(sql.Transaction.prototype, 'rollback', () => Promise.resolve())
	// The probe SELECT never answers: the @@TRANCOUNT read hangs, so its own timer is the
	// only way out, and the session must be torn down instead of committing over the active
	// request. Record probe entry so the fired timer is proven to be the probe's, not the
	// earlier BEGIN fallback watchdog's.
	let probeStarted = false
	t.mock.method(sql.Request.prototype, 'query', function (this: sql.Request, cmd: string) {
		if (cmd.includes('@@TRANCOUNT')) probeStarted = true
		return new Promise(() => {}) // never settles — a hung probe
	})

	// Track ACTIVE timer handles (armed minus cleared) and the delay of every arm, so the
	// fired handle is the probe's own 15s read bound — not a leftover or a later commit timer.
	const armed: Array<{ fn: () => void }> = []
	const delays: number[] = []
	const setT = t.mock.method(globalThis, 'setTimeout', (fn: () => void, delay?: number) => {
		delays.push(delay as number)
		const handle = { fn }
		armed.push(handle)
		return handle
	})
	const clearT = t.mock.method(globalThis, 'clearTimeout', (h: unknown) => {
		const i = armed.indexOf(h as { fn: () => void })
		if (i !== -1) armed.splice(i, 1)
	})

	const adapter = new MssqlAdapter(conn)
	const p = adapter.execTxDynamic(async () => {})
	p.catch(() => {}) // handled at launch: the result await comes only after the timer fires

	let caught: unknown
	let failed = false
	try {
		// The BEGIN fallback watchdog is armed and cleared before the probe runs, so once the
		// probe has started, the one remaining active handle is the probe's own read timer.
		await waitFor(() => probeStarted && armed.length === 1, 'the @@TRANCOUNT probe to hang with its timer armed')
		assert.equal(delays[delays.length - 1], 15_000, 'the probe timer must use the 15s read bound')
		// Fire the currently-armed probe timer; a fired timer is no longer active, so model
		// that before invoking it (a throw from the callback must not leave it re-fireable).
		const active = armed[0]
		armed.splice(0, 1)
		active.fn()

		const r = await bounded(p, 'the hung probe to settle the call')
		assert.equal(r.ok, false, 'success must not be reported over an unverifiable nesting level')
		if (r.ok) return
		assert.equal(r.error.kind, 'tx', 'the probe timeout is a transaction error')
		assert.match(r.error.message, /@@TRANCOUNT/, 'the error names the failed @@TRANCOUNT check')
		assert.equal(commits, 0, 'COMMIT must not be sent when the probe did not answer')
		assert.equal(destroyed, 1, 'the session socket must be destroyed so the uncommitted work rolls back')
		assert.equal(closed, 1, 'the dedicated pool must be closed')
	} catch (err) {
		failed = true
		caught = err
	} finally {
		// Fire the still-armed probe timer if an assertion above threw before it fired, so the
		// transaction settles; bound the wait for p with the real timer; then restore the mocks.
		// Best-effort cleanup: a throw must not skip the restore nor replace the primary error.
		if (armed.length > 0) { const h = armed[0]; armed.splice(0, 1); h.fn() }
		await bounded(p, 'the hung probe to settle the call').catch(() => {})
		setT.mock.restore()
		clearT.mock.restore()
	}
	if (failed) throw caught
})

// scan-20261206-0006 #8 (regression): a failed @@TRANCOUNT read used to fall back to 1 and
// let COMMIT through. A COMMIT over an unverified level is dangerous: at nesting level 2 SQL
// Server would decrement 2 -> 1 without committing the callback's work, and the closing
// session would roll it back AFTER success was reported. A failed read is NOT evidence that
// the level is 1 — the transaction must end WITHOUT COMMIT (teardown + tx error).
test('execTxDynamic refuses COMMIT when the @@TRANCOUNT probe errors', async (t) => {
	let destroyed = 0
	let closed = 0
	let commits = 0

	t.mock.method(sql.ConnectionPool.prototype, 'connect', function (this: sql.ConnectionPool) { return Promise.resolve(this) })
	t.mock.method(sql.ConnectionPool.prototype, 'close', () => { closed += 1; return Promise.resolve() })
	t.mock.method(sql.Transaction.prototype, 'begin', function (this: sql.Transaction) {
		;(this as unknown as { _acquiredConnection: unknown })._acquiredConnection = { socket: { destroy() { destroyed += 1 } } }
		return Promise.resolve(this)
	})
	t.mock.method(sql.Transaction.prototype, 'commit', () => { commits += 1; return Promise.resolve() })
	t.mock.method(sql.Transaction.prototype, 'rollback', () => Promise.resolve())
	// The pre-COMMIT @@TRANCOUNT probe fails with a driver error: no usable value comes back.
	t.mock.method(sql.Request.prototype, 'query', function (this: sql.Request, cmd: string) {
		if (cmd.includes('@@TRANCOUNT')) {
			return Promise.reject(new Error('connection lost'))
		}
		return Promise.resolve({ recordset: undefined, rowsAffected: [0] } as never)
	})

	const adapter = new MssqlAdapter(conn)
	const r = await bounded(adapter.execTxDynamic(async () => 'success'), 'the failed-probe refusal to settle')

	assert.equal(r.ok, false, 'success must not be reported over an unverifiable nesting level')
	if (r.ok) return
	assert.equal(r.error.kind, 'tx', 'the refusal is a transaction error')
	assert.match(r.error.message, /@@TRANCOUNT/, 'the error names the failed @@TRANCOUNT check')
	assert.equal(commits, 0, 'COMMIT must not be sent when the probe did not confirm level 1')
	assert.equal(destroyed, 1, 'the session socket must be destroyed so the uncommitted work rolls back')
	assert.equal(closed, 1, 'the dedicated pool must be closed')
})

// scan-20261206-0006 #8: a probe that answers WITHOUT a usable @@TRANCOUNT value (an empty
// recordset) must also refuse COMMIT — the old adapter read the missing value as 1 and
// committed. Only a CONFIRMED 1 allows COMMIT.
test('execTxDynamic refuses COMMIT when the @@TRANCOUNT probe returns no usable value', async (t) => {
	let destroyed = 0
	let closed = 0
	let commits = 0

	t.mock.method(sql.ConnectionPool.prototype, 'connect', function (this: sql.ConnectionPool) { return Promise.resolve(this) })
	t.mock.method(sql.ConnectionPool.prototype, 'close', () => { closed += 1; return Promise.resolve() })
	t.mock.method(sql.Transaction.prototype, 'begin', function (this: sql.Transaction) {
		;(this as unknown as { _acquiredConnection: unknown })._acquiredConnection = { socket: { destroy() { destroyed += 1 } } }
		return Promise.resolve(this)
	})
	t.mock.method(sql.Transaction.prototype, 'commit', () => { commits += 1; return Promise.resolve() })
	t.mock.method(sql.Transaction.prototype, 'rollback', () => Promise.resolve())
	// The pre-COMMIT @@TRANCOUNT probe returns an empty recordset: no row, no usable value.
	t.mock.method(sql.Request.prototype, 'query', function (this: sql.Request, cmd: string) {
		if (cmd.includes('@@TRANCOUNT')) {
			return Promise.resolve({ recordset: [], rowsAffected: [0] } as never)
		}
		return Promise.resolve({ recordset: undefined, rowsAffected: [0] } as never)
	})

	const adapter = new MssqlAdapter(conn)
	const r = await bounded(adapter.execTxDynamic(async () => 'success'), 'the missing-value refusal to settle')

	assert.equal(r.ok, false, 'success must not be reported over an unverifiable nesting level')
	if (r.ok) return
	assert.equal(r.error.kind, 'tx', 'the refusal is a transaction error')
	assert.match(r.error.message, /@@TRANCOUNT/, 'the error names the failed @@TRANCOUNT check')
	assert.equal(commits, 0, 'COMMIT must not be sent when the probe did not confirm level 1')
	assert.equal(destroyed, 1, 'the session socket must be destroyed so the uncommitted work rolls back')
	assert.equal(closed, 1, 'the dedicated pool must be closed')
})
