import { test } from 'node:test'
import type { TestContext } from 'node:test'
import assert from 'node:assert/strict'
import { withTxTimeout } from '../src/db/helpers'

// Regression guards for review2 2.2: a rejected transaction body used to be labelled
// TIMEOUT (hiding the real error), and invalid deadlines were accepted silently - a
// negative timeout fired at once, NaN disabled the timer entirely.

// Flush the microtask queue repeatedly so a timer that fired during tick() has its whole
// .then chain settled before we assert on `settled` - a single Promise.resolve() drains only
// one round and can hide a premature firing. process.nextTick is not mocked, so it still
// works under t.mock.timers.enable({ apis: ['setTimeout'] }).
const flushMicrotasks = async (): Promise<void> => {
	for (let i = 0; i < 3; i++) await new Promise<void>((resolve) => process.nextTick(resolve))
}

// The two "no deadline" tests hold the body on a barrier and assert that withTxTimeout
// arms no deadline timer while the body is waiting: setTimeout is replaced with a recorder
// (a stray timer would never fire it and would outlive the call). Only once that holds is
// the body released and its returned result checked - a body that finishes at once would
// prove nothing about the timer, since a deadline fired before the body settled would not
// be observable.
async function assertNoDeadlineArmsTimer(t: TestContext, timeoutMs: number | undefined, result: number): Promise<void> {
	const setTimeoutMock = t.mock.method(globalThis, 'setTimeout', () => ({} as unknown as ReturnType<typeof setTimeout>))
	try {
		let releaseBody!: () => void
		const bodyGate = new Promise<void>((resolve) => { releaseBody = resolve })
		let bodyRan = false
		const rPromise = withTxTimeout(timeoutMs, async () => {
			await bodyGate
			bodyRan = true
			return { ok: true as const, result }
		})
		await flushMicrotasks() // run the body up to the barrier
		assert.equal(setTimeoutMock.mock.callCount(), 0, 'no deadline must not arm a timer')
		releaseBody()
		const r = await rPromise
		assert.deepEqual(r, { ok: true, result })
		assert.equal(bodyRan, true, 'the body must run and deliver its result')
	} finally {
		setTimeoutMock.mock.restore()
	}
}

test('withTxTimeout returns the body result when there is no deadline', async (t) => {
	await assertNoDeadlineArmsTimer(t, undefined, 42)
})

test('withTxTimeout treats 0 as no deadline (as before)', async (t) => {
	await assertNoDeadlineArmsTimer(t, 0, 1)
})

test('withTxTimeout rejects a negative deadline', () => {
	assert.throws(
		() => withTxTimeout(-5, async () => ({ ok: true as const, result: 1 })),
		/non-negative integer number/,
	)
})

test('withTxTimeout rejects NaN and Infinity deadlines', () => {
	assert.throws(
		() => withTxTimeout(NaN, async () => ({ ok: true as const, result: 1 })),
		/non-negative integer number/,
	)
	assert.throws(
		() => withTxTimeout(Infinity, async () => ({ ok: true as const, result: 1 })),
		/non-negative integer number/,
	)
})

test('a rejected body is reported as a tx error, not as TIMEOUT or a retryable query', async () => {
	const r = await withTxTimeout(5000, async () => {
		throw new Error('boom')
	})
	assert.equal(r.ok, false)
	if (!r.ok) {
		assert.equal(r.error.kind, 'tx')
		assert.equal(r.error.message, 'boom')
	}
})

// review2 §3 (group B): execTxDynamic gained an external AbortSignal. The body's signal
// must also fire when the caller aborts it, and the call must end as 'aborted' - not as
// 'timeout' (that kind is reserved for the deadline) and not as the body's own result.
test('an external signal aborts the transaction with kind aborted', async () => {
	const controller = new AbortController()
	const rPromise = withTxTimeout(undefined, async (signal) => {
		await new Promise<void>((resolve) => signal.addEventListener('abort', () => resolve(), { once: true }))
		return { ok: true as const, result: 1 }
	}, controller.signal)
	controller.abort(new Error('cancelled by caller'))
	const r = await rPromise
	assert.equal(r.ok, false)
	if (!r.ok) {
		assert.equal(r.error.kind, 'aborted')
		assert.equal(r.error.message, 'cancelled by caller')
	}
})

// scan-0004 #13: the abort tests above fire the external signal synchronously, before the
// body's microtask runs, so they prove the microtask-gap path (the body is skipped) but not
// that a body already running receives the cancel. Here the body starts, registers its own
// listener on the internal signal, and only then is the external signal aborted - the body
// must observe the internal signal fire, not merely be skipped.
test('an external abort reaches an already-running body through the internal signal', { timeout: 5_000 }, async () => {
	const controller = new AbortController()
	let releaseRegistered!: () => void
	const registered = new Promise<void>((resolve) => { releaseRegistered = resolve })
	let bodySawAbort = false
	const rPromise = withTxTimeout(undefined, async (signal) => {
		const aborted = new Promise<void>((resolve) => signal.addEventListener('abort', () => resolve(), { once: true }))
		releaseRegistered()
		await aborted
		bodySawAbort = true
		return { ok: true as const, result: 1 }
	}, controller.signal)
	await registered
	controller.abort(new Error('cancelled by caller'))
	const r = await rPromise
	assert.equal(r.ok, false)
	if (!r.ok) {
		assert.equal(r.error.kind, 'aborted')
		assert.equal(r.error.message, 'cancelled by caller')
	}
	assert.equal(bodySawAbort, true, 'a running body must observe the abort on its internal signal')
})

// scan-0002 #2: an abort that lands in the microtask gap between registering the listener
// and invoking the body must not run the body - it would open a connection for a call that
// already settled as ABORTED.
test('an abort in the microtask gap before the body does not run the body', async () => {
	const controller = new AbortController()
	let bodyRan = false
	const rPromise = withTxTimeout(undefined, async () => {
		bodyRan = true
		return { ok: true as const, result: 1 }
	}, controller.signal)
	controller.abort() // synchronous: after the listener is registered, before the body microtask
	const r = await rPromise
	assert.equal(r.ok, false)
	if (!r.ok) assert.equal(r.error.kind, 'aborted')
	assert.equal(bodyRan, false, 'the body must not run for a call aborted in the microtask gap')
})

// review8 §2.15: without a deadline or an external signal the body must still settle as a
// TResult - a throwing body reports kind 'tx' (an adapter bug, not a query to retry),
// never rejects the caller (symmetric with the deadline path).
test('withTxTimeout without a deadline reports a throwing body as tx', async () => {
	const r = await withTxTimeout(undefined, async () => { throw new Error('boom') })
	assert.equal(r.ok, false)
	if (!r.ok) assert.equal(r.error.kind, 'tx')
})

// review8 §1.1 (variant A): a commit that hangs longer than the deadline is bounded by a
// separate "hard" timer reporting an ambiguous outcome (kind 'tx', code 'COMMIT_TIMEOUT')
// - the server may already have committed, so a retry must be idempotent.
test('withTxTimeout: a hanging commit is bounded by the hard timer', { timeout: 5_000 }, async (t) => {
	t.mock.timers.enable({ apis: ['setTimeout'] })
	try {
		let settled = false
		let armSig!: () => void
		const armP = new Promise<void>((resolve) => { armSig = resolve })
		const rPromise = withTxTimeout<unknown>(30, async (_signal, armCommitDeadline) => {
			// Spend part of the deadline budget BEFORE the COMMIT phase: the hard timer
			// must run the FULL timeoutMs from arming, not the remaining budget.
			await new Promise<void>((resolve) => { setTimeout(resolve, 10) })
			armCommitDeadline()
			armSig() // signal that the hard timer is armed before the clock advances again
			// A commit that never settles (half-open TCP / stuck server).
			await new Promise<never>(() => {})
			return { ok: true as const, result: undefined }
		}).then((r) => { settled = true; return r })

		// The body is invoked from a microtask; flush it so its 10ms delay is registered.
		await Promise.resolve()
		await t.mock.timers.tick(10) // budget spent, armCommitDeadline now runs
		// tick() returns void: it queues the body continuation as microtasks but does not
		// guarantee armCommitDeadline() has armed the hard timer before we advance the clock.
		await armP // hard timer armed at t=10, scheduled to fire at t=40
		await t.mock.timers.tick(29) // t=39: a fresh full interval must not have fired
		await flushMicrotasks() // let the promise chain settle without advancing mock time
		assert.equal(settled, false, 'the hard timer must not fire before timeoutMs elapses from arming')
		await t.mock.timers.tick(1) // t=40: exactly timeoutMs after arming
		await flushMicrotasks() // the deadline settlement must already be visible after a flush
		assert.equal(settled, true, 'the call must settle at the hard deadline')
		const r = await rPromise
		assert.equal(r.ok, false)
		if (!r.ok) {
			assert.equal(r.error.kind, 'tx')
			assert.equal(r.error.code, 'COMMIT_TIMEOUT')
		}
	} finally {
		t.mock.timers.reset()
	}
})

test('an already-aborted external signal settles at once without running the body', async () => {
	const controller = new AbortController()
	controller.abort(new Error('already'))
	let ran = false
	const r = await withTxTimeout(undefined, async () => {
		ran = true
		return { ok: true as const, result: 1 }
	}, controller.signal)
	assert.equal(r.ok, false)
	if (!r.ok) assert.equal(r.error.kind, 'aborted')
	assert.equal(ran, false)
})

// review9 §2.2: armCommitDeadline() called after the race already settled (the deadline
// fired while the body ignored the signal) must not arm a fresh timer - cleanup() has
// already run, so a new timer would outlive the call and keep the event loop alive.
test('withTxTimeout: armCommitDeadline after the deadline is a no-op', { timeout: 5_000 }, async (t) => {
	// Track active timer handles across BOTH APIs. The mock setTimeout returns an object
	// that the real clearTimeout cannot associate with the saved callback, so deadlineFn()
	// stayed callable even after the timer had been cleared - a premature cancellation in
	// the adapter would go undetected. Counting setTimeout calls alone also misses a stray
	// timer. Here setTimeout arms one handle and clearTimeout removes it, so we can assert
	// exactly one timer before it fires and none afterwards.
	const active = new Set<object>()
	let deadlineFn!: () => void
	const setT = t.mock.method(globalThis, 'setTimeout', (fn: () => void) => {
		const handle = { fn }
		active.add(handle)
		deadlineFn = fn
		return handle
	})
	const clearT = t.mock.method(globalThis, 'clearTimeout', (handle: unknown) => {
		if (typeof handle === 'object' && handle !== null && active.has(handle as object)) {
			active.delete(handle as object)
		}
	})
	try {
		let releaseBody!: () => void
		const bodyGate = new Promise<void>((resolve) => { releaseBody = resolve })
		let armThrew = false
		let armDone!: () => void
		const armDoneP = new Promise<void>((resolve) => { armDone = resolve })

		const rPromise = withTxTimeout<unknown>(20, async (_signal, armCommitDeadline) => {
			// Block on a caller-controlled barrier: the deadline fires first, then the
			// caller releases us to simulate an adapter that ignores the signal and still
			// reaches the commit phase after the race is settled.
			await bodyGate
			try {
				armCommitDeadline()
			} catch {
				armThrew = true
			} finally {
				armDone()
			}
			return { ok: true as const, result: undefined }
		})

		await Promise.resolve() // start the body up to the barrier
		assert.equal(active.size, 1, 'exactly one deadline timer is armed before it fires')
		deadlineFn() // deadline fires, settling as 'timeout' and clearing its timer
		const r = await rPromise
		assert.equal(r.ok, false)
		if (!r.ok) assert.equal(r.error.kind, 'timeout')
		assert.equal(active.size, 0, 'the deadline timer is cleared once the race settles')

		// Now release the body and wait for its late armCommitDeadline() to finish: it must
		// not throw and must not arm a fresh timer (cleanup() has already run, so a new
		// timer would outlive the call and keep the event loop alive).
		releaseBody()
		await armDoneP
		assert.equal(armThrew, false, 'a late armCommitDeadline must not throw')
		assert.equal(active.size, 0, 'a late armCommitDeadline must not arm a new timer')
	} finally {
		clearT.mock.restore()
		setT.mock.restore()
	}
})

// review9 §3: an external abort whose reason is not an Error (a plain string, an object)
// used to build a synthetic TDbError with no code/stack, so isDbError() would re-label it
// 'user'. The synthetic abort now carries code 'ABORTED' so it stays structured.
test('an abort with a non-Error reason still carries an error code', async () => {
	const controller = new AbortController()
	const rPromise = withTxTimeout(undefined, async (signal) => {
		await new Promise<void>((resolve) => signal.addEventListener('abort', () => resolve(), { once: true }))
		return { ok: true as const, result: 1 }
	}, controller.signal)
	controller.abort('plain-string reason')
	const r = await rPromise
	assert.equal(r.ok, false)
	if (!r.ok) {
		assert.equal(r.error.kind, 'aborted')
		assert.equal(r.error.code, 'ABORTED')
	}
})

// A NON-async body that throws synchronously used to escape withTxTimeout: the throw
// happened before .then(), so it never went through the rejection handler. The body is now
// invoked inside .then(), turning the sync throw into a handled rejection - a raw escape
// would reject the await below and fail the test.
test('withTxTimeout: a synchronously throwing (non-async) body reports tx, not an escape', async () => {
	const r = await withTxTimeout<unknown>(undefined, () => {
		throw new Error('sync boom')
	})
	assert.equal(r.ok, false)
	if (!r.ok) assert.equal(r.error.kind, 'tx')
})

test('withTxTimeout: a synchronously throwing body with a deadline reports tx and settles', async () => {
	const r = await withTxTimeout<unknown>(1000, () => {
		throw new Error('sync boom')
	})
	assert.equal(r.ok, false)
	if (!r.ok) assert.equal(r.error.kind, 'tx')
})
