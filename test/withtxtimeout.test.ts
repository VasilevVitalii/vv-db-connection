import { test } from 'node:test'
import type { TestContext } from 'node:test'
import assert from 'node:assert/strict'
import { withTxTimeout, awaitWithSignal } from '../src/db/helpers'

// Regression guards for review2 2.2: a rejected transaction body used to be labelled
// TIMEOUT (hiding the real error), and invalid deadlines were accepted silently - a
// negative timeout fired at once, NaN disabled the timer entirely.

// Flush the microtask queue repeatedly so a timer that fired during tick() has its whole
// .then chain settled before we assert on `settled` - a single Promise.resolve() drains only
// one round and can hide a premature firing. process.nextTick is not mocked by the managed
// timer mocks below, so it still works while setTimeout/clearTimeout are replaced.
const flushMicrotasks = async (): Promise<void> => {
	for (let i = 0; i < 3; i++) await new Promise<void>((resolve) => process.nextTick(resolve))
}

// Wait for a barrier (the body having reached a checkpoint) while observing the launched
// run from the moment it was started. A run that rejects before the checkpoint is reached
// would otherwise surface as an unhandledRejection, and the bare barrier wait would hang
// (and time out) instead of reporting the real reason. Racing the barrier against the run's
// settlement fails this wait with the run's own rejection - or a clear message if it settled
// successfully before the barrier, which none of the scenarios using this helper expect.
async function awaitReached(barrier: Promise<void>, run: Promise<unknown>): Promise<void> {
	await Promise.race([
		barrier,
		run.then(
			() => { throw new Error('the launched operation settled before its barrier was reached') },
			(err: unknown) => { throw err },
		),
	])
}

// The two "no deadline" tests hold the body on a barrier and assert that withTxTimeout
// arms no deadline timer while the body is waiting: setTimeout is replaced with a recorder
// (a stray timer would never fire it and would outlive the call). Only once that holds is
// the body released and its returned result checked - a body that finishes at once would
// prove nothing about the timer, since a deadline fired before the body settled would not
// be observable. The barrier is opened in a finally so a failing timer-count assertion cannot
// leave the body blocked while its mock is restored underneath it, and the released body is
// awaited with a bounded timer so a regression that leaves it unsettled fails instead of
// hanging the run.
async function assertNoDeadlineArmsTimer(t: TestContext, timeoutMs: number | undefined, result: number): Promise<void> {
	const realSetTimeout = globalThis.setTimeout.bind(globalThis)
	const realClearTimeout = globalThis.clearTimeout.bind(globalThis)
	const setTimeoutMock = t.mock.method(globalThis, 'setTimeout', () => ({} as unknown as ReturnType<typeof setTimeout>))
	// Wrap the failure so a rejection whose reason is null is still recorded as a failure
	// (a null sentinel would conflate "no error" with "rejected null").
	let primaryError: { error: unknown } | null = null
	try {
		let releaseBody!: () => void
		const bodyGate = new Promise<void>((resolve) => { releaseBody = resolve })
		let bodyRan = false
		const rPromise = withTxTimeout(timeoutMs, async () => {
			await bodyGate
			bodyRan = true
			return { ok: true as const, result }
		})
		try {
			await flushMicrotasks() // run the body up to the barrier
			assert.equal(setTimeoutMock.mock.callCount(), 0, 'no deadline must not arm a timer while the body is blocked')
		} catch (err) {
			primaryError = { error: err }
		} finally {
			// Release the body on every path: a failing timer-count assertion above must not
			// leave the body blocked while its mock is restored underneath it.
			releaseBody()
		}
		// The real watchdog below bounds the await of the released body; keep its handle so a
		// successful race still clears it in the finally (a stray 5s timer would delay the
		// process exit), using the real clearTimeout saved before the mock replaced setTimeout.
		// The released body is awaited even when the pre-release check above failed, so it
		// drains while the mock is still in place; that check's error stays the primary one.
		let watchdogTimer: ReturnType<typeof setTimeout> | undefined
		try {
			const r = await Promise.race([
				rPromise,
				new Promise<never>((_, reject) => {
					watchdogTimer = realSetTimeout(() => reject(new Error('withTxTimeout did not settle after the body was released')), 5_000)
				}),
			])
			// Only the success path asserts the result: when the pre-release check already
			// failed, the body must merely drain without running into the restored mock.
			if (primaryError === null) {
				assert.deepEqual(r, { ok: true, result })
				assert.equal(bodyRan, true, 'the body must run and deliver its result')
				// Re-check after the call settled: a timer armed only after the body left the barrier
				// would be invisible to the pre-release check above.
				assert.equal(setTimeoutMock.mock.callCount(), 0, 'no deadline must not arm a timer after the call settles')
			}
		} catch (err) {
			// A watchdog timeout on the failure path is secondary to the original assertion.
			if (primaryError === null) primaryError = { error: err }
		} finally {
			if (watchdogTimer !== undefined) realClearTimeout(watchdogTimer)
		}
	} finally {
		setTimeoutMock.mock.restore()
	}
	if (primaryError !== null) throw primaryError.error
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

// A positive fractional value is finite and non-negative, so only the integer check can
// reject it - proving the integer test is distinct from the finite/non-negative test.
test('withTxTimeout rejects a positive fractional deadline as a TypeError', () => {
	assert.throws(
		() => withTxTimeout(0.5, async () => ({ ok: true as const, result: 1 })),
		(err: unknown) => err instanceof TypeError && /non-negative integer number/.test((err as Error).message),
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
test('an external signal aborts the transaction with kind aborted', { timeout: 5_000 }, async () => {
	const controller = new AbortController()
	let bodyRan = false
	const rPromise = withTxTimeout(undefined, async () => {
		// A non-blocking body: if a regression ran it after the abort, an await on an event
		// that already fired would hang the test instead of failing it.
		bodyRan = true
		return { ok: true as const, result: 1 }
	}, controller.signal)
	controller.abort(new Error('cancelled by caller'))
	const r = await rPromise
	assert.equal(r.ok, false)
	if (!r.ok) {
		assert.equal(r.error.kind, 'aborted')
		assert.equal(r.error.message, 'cancelled by caller')
	}
	assert.equal(bodyRan, false, 'the body must not run for a call aborted before it started')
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
	await awaitReached(registered, rPromise)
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
test('an abort in the microtask gap before the body does not run the body', { timeout: 5_000 }, async () => {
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
	// Managed mocks with a virtual clock instead of t.mock.timers.enable({ apis: [...] }):
	// the object form is unsupported on Node 18.19 and 20.4-20.10, where enable() expects an
	// array, so the test would crash before withTxTimeout even runs. Each timer is recorded
	// with its due instant; tick() fires them in schedule order, re-scanning after every fire
	// so a timer that re-arms another (armCommitDeadline does) is picked up correctly.
	let now = 0
	const pending = new Map<object, { fn: () => void; due: number }>()
	const setT = t.mock.method(globalThis, 'setTimeout', (fn: () => void, delay = 0) => {
		const handle = {}
		pending.set(handle, { fn, due: now + delay })
		return handle as unknown as ReturnType<typeof setTimeout>
	})
	const clearT = t.mock.method(globalThis, 'clearTimeout', (handle: unknown) => {
		if (typeof handle === 'object' && handle !== null) pending.delete(handle as object)
	})
	const tick = (ms: number): void => {
		const target = now + ms
		for (;;) {
			let soonest: { handle: object; fn: () => void; due: number } | undefined
			for (const [handle, entry] of pending) {
				if (entry.due <= target && (soonest === undefined || entry.due < soonest.due)) soonest = { handle, fn: entry.fn, due: entry.due }
			}
			if (soonest === undefined) break
			pending.delete(soonest.handle)
			now = soonest.due
			soonest.fn()
		}
		now = target
	}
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
		tick(10) // budget spent, armCommitDeadline now runs
		// tick() returns void: it queues the body continuation as microtasks but does not
		// guarantee armCommitDeadline() has armed the hard timer before we advance the clock.
		await awaitReached(armP, rPromise) // hard timer armed at t=10, scheduled to fire at t=40
		tick(29) // t=39: a fresh full interval must not have fired
		await flushMicrotasks() // let the promise chain settle without advancing virtual time
		assert.equal(settled, false, 'the hard timer must not fire before timeoutMs elapses from arming')
		tick(1) // t=40: exactly timeoutMs after arming
		await flushMicrotasks() // the deadline settlement must already be visible after a flush
		assert.equal(settled, true, 'the call must settle at the hard deadline')
		const r = await rPromise
		assert.equal(r.ok, false)
		if (!r.ok) {
			assert.equal(r.error.kind, 'tx')
			assert.equal(r.error.code, 'COMMIT_TIMEOUT')
		}
	} finally {
		clearT.mock.restore()
		setT.mock.restore()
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
	// Real timers, captured before the mocks below replace them, bound the wait for the
	// released body: armDoneP must resolve before the mocks are restored, and a regression
	// that leaves it pending must fail fast instead of hanging the run.
	const realSetTimeout = globalThis.setTimeout.bind(globalThis)
	const realClearTimeout = globalThis.clearTimeout.bind(globalThis)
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
	// Wrap the failure so a rejection whose reason is null is still recorded as a failure
	// (a null sentinel would conflate "no error" with "rejected null").
	let primaryError: { error: unknown } | null = null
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

		try {
			await Promise.resolve() // start the body up to the barrier
			assert.equal(active.size, 1, 'exactly one deadline timer is armed before it fires')
			deadlineFn() // deadline fires, settling as 'timeout' and clearing its timer
			const r = await rPromise
			assert.equal(r.ok, false)
			if (!r.ok) assert.equal(r.error.kind, 'timeout')
			assert.equal(active.size, 0, 'the deadline timer is cleared once the race settles')
		} catch (err) {
			primaryError = { error: err }
		}

		// Now release the body and wait for its late armCommitDeadline() to finish: it must
		// not throw and must not arm a fresh timer (cleanup() has already run, so a new
		// timer would outlive the call and keep the event loop alive). The set-size check
		// alone would pass if armCommitDeadline armed a timer and immediately cleared it, so
		// also pin the setTimeout call count across the late call. The body is released and
		// drained on EVERY path - including when a pre-release assertion above failed - so
		// it does not outlive the call while its mocks are restored underneath it; its
		// late-arm assertions run only when the pre-release checks passed, and the primary
		// error is preserved.
		try {
			const callsBeforeLateArm = setT.mock.callCount()
			releaseBody()
			let armWatchdog: ReturnType<typeof setTimeout> | undefined
			try {
				await Promise.race([
					armDoneP,
					new Promise<never>((_, reject) => {
						armWatchdog = realSetTimeout(() => reject(new Error('the body did not finish its late armCommitDeadline after release')), 5_000)
					}),
				])
			} finally {
				if (armWatchdog !== undefined) realClearTimeout(armWatchdog)
			}
			if (primaryError === null) {
				assert.equal(armThrew, false, 'a late armCommitDeadline must not throw')
				assert.equal(active.size, 0, 'a late armCommitDeadline must not arm a new timer')
				assert.equal(setT.mock.callCount(), callsBeforeLateArm, 'a late armCommitDeadline must not call setTimeout')
			}
		} catch (err) {
			// A late-arm or watchdog failure is secondary to a pre-release assertion failure.
			if (primaryError === null) primaryError = { error: err }
		}
	} finally {
		clearT.mock.restore()
		setT.mock.restore()
	}
	if (primaryError !== null) throw primaryError.error
})

// review9 §3: an external abort whose reason is not an Error (a plain string, an object)
// used to build a synthetic TDbError with no code/stack, so isDbError() would re-label it
// 'user'. The synthetic abort now carries code 'ABORTED' so it stays structured.
test('an abort with a non-Error reason still carries an error code', { timeout: 5_000 }, async () => {
	const controller = new AbortController()
	let bodyRan = false
	const rPromise = withTxTimeout(undefined, async () => {
		// Non-blocking (see the sibling test): a body that awaited the abort event could
		// hang the test if a regression ran it after cancellation.
		bodyRan = true
		return { ok: true as const, result: 1 }
	}, controller.signal)
	controller.abort('plain-string reason')
	const r = await rPromise
	assert.equal(r.ok, false)
	if (!r.ok) {
		assert.equal(r.error.kind, 'aborted')
		assert.equal(r.error.code, 'ABORTED')
	}
	assert.equal(bodyRan, false, 'the body must not run for a call aborted before it started')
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

// scan-20261205-0012 #5: a hostile signal whose `reason` getter throws must not leave the
// call settled-without-resolving (settled/cleanup ran before the throw, so the promise would
// hang) nor skip the internal abort. The reason is read once under guard and its snapshot is
// used for both the reported error and the internal cancellation forwarding.
test('withTxTimeout settles as aborted even when the external signal reason getter throws', { timeout: 5_000 }, async () => {
	const controller = new AbortController()
	// Shadow the prototype getter with an own property that throws; controller.abort() still
	// fires the event (it stores the reason in an internal slot, not through this getter).
	Object.defineProperty(controller.signal, 'reason', {
		get() { throw new Error('hostile reason getter') },
		configurable: true,
	})
	let bodyRan = false
	let internalFired = false
	const rPromise = withTxTimeout(undefined, async (signal) => {
		bodyRan = true
		signal.addEventListener('abort', () => { internalFired = true }, { once: true })
		await new Promise<void>((resolve) => signal.addEventListener('abort', () => resolve(), { once: true }))
		return { ok: true as const, result: 1 }
	}, controller.signal)
	await flushMicrotasks()
	controller.abort(new Error('cancelled by caller'))
	const r = await rPromise
	assert.equal(r.ok, false)
	if (!r.ok) assert.equal(r.error.kind, 'aborted')
	assert.equal(bodyRan, true, 'the body must have started before the abort')
	assert.equal(internalFired, true, 'the internal signal must still fire despite the throwing reason getter')
})

// scan-20261205-0012 #5 (awaitWithSignal): the waiter must still be rejected when the signal
// fires with a throwing `reason` getter - the handler removes the waiter from the shared set
// before reading the reason, so a throw there would reject the promise only if guarded;
// otherwise the waiter's promise hangs (removed from the set, never rejected).
test('awaitWithSignal rejects the waiter even when the signal reason getter throws', { timeout: 5_000 }, async () => {
	// Abort fires after awaitWithSignal has registered its waiter.
	const live = new AbortController()
	Object.defineProperty(live.signal, 'reason', {
		get() { throw new Error('hostile reason getter') },
		configurable: true,
	})
	const liveP = awaitWithSignal(new Promise<number>(() => {}), live.signal)
	live.abort(new Error('cancelled by caller'))
	await assert.rejects(liveP, (err: unknown) => (err as { kind?: string }).kind === 'aborted')

	// Already-aborted signal: awaitWithSignal must reject (not throw) even when reading the
	// reason would throw.
	const dead = new AbortController()
	Object.defineProperty(dead.signal, 'reason', {
		get() { throw new Error('hostile reason getter') },
		configurable: true,
	})
	dead.abort(new Error('cancelled by caller'))
	await assert.rejects(awaitWithSignal(new Promise<number>(() => {}), dead.signal), (err: unknown) => (err as { kind?: string }).kind === 'aborted')
})

// scan-20261205-0013 #6: a reason getter that synchronously re-enters commitConfirmed() while
// the abort handler is deciding the outcome must not flip a mid-COMMIT cancellation into
// success. `settled` and the commitPhase snapshot are frozen BEFORE the reason is read, so
// the re-entrant commitConfirmed() finds `settled` already set and is a no-op - the outcome
// stays COMMIT_ABORTED.
test('a reason getter re-entering commitConfirmed does not turn a mid-COMMIT abort into success', { timeout: 5_000 }, async () => {
	const controller = new AbortController()
	let confirm: ((r: number) => void) | undefined
	let confirmed = false
	Object.defineProperty(controller.signal, 'reason', {
		get() {
			// A misbehaving getter that acknowledges COMMIT from inside the abort handler.
			if (confirm) { confirmed = true; confirm(42) }
			return new Error('cancelled by caller')
		},
		configurable: true,
	})
	let bodyRan = false
	const rPromise = withTxTimeout(undefined, async (_signal, armCommitDeadline, commitConfirmed) => {
		bodyRan = true
		confirm = commitConfirmed
		armCommitDeadline() // enter COMMIT phase: an abort here is COMMIT_ABORTED, not ABORTED
		await new Promise<void>(() => {}) // the body hangs; the external abort settles the race
		return { ok: true as const, result: 42 }
	}, controller.signal)
	await flushMicrotasks() // let the body run and enter the COMMIT phase
	controller.abort(new Error('cancelled by caller'))
	const r = await rPromise
	assert.equal(r.ok, false, 'the re-entrant commitConfirmed must not flip the abort into success')
	if (!r.ok) {
		assert.equal(r.error.kind, 'aborted')
		assert.equal(r.error.code, 'COMMIT_ABORTED', 'a mid-COMMIT abort stays COMMIT_ABORTED')
	}
	assert.equal(bodyRan, true)
	assert.equal(confirmed, true, 'the getter must have re-entered commitConfirmed; it is just a no-op')
})
