import { EventEmitter } from 'node:events'
import type { TResult } from '../tresult'
import { DB_ERROR_KINDS, type TDbError, type TDbErrorKind } from './types'

// Registers an abort listener that cannot be blocked by a previously-registered listener
// on the same signal calling stopImmediatePropagation() (addEventListener would be). The
// returned disposer removes the listener; call it to release the subscription. It is safe
// to call after the signal already fired (addAbortListener registers the listener once).
// addAbortListener exists since Node 18.18, inside the package's >=18.19 floor.
export function onAbort(signal: AbortSignal, handler: () => void): () => void {
	const disposable = EventEmitter.addAbortListener(signal, handler)
	// addAbortListener exposes its disposer under Symbol.dispose where that symbol exists
	// (Node >= 20.5). On the package's >=18.19 floor the symbol is undefined at runtime and
	// the same method is keyed by Symbol.for('nodejs.dispose'); the ?? resolves the key once
	// so a routine cleanup never throws a TypeError (disposable[undefined] is undefined there).
	const disposeKey: symbol = (Symbol.dispose as symbol | undefined) ?? Symbol.for('nodejs.dispose')
	const dispose = (disposable as unknown as Record<symbol, () => void>)[disposeKey]
	return () => { dispose?.() }
}

// Reads a signal's reason exactly once, under guard. A subclass/wrapper whose `reason`
// getter throws must not propagate that throw into the abort path: a waiter would be
// removed from its set without its promise being settled, or an internal abort would be
// skipped after the call was already marked settled and its timer cleared - a hang. The
// fallback (undefined) flows through abortError/abortedError into a generic 'aborted'
// error. The single snapshot is reused for both the reported error and any cancellation
// forwarding, so a re-entrant getter cannot flip the outcome between the two uses. A
// missing signal reads as the "no reason" case (undefined) rather than throwing, so the
// facade's early-abort branches can call it with an optional signal.
export function safeReason(signal: AbortSignal | undefined): unknown {
	if (signal === undefined) return undefined
	try { return signal.reason } catch { return undefined }
}

// Builds a TDbError from whatever a driver throws. Each driver reports its own code in a
// different field, and the most specific one must win: mssql's `number` (1205, 2627) is
// the real SQL Server number while its `code` is only the driver class ('EREQUEST' /
// 'ELOGIN' / 'ETIMEOUT'); Firebird's `gdscode` is its own error code; pg's `code` is the
// SQLSTATE; Oracle's `code` is 'ORA-xxxxx' / 'NJS-xxxx'. `number`/`gdscode` therefore
// come before the generic `code`, with `sqlState` as the last fallback - this keeps a
// driver's real error identifier instead of the boilerplate wrapper around it.
export function toDbError(err: unknown, kind: TDbErrorKind): TDbError {
	const e = err as { message?: unknown; code?: unknown; number?: unknown; sqlState?: unknown; gdscode?: unknown; stack?: unknown } | null | undefined
	// Read each field in its own guarded step: a hostile getter or a throwing
	// String()/toString() on one field must not discard fields already read. Each
	// property is read exactly once (a `message` getter answering a string on the type
	// check and a number on the second read would otherwise build a TDbError that
	// isDbError() rejects).
	let message: string
	try {
		const m = e?.message
		message = typeof m === 'string' ? m : String(err)
	} catch {
		message = 'unknown error'
	}
	// mssql's `number` (1205, 2627) is the real SQL Server number while its `code` is
	// only the driver class; Firebird's `gdscode` is its own code; pg's `code` is the
	// SQLSTATE; Oracle's `code` is 'ORA-xxxxx' / 'NJS-xxxx'. `number`/`gdscode` therefore
	// come before the generic `code`, with `sqlState` as the last fallback. Each candidate
	// is read AND stringified in its own guarded step: a hostile getter or a throwing
	// String()/toString() on one field must not discard the code a lower-priority field
	// still carries, so a failure moves on to the next candidate instead of aborting the
	// whole lookup.
	let codeStr: string | undefined
	for (const read of [() => e?.number, () => e?.gdscode, () => e?.code, () => e?.sqlState]) {
		let raw: unknown
		try {
			raw = read()
		} catch {
			continue
		}
		if (raw == null) continue
		try {
			codeStr = String(raw)
			break
		} catch {
			// String()/toString() threw on this candidate; the next one may still carry a code.
		}
	}
	let stack: string | undefined
	try {
		// Read the stack once (a hostile getter must not run twice) and type-check it on its
		// own: an Error whose `stack` slot was overwritten with a number/object, or a plain
		// object with a non-string `stack`, must not surface a value isDbError() rejects.
		const rawStack = err instanceof Error ? err.stack : e?.stack
		stack = typeof rawStack === 'string' ? rawStack : undefined
	} catch {
		stack = undefined
	}
	return {
		message,
		kind,
		// The driver's real identifier wins; with no code AND no string stack (a driver
		// that threw a bare string/object) emit a synthetic code so isDbError still
		// recognizes the result instead of re-labelling a query error as 'user'.
		...(codeStr != null ? { code: codeStr } : (stack != null ? {} : { code: 'UNKNOWN' })),
		...(stack != null ? { stack } : {}),
	}
}

// Whether err is already a structured TDbError (as produced by toDbError). execTxDynamic
// uses it to tell a query error that bubbled through the user's transaction callback
// apart from the callback's own throw: the exec closure rejects with a tagged TDbError,
// so a raw throw that is not a TDbError is the user's code.
export function isDbError(err: unknown): err is TDbError {
	if (typeof err !== 'object' || err === null) return false
	try {
		const e = err as { message?: unknown; kind?: unknown; code?: unknown; stack?: unknown }
		// Read each field once (a getter must not run twice) and check its type on its
		// own: a numeric `code` or an object `stack` disqualifies the value even if the
		// other field is a string. At least one of them must be present and a string -
		// toDbError always writes a string `code` (it folds number/gdscode/sqlState into
		// it); the string `stack` comes from the underlying Error. A bare {message, kind}
		// literal is a user throw, not a database error.
		const code = e.code
		const stack = e.stack
		return typeof e.message === 'string'
			&& (DB_ERROR_KINDS as readonly string[]).includes(e.kind as string)
			&& (code === undefined || typeof code === 'string')
			&& (stack === undefined || typeof stack === 'string')
			&& (typeof code === 'string' || typeof stack === 'string')
	} catch {
		// A hostile object whose property getters throw must not turn the user's own
		// throw into a database error: it is not a TDbError.
		return false
	}
}

// The pool defaults OraAdapter passes to oracledb.createPool. assertOraPool compares the
// EFFECTIVE values - the ones the driver will actually receive - so a configuration that
// only sets poolMin is still checked against the default poolMax.
const ORA_POOL_MIN_DEFAULT = 0
const ORA_POOL_MAX_DEFAULT = 4

// Validates Oracle pool-sizing parameters the way connectTimeout is: a negative, fractional
// or NaN poolMin/poolMax/poolIncrement/queueTimeout is a programming error that must reject
// at construction, before the oracledb driver is loaded (see DbConnection). OraAdapter
// re-validates through this same function for consumers who build an adapter directly.
export function assertOraPool(p: {
	poolMin?: number
	poolMax?: number
	poolIncrement?: number
	queueTimeout?: number
}): void {
	const nonNegInt = (name: string, value: number | undefined, min: number): void => {
		if (value !== undefined && (!Number.isInteger(value) || value < min)) {
			throw new TypeError(`ora: ${name} must be an integer >= ${min}`)
		}
	}
	nonNegInt('poolMin', p.poolMin, 0)
	nonNegInt('poolMax', p.poolMax, 1)
	nonNegInt('poolIncrement', p.poolIncrement, 1)
	nonNegInt('queueTimeout', p.queueTimeout, 0)
	// Compare the effective pair: `{ poolMin: 5 }` used to pass (poolMax was not given),
	// while the adapter then sent poolMax: 4 and the driver failed only on the first
	// connect. The defaults here mirror the ones OraAdapter passes.
	const poolMin = p.poolMin ?? ORA_POOL_MIN_DEFAULT
	const poolMax = p.poolMax ?? ORA_POOL_MAX_DEFAULT
	if (poolMin > poolMax) {
		throw new TypeError(`ora: poolMin (${poolMin}) must not exceed poolMax (${poolMax})`)
	}
}

// Runs a transaction body against a deadline and/or an external AbortSignal. The body
// receives an AbortSignal that fires when the deadline passes or the external signal is
// aborted; it is the body's job to tear its connection down hard on abort (cancel the
// backend / destroy the socket), so a query stuck on the server does not outlive the
// deadline. connect() lives inside the body, so it is covered by the same signal. A body
// result that arrives after the deadline is ignored - the race has already been settled.
export function withTxTimeout<T>(
	timeoutMs: number | undefined,
	body: (
		signal: AbortSignal,
		armCommitDeadline: () => void,
		commitConfirmed: (result: T) => void,
	) => Promise<TResult<T, TDbError>>,
	external?: AbortSignal,
): Promise<TResult<T, TDbError>> {
	// Validate the deadline first, synchronously: a negative value, NaN and Infinity are
	// each clamped to a ~1 ms delay by setTimeout (Infinity does NOT disable the timer - it
	// fires almost at once, exactly like NaN). None is a meaningful deadline: reject it as
	// the programming error it is rather than timing the transaction out almost immediately.
	assertTimeoutMs('withTxTimeout: timeoutMs', timeoutMs)

	const controller = new AbortController()
	const hasDeadline = timeoutMs !== undefined && timeoutMs !== 0

	// Neither a deadline nor an external signal: the body still runs through the same
	// settle machinery below (a rejecting body is an adapter bug - the body contract is
	// to resolve TResult - and must report 'tx', never a 'query' the caller might retry).
	// commitConfirmed() keeps working here so a server-acknowledged COMMIT still settles
	// the call before post-commit cleanup, instead of pinning the result to the body's
	// promise (a hang in close()/pool release is not a hanging COMMIT).

	// An already-aborted external signal settles the race at once without running the
	// body - its abort event has already fired and will not fire again.
	if (external?.aborted) {
		return Promise.resolve({ ok: false, error: abortedError(safeReason(external)) })
	}

	return new Promise<TResult<T, TDbError>>((resolve) => {
		let settled = false
		let timer: ReturnType<typeof setTimeout> | undefined
		// Whether the body has already reached its COMMIT phase (armCommitDeadline was
		// called). From that point on an external abort can no longer promise the server
		// did not commit (see onExternalAbort).
		let commitPhase = false
		// Whether the server ACKNOWLEDGED the COMMIT (commitConfirmed(result)). From then on
		// the transaction is committed and a later external abort cannot undo it, so it is
		// ignored (the body delivers success).
		let commitSucceeded = false
		// Lifts the main deadline before the COMMIT teardown and, in its place, arms a
		// "hard" timer of the same duration that bounds the commit phase itself. A deadline
		// firing mid-COMMIT must not report 'timeout' (the server may already have
		// committed - a retry would double-apply), so this hard timer reports an explicit
		// ambiguous outcome (kind 'tx', code 'COMMIT_TIMEOUT') instead. The external abort
		// signal is NOT cleared - the caller can still abort the transaction.
		const armCommitDeadline = (): void => {
			// One-shot: the COMMIT phase starts at most once. A repeated or late call —
			// after the race settled, or after commitConfirmed() acknowledged the COMMIT —
			// must not clear the already-armed hard timer and hand a misbehaving adapter a
			// fresh full interval, which would push the total past the hard deadline.
			if (settled || commitPhase || commitSucceeded) return
			// Past this point the COMMIT was (or is about to be) sent: an external abort now
			// has an ambiguous outcome, not a guaranteed no-op.
			commitPhase = true
			if (timer) clearTimeout(timer)
			if (!hasDeadline) { timer = undefined; return }
			timer = setTimeout(() => {
				// Settle (fix the winner) BEFORE aborting: controller.abort() synchronously
				// notifies subscribers, and a subscriber that re-enters must not be able to
				// change the outcome (commitPhase / settled) after the winner is decided.
				settle({ ok: false, error: { message: 'COMMIT outcome unknown', kind: 'tx', code: 'COMMIT_TIMEOUT' } })
				controller.abort(new CommitTimeout())
			}, timeoutMs)
		}
		// The server ACKNOWLEDGED the COMMIT and the body hands over the success result: the
		// transaction is committed, so the wait ends HERE, with that result, instead of staying
		// pinned to the body's promise. Post-commit cleanup (close()/pool release) is the
		// adapter's own concern and must not turn an already-committed transaction into an
		// unresolved call - a hang in close() is not a hanging COMMIT. The body keeps running
		// its cleanup; its later settle() is a no-op (settled is already set), and a later
		// external abort is ignored for the same reason (see onExternalAbort).
		const commitConfirmed = (result: T): void => {
			if (settled) return
			commitPhase = false
			commitSucceeded = true
			settle({ ok: true, result })
		}
		const cleanup = (): void => {
			if (timer) clearTimeout(timer)
			offExternal?.()
		}
		const settle = (r: TResult<T, TDbError>): void => {
			if (settled) return
			settled = true
			cleanup()
			resolve(r)
		}
		const onExternalAbort = (): void => {
			// The commit was already acknowledged: the transaction is committed and the body
			// is delivering success; an abort cannot undo it, so it is ignored.
			if (commitSucceeded || settled) return
			// Keep kind 'aborted' for compatibility, but tell the two phases apart: before
			// the COMMIT the transaction is guaranteed not to have committed ('ABORTED'),
			// after it the server may already have applied it ('COMMIT_ABORTED'), so a
			// retry must be idempotent. Freeze the winner (settled) and the commitPhase
			// snapshot BEFORE reading external.reason: reason.message / toString() may be a
			// user getter that synchronously calls commitConfirmed(), which must not flip a
			// COMMIT_ABORTED into success (or downgrade it to a plain ABORTED). `settled` is
			// therefore set before the reason read - a getter that re-enters commitConfirmed()
			// (or any settle() path) finds `settled` already set and is a no-op, so the
			// transaction cannot report success from inside its own abort handler while the
			// internal signal below still fires. cleanup() runs at the same point so the
			// timer and the external listener are gone before the getter runs.
			const wasCommitPhase = commitPhase
			settled = true
			cleanup()
			// Read the reason once under guard: a throwing `reason` getter must not leave the
			// call settled-without-resolving (settled/cleanup already ran) nor skip the
			// internal abort below. The snapshot feeds both the error and the forwarding.
			const reason = safeReason(external!)
			resolve({
				ok: false,
				error: wasCommitPhase ? commitAbortedError(reason) : abortedError(reason),
			})
			controller.abort(reason)
		}
		// The external signal is forwarded through onAbort (addAbortListener), so a previously
		// registered listener on the same signal cannot block this handler with
		// stopImmediatePropagation(). The disposer releases the subscription once the race is
		// over (cleanup()); it is idempotent, so settle() and a late body call it safely.
		// The subscription is registered BEFORE the deadline is armed: if addAbortListener
		// throws (a hostile signal), the timer must not already be running with nothing to
		// clear it.
		let offExternal: (() => void) | undefined
		if (external) {
			offExternal = onAbort(external, onExternalAbort)
		}
		if (hasDeadline) {
			timer = setTimeout(() => {
				settle({ ok: false, error: { message: 'TIMEOUT', kind: 'timeout', code: 'TIMEOUT' } })
				controller.abort(new TxTimeout())
			}, timeoutMs)
		}
		// body is called inside .then() so a synchronous throw from a non-async body goes
		// through settle() (cleanup: timer + abort listener), not out of the Promise executor.
		Promise.resolve()
			.then(() => {
				// An external abort that lands in the microtask gap between registering the
				// listener above and this body has already settled the call (ABORTED); the body
				// must not open a connection for a call that is already dead.
				if (settled) return
				return body(controller.signal, armCommitDeadline, commitConfirmed)
			})
			.then(
				(r) => {
					if (r !== undefined) settle(r)
					// A body that ran (it was not skipped by the `if (settled) return` above)
					// and resolved undefined is an adapter bug - the body contract is to resolve
					// TResult. Tell it apart from "the body never ran" by the settled flag: when
					// the body was skipped, something already settled the race (and this late
					// undefined must not overwrite it); when it ran and resolved undefined,
					// nothing did, so report 'tx' exactly like a rejecting body.
					else if (!settled) settle({ ok: false, error: { message: 'transaction body resolved without a result', kind: 'tx', code: 'UNKNOWN' } })
				},
				// The body itself rejected - an adapter bug (the body contract is to resolve
				// TResult), not a deadline and not a query to retry. Report 'tx' so it is not
				// mistaken for a retryable query error and the underlying cause stays visible.
				(err) => settle({ ok: false, error: toDbError(err, 'tx') }),
			)
		})
}

function abortedError(reason: unknown): TDbError {
	try {
		const stack = reason instanceof Error ? reason.stack : undefined
		// reason.message is only trusted when it is a string: JS code can overwrite an
		// Error's message slot with a number/object, and isDbError() would then reject the
		// whole TDbError. Read it once and fall back to the reason's string form.
		const rawMessage = reason instanceof Error ? reason.message : undefined
		const message = typeof rawMessage === 'string' ? rawMessage : String(reason ?? 'aborted')
		return {
			message,
			kind: 'aborted',
			// A synthetic abort carries an identifier even when the reason was not an Error
			// (no stack to fall back on), so isDbError() still recognizes it as a structured
			// error instead of re-labelling it 'user'.
			code: 'ABORTED',
			// Like toDbError: spread `stack` only when it is actually a string. A plain
			// Error normally carries one, but one constructed oddly can hold
			// `stack: undefined`, which must not surface as an explicit `stack: undefined`.
			...(typeof stack === 'string' ? { stack } : {}),
		}
	} catch {
		// A reason whose toString()/message getter throws must not turn the abort
		// handler itself into a throw.
		return { message: 'aborted', kind: 'aborted', code: 'ABORTED' }
	}
}

// An external abort that landed AFTER the COMMIT was sent: the transaction may already be
// committed, so the outcome is ambiguous (exactly like COMMIT_TIMEOUT). kind stays
// 'aborted' for compatibility; the distinct code is what a retry loop must key on.
export function commitAbortedError(reason: unknown): TDbError {
	const base = abortedError(reason)
	return {
		...base,
		message: `${base.message} (COMMIT outcome unknown)`,
		code: 'COMMIT_ABORTED',
	}
}

// The internal transaction deadline aborts with this private reason. Identifying the
// deadline by type (not by the string 'TIMEOUT') keeps an external
// controller.abort(new Error('TIMEOUT')) from being mislabelled 'timeout': that is an
// external abort and must report kind 'aborted'.
class TxTimeout extends Error {
	constructor() { super('TIMEOUT') }
}

// The "hard" commit timer (see armCommitDeadline) aborts with this reason. It must be
// distinguishable from TxTimeout so the resulting error reports an ambiguous commit
// outcome (kind 'tx', code 'COMMIT_TIMEOUT') rather than a plain timeout.
class CommitTimeout extends Error {
	constructor() { super('COMMIT outcome unknown') }
}

// The reason DbConnection.abort.finishEarly() aborts its internal stream signal with: it
// wraps the very TDbError that was already handed to the consumer (a silence deadline, an
// external abort, a throw from the consumer's handler). A bare `new Error(message)` used to
// hide the identity of the failure: an adapter - or any other subscriber of that signal -
// mapping the reason back through abortError() got a generic 'aborted' error and could not
// tell a timeout from an external abort. The marker class keeps the distinction without
// guessing from the message text.
export class StreamAbort extends Error {
	constructor(public readonly error: TDbError) {
		super(error.message)
	}
}

// Maps an AbortSignal's reason to a TDbError. The internal transaction deadline aborts
// with a TxTimeout (see withTxTimeout), so that case reports kind 'timeout'; the stream
// deadline / early end wraps its TDbError in a StreamAbort, so that error comes back as it
// was reported (kind and code included); every other reason is an external abort and
// reports kind 'aborted'. The adapters call this from their abort handlers and early-abort
// branches, so an external abort is never mislabelled 'timeout' and an Error reason is
// never stringified into "Error: <message>".
export function abortError(reason: unknown): TDbError {
	try {
		if (reason instanceof TxTimeout) {
			return { message: 'TIMEOUT', kind: 'timeout', code: 'TIMEOUT' }
		}
		if (reason instanceof CommitTimeout) {
			return { message: 'COMMIT outcome unknown', kind: 'tx', code: 'COMMIT_TIMEOUT' }
		}
		if (reason instanceof StreamAbort) {
			return reason.error
		}
		return abortedError(reason)
	} catch {
		// A hostile reason (e.g. a Proxy whose getPrototypeOf trap throws) must not turn
		// the abort handler itself into a throw; fall back to the generic mapping, which
		// is itself non-throwing.
		return abortedError(reason)
	}
}

// Awaits a promise but settles at once when the signal aborts, so a cancellation during a
// long first load (driver import, pool connect) ends the call as aborted instead of waiting
// out the load and then mislabelling its outcome. The underlying promise keeps running - a
// shared lazy load must not be cancelled for everyone - only this waiter lets go early.
//
// Exactly ONE settlement pair is attached to the underlying promise (once per promise, keyed
// in awaitStates below), and each waiter lives only in a Set it is removed from on
// cancellation. Previously every call chained its own `catch` and `then` onto the promise,
// so a shared load that kept hanging accumulated two sets of reactions per cancelled waiter,
// unbounded. The single pair also keeps the promise "handled" for its whole life, so a later
// rejection with no waiter left does not surface as an unhandledRejection (no per-waiter
// no-op catch is needed). A waiter whose signal is already aborted registers nothing: no
// waiter, no signal subscription, no extra handler on the promise.
interface Waiter {
	off: () => void
	resolve: (value: unknown) => void
	reject: (error: unknown) => void
}
interface AwaitState {
	result?: { ok: true; value: unknown } | { ok: false; error: unknown }
	waiters: Set<Waiter>
}
const awaitStates = new WeakMap<object, AwaitState>()

export function awaitWithSignal<T>(p: Promise<T>, signal: AbortSignal | undefined): Promise<T> {
	if (!signal) return p
	let state = awaitStates.get(p)
	if (state === undefined) {
		const fresh: AwaitState = { waiters: new Set() }
		state = fresh
		awaitStates.set(p, fresh)
		// The single pair. It is attached even on the pre-aborted path: this is the only place
		// the promise is observed, so skipping it there would leave p's later rejection (with
		// every waiter already gone) unhandled. The waiters are snapshotted before the set is
		// cleared, so a resolve/reject callback that re-enters awaitWithSignal for the same
		// promise cannot observe a half-settled state.
		p.then(
			(value) => {
				fresh.result = { ok: true, value }
				const settled = [...fresh.waiters]
				fresh.waiters.clear()
				for (const w of settled) { w.off(); w.resolve(value) }
			},
			(error) => {
				fresh.result = { ok: false, error }
				const settled = [...fresh.waiters]
				fresh.waiters.clear()
				for (const w of settled) { w.off(); w.reject(error) }
			},
		)
	}
	const s = state
	// An already-aborted signal settles at once without registering a waiter or a signal
	// subscription, and without attaching anything else to p.
	if (signal.aborted) return Promise.reject(abortError(safeReason(signal)))
	// p has already settled: hand its outcome straight back, again without touching the signal.
	if (s.result !== undefined) {
		return s.result.ok ? Promise.resolve(s.result.value as T) : Promise.reject(s.result.error)
	}
	return new Promise<T>((resolve, reject) => {
		let waiter: Waiter | undefined
		waiter = {
			// onAbort (addAbortListener), so a previously-registered listener cannot block this
			// cancellation with stopImmediatePropagation(). The handler removes the waiter from
			// the shared set before rejecting, so p's later settlement finds no waiter and skips
			// it; the single pair stays attached and keeps p handled. The reason is read once
			// under guard: a throwing `reason` getter must still reject the waiter (otherwise its
			// promise hangs after being removed from the set), never throw out of the handler.
			off: onAbort(signal, () => {
				if (waiter === undefined) return
				s.waiters.delete(waiter)
				waiter = undefined
				reject(abortError(safeReason(signal)))
			}),
			resolve: (value) => resolve(value as T),
			reject,
		}
		s.waiters.add(waiter)
	})
}

// setTimeout stores its delay in a signed 32-bit int; anything above this is clamped to
// 1 ms by Node, so a "long" deadline would fire almost immediately.
const MAX_TIMEOUT_MS = 2_147_483_647

// Validates a timeout option: undefined and 0 are the "no deadline" sentinel, anything
// else must be a non-negative integer number of milliseconds within the range setTimeout
// actually honours. A negative value, NaN and Infinity are all clamped to a ~1 ms delay -
// Infinity does NOT disable the timer, it fires almost at once like NaN - a value above
// MAX_TIMEOUT_MS is clamped to 1 ms as well, and a fractional value is truncated by
// setTimeout to a different deadline - none is a meaningful deadline. Throws a TypeError
// naming the option, so the caller fails as the programming error it is instead of
// getting an almost-instant (or silently wrong) deadline.
export function assertTimeoutMs(label: string, ms: number | undefined): void {
	if (ms !== undefined && ms !== 0 && (!Number.isInteger(ms) || ms < 0 || ms > MAX_TIMEOUT_MS)) {
		throw new TypeError(`${label} must be a non-negative integer number of milliseconds not exceeding ${MAX_TIMEOUT_MS}, got ${ms}`)
	}
}
