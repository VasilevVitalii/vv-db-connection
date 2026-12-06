import type { TResult } from '../tresult'
import type { TConnectionParam, TDbKind } from './connection'
import { dbTitle, dbUser } from './connection'
import type { IDbAdapterInternal, TDbError, TDbErrorKind, TDbParam, TDbRes, TDbStreamEvent, TDbTxCb, TExecOptions, TTxOptions } from './types'
import { toDbError, assertTimeoutMs, abortError, commitAbortedError, assertOraPool, awaitWithSignal, StreamAbort, onAbort, safeReason } from './helpers'
import { DbMeta } from '../meta'

// How long a streaming query may stay silent by default: until the first data after it
// was sent, and between one portion of data and the next. Both are overridable per call
// through TExecOptions.
// FIRST_DATA is the bound against a query that never produces its first byte at all - a
// half-open socket the driver did not notice, a frozen server, a statement stuck on a
// lock. It defaults to 10 minutes rather than 12 hours: a query that needs longer than
// that to yield its FIRST byte is rare, and such a caller overrides it per call through
// firstDataTimeoutMs. NEXT_ROW stays at 12h on purpose - a pause between portions of an
// ongoing stream is legitimately long (a report produced row by row).
const FIRST_DATA_TIMEOUT_MS = 10 * 60 * 1000
const NEXT_ROW_TIMEOUT_MS   = 12 * 60 * 60 * 1000

// A connection left idle past this threshold is probed with a short liveness ping before
// the next query runs: the server (or a NAT/firewall on the way) may have dropped the
// idle TCP socket without the client noticing (half-open), and the first real query would
// then wait out its whole FIRST_DATA deadline before failing. The ping detects the dead
// socket and tears it down, so the query that follows goes out on a fresh connection. It
// is a best-effort fast recovery - not a substitute for the query's own deadline - so the
// idle threshold is conservative (30s) and normal traffic never pings.
const LIVENESS_IDLE_THRESHOLD_MS = 30_000
// The ping is a SELECT 1 that must answer fast; 5s is enough for a healthy connection and
// short enough not to add a visible stall on a loaded-but-alive server.
const LIVENESS_TIMEOUT_MS = 5_000

// A query that ended in a timeout/abort/connect failure tells its driver to tear the
// connection down, but a driver stuck in that cancel on a dead socket may never settle its
// promise (mssql ATTENTION/ack, Oracle break(), and Firebird's behaviour are all bounded
// only by TCP retransmission). Without this the orphaned call would hold its liveness slot
// forever and every later query would skip the ping - the very hang the ping exists to
// catch. After this grace the orphan is released and stops blocking the ping; the grace is
// long enough for a healthy driver's teardown (milliseconds) and short enough not to starve
// liveness on the pool's other, equally idle sockets.
const ORPHAN_GRACE_MS = 10_000

// The COMMIT outcome codes the facade itself classifies. A finish error landing after
// onCommitting() stays as-is only when its code is one of these exact strings; any other
// code - including one that merely starts with 'COMMIT_' but was not emitted by this
// facade - is an unknown outcome once COMMIT has started and is remapped to COMMIT_ABORTED.
const KNOWN_COMMIT_CODES: ReadonlySet<string> = new Set(['COMMIT_ABORTED', 'COMMIT_TIMEOUT', 'COMMIT_ROLLED_BACK'])

// Applies the module default to a per-call timeout option ONLY for `undefined`. The `??`
// operator this replaces also swallowed an explicit `null` (from a JavaScript caller or a
// JSON settings object): `??` treats null as "unset" and substituted the default BEFORE the
// value reached validation, so an invalid timeout silently ran with the default deadline
// instead of failing as the programming error it is. `null` is not a number, so it must
// flow into assertTimeoutMs and throw a TypeError there. The value is read exactly once (a
// getter is not re-read), and the default is applied only when it is actually `undefined`.
function timeoutOption(value: number | undefined, fallback: number): number {
	return value === undefined ? fallback : value
}

function humanMs(ms: number): string {
	const round = (n: number): number => Math.round(n * 100) / 100
	if (ms < 1000) return `${ms} ms`
	if (ms < 60_000) return `${round(ms / 1000)} s`
	if (ms < 3_600_000) return `${round(ms / 60_000)} min`
	return `${round(ms / 3_600_000)} h`
}

// A stream-event consumer is an observer, not control flow: a throw from it must not
// escape the adapter or the facade into the driver. "Isolated" does not mean inert though -
// onThrow itself only carries the error, but execStream's main event path hands it to
// finishEarly(), which ends the request with a 'query' error finish and tears the connection
// down. That is limited to a throw on a non-terminal event before COMMIT: on the terminal
// finish event (already guarded by `settled`) and inside COMMIT (where the adapter's own
// outcome is the one to report), the error is dropped. try/catch around the call covers only
// a synchronous throw - an async handler (or one returning a rejected thenable) would reject
// unhandled. This helper calls the consumer synchronously and hands its return value straight
// to Promise.resolve, which assimilates a thenable (or a promise from another JS realm, which
// `instanceof Promise` misses) and, on rejection, routes it to onThrow instead of crashing
// the process as an unhandled rejection. The value is NOT pre-checked for a callable `.then`:
// Promise.resolve reads it exactly once, so a thenable with a throwing or stateful `.then`
// getter cannot be double-read.
function invokeConsumer(callback: (event: TDbStreamEvent) => void, event: TDbStreamEvent, onThrow: (err: unknown) => void): void {
	try {
		void Promise.resolve(callback(event) as unknown).catch(onThrow)
	} catch (err) {
		onThrow(err)
	}
}

// A throw/rejection from the consumer is the caller's own bug, not a database or connection
// failure. It ends the call as kind 'query' and must NOT carry a service code that a retry
// loop or _markUsed keys on (COMMIT_*, CONNECTION_LOST, TIMEOUT, ABORTED, ...): the consumer
// may have re-thrown an already-classified TDbError it received from an earlier event, and
// toDbError would otherwise fold that code straight into the finish and change how the
// connection's health is judged. Build a fresh error that keeps the thrown value's message
// (and its code, folded into the message for diagnosis) but drops the structured code field.
function consumerError(err: unknown): TDbError {
	const base = toDbError(err, 'query')
	const detail = base.code !== undefined && base.code !== 'UNKNOWN' ? ` (code ${base.code})` : ''
	return {
		message: `${base.message}${detail}`,
		kind: 'query',
		...(base.stack ? { stack: base.stack } : {}),
	}
}

// Whether a ping's error condemns the socket. A connection-level failure (timeout, connect,
// abort) or a connection loss the driver surfaced under a query/tx kind (FB_CONN_LOST,
// CONNECTION_LOST) means the socket is not to be re-issued: the adapter must tear it down
// before the waiting query proceeds, or that query would grab exactly the half-open socket
// the probe just caught. This is the internal contract the facade relies on - a connection
// failure excludes the socket from re-issue before the finish/rejection is published. A
// plain SQL error is NOT a connection failure: the server answered, so the socket is
// healthy and must not be condemned (a SQL error alone never drops a connection).
function isConnectionFailure(error: { kind?: TDbErrorKind; code?: string }): boolean {
	if (error.kind === 'timeout' || error.kind === 'connect' || error.kind === 'aborted') return true
	return error.code === 'FB_CONN_LOST' || error.code === 'CONNECTION_LOST'
}

// Outcome of a liveness ping. 'alive' - the finish carried no error (socket healthy).
// 'suspect' - the ping failed WITHOUT a connection failure (a plain SQL error, or an
// adapter that resolved without a finish): the socket is NOT condemned, the caller's
// query proceeds on it, and suspicion is raised for the next query. 'condemned' - the
// socket was condemned (a connection failure/timeout/rejection) AND its teardown was
// confirmed before the caller's query may proceed.
type LivenessOutcome = 'alive' | 'suspect' | 'condemned'

// The outcome of a caller's wait on the shared liveness ping, from that caller's point of
// view. 'joined' - the caller actually awaited a shared probe to completion (either one in
// flight, or, for startProbe, one it started): part of its first-phase budget was spent
// waiting. 'timed-out' - the caller's own wait budget expired before the shared probe
// finished (only an explicit ping carries a budget), so the ping must fail as TIMEOUT
// without sending its query. 'none' - there was no shared probe to await (already aborted,
// no probe in flight, or a startProbe caller not admitted to start one), so no budget was
// spent waiting. The two cannot be conflated: Node truncates a fractional timer delay, so
// the budget timer can win the race while the computed elapsed time is still below the
// budget - only a distinct 'timed-out' outcome can tell that apart from the probe finishing.
type LivenessJoin = 'joined' | 'timed-out' | 'none'

// The liveness ping condemned the socket (a connection failure) but the adapter's
// teardown was not confirmed within the orphan grace. This is the ONLY ping outcome that
// fails the waiting query: every other ping failure is swallowed so the query runs on a
// fresh connection, but here the facade cannot guarantee the condemned socket is out of
// the pool, so running the query would risk grabbing the very half-open socket the probe
// just caught. The marker class lets the catch sites report a structured connection error
// instead of a generic 'query'/'tx' failure.
class LivenessUnconfirmedError extends Error {
	constructor() {
		super('liveness ping condemned the connection but its teardown was not confirmed in time')
		this.name = 'LivenessUnconfirmedError'
	}
}

export class DbConnection {
	private readonly _connection: TConnectionParam
	private _adapterPromise: Promise<IDbAdapterInternal> | undefined
	private _meta: DbMeta | undefined
	private _lastUseAt = performance.now()
	private _livenessPromise: Promise<void> | undefined
	// How many liveness pings currently have their adapter call physically running. The
	// ping's 5s wait deadline and the operation's lifetime are different: after the
	// deadline the waiter is released, but the adapter may still be tearing the socket
	// down (a cancel that hangs until the driver's own cancelTimeout) and holding a pool
	// slot. A counter rather than a boolean: each probe releases itself exactly once (on
	// settle or on the orphan grace), so a late settle of an already-orphaned probe cannot
	// release the next one. No second probe is started while any probe is still running.
	private _probesInFlight = 0
	// The ping deadline and the orphan grace, kept as fields so tests can shrink them;
	// the module constants are the production defaults.
	private _livenessTimeoutMs = LIVENESS_TIMEOUT_MS
	private _orphanGraceMs = ORPHAN_GRACE_MS
	// The connection is under suspicion: a query failed as timeout/connect/aborted, or a
	// liveness ping did not get an answer. The next query must ping even if the idle clock
	// is fresh. Cleared by a successful ping, or by a successful query that started after
	// the last suspicion was raised (see _suspectEpoch) - a live query is the best proof
	// there is, and only relying on the ping would loop forever when pings are slow.
	private _suspect = false
	// Bumped whenever a new suspicion is raised. A ping may clear _suspect only if no new
	// suspicion was raised while it was in flight; a successful query clears it only if it
	// started after the last bump. Guards against a stale success erasing newer evidence.
	private _suspectEpoch = 0
	// Calls admitted to a query, from reserving their slot (before the liveness decision)
	// until their adapter call finishes - including the time they spend waiting on a shared
	// ping. A ping is started only when this very call is the sole admitted one
	// (_active === 1): the ping probes the pool's *next* socket, not the one a concurrent
	// query already holds, so it must not run alongside a real query. Reserving the slot
	// before the liveness decision closes the window where the ping's shared promise is
	// cleared but its waiters have not yet re-entered the adapter - without it a new call
	// would see _active === 0 and start a second ping while the first was still in flight.
	// execTxDynamic holds the slot the same way for the duration of a transaction, so a
	// concurrent stream query cannot start a ping on the pool's next socket mid-transaction.
	private _active = 0

	constructor(connection: TConnectionParam) {
		// Snapshot first, then validate the snapshot: connectTimeout/kind/pool params may be
		// getters, and validating the live object while copying a different snapshot would let a
		// getter return a valid value during the check and an invalid one during the copy (the
		// copy is what the lazy adapter load and kind()/title()/user() actually consume).
		// Validate exactly the object that is kept.
		const snapshot = { ...connection }
		// A bad connectTimeout is a programming error, the same class as the per-call
		// silence deadlines (exec/execStream validate those up front). Validating here
		// makes it reject at construction instead of surfacing later as a 'connect'
		// error after a driver has already been loaded.
		assertTimeoutMs('connectTimeout', (snapshot as { connectTimeout?: number }).connectTimeout)
		// Oracle pool sizing is the same class of error, and must reject at construction
		// before the oracledb driver is loaded. OraAdapter re-validates through the same
		// helper for consumers who build an adapter directly - deliberate double check.
		if (snapshot.kind === 'ora') assertOraPool(snapshot)
		this._connection = snapshot
	}

	// Loads the adapter for this connection's driver on first use. The driver module is
	// imported only when its database is actually used - a consumer who talks to one
	// database never loads the other three drivers, which live in optional peer
	// dependencies and may not even be installed. Loading happens lazily (not in the
	// constructor) so that importing the package itself never requires any driver.
	private async _adapter(): Promise<IDbAdapterInternal> {
		if (!this._adapterPromise) {
			// A failed load (missing driver / unknown kind) must not be cached forever:
			// clear the promise so the next call retries instead of replaying the same
			// rejection against a driver that may have been installed in the meantime.
			this._adapterPromise = this._createAdapter(this._connection).catch((err) => {
				this._adapterPromise = undefined
				throw err
			})
		}
		return this._adapterPromise
	}

	private async _createAdapter(connection: TConnectionParam): Promise<IDbAdapterInternal> {
		switch (connection.kind) {
			case 'mssql': {
				const { MssqlAdapter } = await import('./adapters/mssql')
				return new MssqlAdapter(connection)
			}
			case 'pg': {
				const { PgAdapter } = await import('./adapters/pg')
				return new PgAdapter(connection)
			}
			case 'ora': {
				const { OraAdapter } = await import('./adapters/ora')
				return new OraAdapter(connection)
			}
			case 'fb': {
				const { FbAdapter } = await import('./adapters/fb')
				return new FbAdapter(connection)
			}
			default: {
				const kind = (connection as { kind: unknown }).kind
				// Read the kind without touching any of its properties: Object.prototype.toString
				// calls Symbol.toStringTag, so an object with a throwing (or hostile) getter would
				// turn this diagnostic path into its own crash instead of describing the value.
				const kindDesc = typeof kind === 'string' ? kind : kind === null ? 'null' : typeof kind
				throw new Error(`unsupported db kind: ${kindDesc}`)
			}
		}
	}

	// Probes the connection when it has been idle past LIVENESS_IDLE_THRESHOLD_MS or the
	// connection is under suspicion (a previous timeout/connect/abort, or a ping that did
	// not get an answer). The ping is a SELECT 1 with its own short deadline
	// (LIVENESS_TIMEOUT_MS); on a half-open socket it times out, the adapter tears the
	// socket down (its abort path), and the query that follows acquires a fresh connection.
	// Concurrent callers share one in-flight ping, so a burst after an idle does not fire
	// one ping per call. The caller's signal only cuts short THIS caller's wait on the
	// shared ping - the ping itself is not cancelled, other callers may still be waiting.
	// waitBudgetMs (set only for an explicit ping, which passes its own firstDataTimeoutMs)
	// bounds THIS waiter's join on the shared ping: the ping must not sit out the shared
	// ping's full deadline plus its condemnation confirmation, so the budget expires the
	// join early while the ping itself keeps running for the other waiters.
	private async _ensureLiveness(adapter: IDbAdapterInternal, signal?: AbortSignal, startProbe = true, waitBudgetMs?: number): Promise<LivenessJoin> {
		// An already-aborted caller must not start the ping (it has already given up on the
		// query) nor wait out a shared one - execStream re-checks the signal right after and
		// ends the call as aborted. Checked first so a cancelled request does not even warm
		// the pool.
		if (signal?.aborted) return 'none'
		// Join an in-flight ping first: a ping already started (for idle or suspicion) must
		// be awaited by every new caller, otherwise a caller could slip past it on a freshly
		// updated idle clock and hit the very socket the ping was about to condemn. The
		// "another query is in flight" check below only gates *starting* a new ping, never
		// joining an existing one.
		let p = this._livenessPromise
		if (!p && startProbe) {
			// Never start a ping while another query is in flight: this call's own slot is
			// already reserved (execStream bumped _active before calling), so "no other query
			// running" is _active === 1. The ping probes the pool's *next* socket, not the
			// one a concurrent query holds, so it would test the wrong thing and add a
			// needless roundtrip. _probesInFlight additionally blocks a second probe while any
			// previous probe's adapter call is still running (or within its orphan grace).
			if (this._active > 1 || this._probesInFlight > 0) return 'none'
			const idle = performance.now() - this._lastUseAt > LIVENESS_IDLE_THRESHOLD_MS
			if (!idle && !this._suspect) return 'none'
			// The ping may clear _suspect only if no newer suspicion was raised while it ran;
			// a suspicion raised during the flight survives a later successful ping.
			const epoch = this._suspectEpoch
			p = this._livenessPromise = this._runLivenessPing(adapter)
				.then((outcome) => {
					if (outcome === 'alive') {
						if (this._suspectEpoch === epoch) this._suspect = false
					} else {
						this._raiseSuspicion()
					}
				})
				.catch((err) => {
					// Every ping failure raises suspicion - including the unconfirmed
					// condemnation, which is then rethrown so the waiting query fails instead
					// of running on the socket that may still be half-open.
					this._raiseSuspicion()
					if (err instanceof LivenessUnconfirmedError) throw err
				})
				.finally(() => {
					this._lastUseAt = performance.now()
					this._livenessPromise = undefined
				})
		}
		// An explicit ping (startProbe=false) must not start a fresh probe; without a
		// shared one in flight there is nothing to await.
		if (!p) return 'none'
		// Join the in-flight ping. The join settles when the shared ping does, or when the
		// caller's signal aborts. For an explicit ping carrying its own first-phase budget
		// (waitBudgetMs) the join is additionally raced against that budget so the ping is
		// bounded by firstDataTimeoutMs instead of the shared ping's full deadline plus its
		// condemnation confirmation; when the budget wins, only THIS waiter lets go early and
		// the shared ping keeps running for the other waiters.
		const join = ((): Promise<void> => {
			if (!signal) return p.then(() => {})
			return new Promise<void>((resolve, reject) => {
				// Re-check aborted inside the synchronous executor: the ping's own synchronous
				// adapter call above could have aborted the external signal after the check at the
				// top of this method but before this listener was registered, and addEventListener
				// does not deliver an abort that already happened.
				if (signal.aborted) { resolve(); return }
				// The listener is removed on both exits so a long-lived signal reused across
				// queries (e.g. an application shutdown signal) does not accumulate abort
				// listeners. onAbort (addAbortListener) also prevents a previously-registered
				// listener on the same signal from blocking this wait with
				// stopImmediatePropagation().
				const off = onAbort(signal, resolve)
				p.then(
					() => { off(); resolve() },
					// An unconfirmed condemnation must fail THIS caller, not just the next query:
					// it is the one outcome the ping does not swallow (see _runLivenessPing).
					(err) => { off(); reject(err) },
				)
			})
		})()
		if (waitBudgetMs !== undefined && waitBudgetMs > 0) {
			// The budget bounds only THIS waiter's join, never the shared ping itself: the
			// timer races the join and, when it wins, only this caller lets go early while the
			// ping keeps running for the other waiters. The timer is cleared on either outcome
			// so a large budget (a long ping deadline) does not leave a dangling timer behind
			// after the shared ping already settled.
			// WHICH side won is material: a timer win means the budget was fully consumed by
			// the wait, so the explicit ping must fail as TIMEOUT without sending its query
			// (the shared probe has not finished, so the socket is not yet known healthy and a
			// condemned teardown may still be pending). The race must not be decided by
			// recomputing the elapsed time afterwards - Node truncates a fractional timer
			// delay, so the timer can fire while the measured elapsed time is still below the
			// budget, which would misclassify the budget win as a probe completion.
			let budgetTimer: ReturnType<typeof setTimeout> | undefined
			const winner = await Promise.race([
				join.then(() => 'joined' as const),
				new Promise<'budget'>((resolve) => {
					budgetTimer = setTimeout(() => resolve('budget'), waitBudgetMs)
					budgetTimer.unref?.()
				}),
			])
			if (budgetTimer) clearTimeout(budgetTimer)
			return winner === 'budget' ? 'timed-out' : 'joined'
		}
		await join
		// Reaching the join means this caller actually awaited a shared probe to completion
		// (either the one in flight or, for startProbe, one it started): only then has part of
		// the first-phase budget been spent waiting, so only then may execStream debit it.
		return 'joined'
	}

	// The ping runs straight through the adapter (not through execStream) so it cannot
	// trigger liveness recursively. Its failure is swallowed on purpose for every outcome
	// except an unconfirmed condemnation: whether the ping times out or the driver throws,
	// the connection is being torn down by the adapter's abort path, and the caller's real
	// query must not be failed by the ping itself - it goes out on a fresh connection
	// instead. The one exception is a condemned socket whose teardown is NOT confirmed in
	// time: running the query then would risk grabbing the half-open socket the probe just
	// caught, so that case throws LivenessUnconfirmedError and the query is failed. The
	// outcome distinguishes 'alive' (finish without an error) from 'suspect' (any failure
	// that is NOT a connection failure - the socket stays in the pool) and 'condemned'
	// (connection failure / timeout / rejection - the socket is torn down, and the adapter's
	// settle is awaited as the confirmation that it cannot be handed out again).
	private async _runLivenessPing(adapter: IDbAdapterInternal): Promise<LivenessOutcome> {
		// The probe occupies a flight slot from here until its adapter promise settles or
		// the orphan grace passes - not merely until the 5s wait deadline below. A driver
		// stuck in cancel after the deadline still holds a pool slot, and _ensureLiveness
		// must not start a second probe over it.
		this._probesInFlight++
		let released = false
		// Each probe releases its own slot exactly once - on settle or on grace. The
		// release is idempotent and closure-local, so a late settle of an already-orphaned
		// probe cannot release a newer probe's slot: the counter, not a shared boolean,
		// decides whether a ping may start. It also clears the grace timer, so a probe that
		// settles promptly does not leave a dangling 10 s timer (and its closure over this)
		// behind.
		let probeGrace: ReturnType<typeof setTimeout> | undefined
		const releaseProbe = (): void => {
			if (released) return
			released = true
			if (probeGrace) { clearTimeout(probeGrace); probeGrace = undefined }
			this._probesInFlight--
		}
		// The grace bounds only the teardown after the probe logically ended (finish or
		// timeout), not the probe itself - the 5s deadline already bounds that. It is
		// started at the logical end, so a driver hung in cancel still has the full grace
		// before it stops blocking the next probe.
		const startProbeGrace = (): void => {
			if (probeGrace) return
			probeGrace = setTimeout(releaseProbe, this._orphanGraceMs)
			probeGrace.unref?.()
		}
		const ctrl = new AbortController()
		// The terminal outcome, locked at the first event that settles the ping: a finish
		// ('alive' only if it carried no error, 'suspect' for a plain SQL error, 'condemned'
		// for a connection failure) or the 5s timeout ('condemned', locked BEFORE the abort
		// goes out so a late finish after the abort can't turn the timeout back into a
		// success). A later event is ignored.
		let settled = false
		let outcome: LivenessOutcome = 'suspect' as LivenessOutcome
		let giveUp!: () => void
		const gaveUp = new Promise<void>((resolve) => { giveUp = resolve })
		const abortTimer = setTimeout(() => {
			if (settled) return
			settled = true
			outcome = 'condemned'
			// Fix the outcome before the abort so a late finish can never turn this timeout
			// back into a success. The waiter is released on the same line; the abort below
			// follows it (the adapter's synchronous abort handler runs before the await
			// continues, which is fine - the result is already terminal).
			giveUp()
			startProbeGrace()
			ctrl.abort(new StreamAbort({
				message: `timeout: liveness ping got no data within ${humanMs(this._livenessTimeoutMs)}`,
				kind: 'timeout',
				code: 'TIMEOUT',
			}))
		}, this._livenessTimeoutMs)
		try {
			const run: Promise<void> = (async (): Promise<void> => {
				await adapter.execStream(adapter.pingQuery(), [], (event) => {
					if (event.kind !== 'finish' || settled) return
					settled = true
					// The finish ends the wait on its own; clear the timeout so a healthy
					// connection is not torn down because the adapter resolves late (or never)
					// in its own teardown after the finish was already delivered. That teardown
					// still holds a pool slot until settle, so its grace starts now too.
					clearTimeout(abortTimer)
					giveUp()
					startProbeGrace()
					// A connection-failure finish condemns the socket: abort the probe so the
					// adapter tears the connection down before the waiting query proceeds (the
					// abort handler runs synchronously, the waiter resumes only on the next
					// microtask). A plain SQL error is not a connection failure - the server
					// answered, so the socket is healthy and must stay in the pool. Wrapping in
					// StreamAbort keeps the adapter's abortError() from relabelling the failure.
					if (event.error === undefined) {
						outcome = 'alive'
					} else if (isConnectionFailure(event.error)) {
						outcome = 'condemned'
						ctrl.abort(new StreamAbort(event.error))
					} else {
						outcome = 'suspect'
					}
				}, ctrl.signal)
			})()
			// Settling (either side) ends the probe's terminal state if nothing else has,
			// then releases its slot. Locking settled here means a resolve without a finish
			// cannot be re-answered by a late finish (which would otherwise start a
			// pointless grace), and the reject branch also swallows the rejection so a
			// later reject (after the race settled) never becomes an unhandledRejection.
			run.then(
				() => {
					// A resolve WITHOUT a finish is an adapter bug: no error surfaced, but the
					// probe could not be served, so the socket is not trusted (suspect) - not
					// condemned, since nothing claimed the socket is dead.
					if (!settled) { settled = true; outcome = 'suspect' }
					releaseProbe()
				},
				(reason) => {
					if (!settled) {
						settled = true
						outcome = 'condemned'
						// A rejection is an adapter crash the caller did not cause: the
						// connection state is unknown, so condemn the socket the same way the
						// timeout path does, before the waiter is released - not merely raise
						// suspicion for the next query. The rejection reason is folded into a
						// 'tx' error so the abort carries a structured reason, not the raw throw.
						ctrl.abort(new StreamAbort(toDbError(reason, 'tx')))
					}
					releaseProbe()
				},
			)
			// The race releases the waiter at the logical end (finish/timeout). For a
			// condemned outcome the confirmation is `run` settling (its own .then above), so
			// after the race the wait must still await that confirmation - bounded by the
			// orphan grace - before the caller's query may proceed. run may already have
			// settled (the common case), in which case the confirmation resolves immediately.
			await Promise.race([run, gaveUp])
			if (outcome === 'condemned') {
				await new Promise<void>((resolve, reject) => {
					let confirmationTimer: ReturnType<typeof setTimeout> | undefined
					const settleConfirmed = (): void => {
						if (confirmationTimer) clearTimeout(confirmationTimer)
						resolve()
					}
					run.then(settleConfirmed, settleConfirmed)
					confirmationTimer = setTimeout(() => {
						confirmationTimer = undefined
						reject(new LivenessUnconfirmedError())
					}, this._orphanGraceMs)
					confirmationTimer.unref?.()
				})
			}
		} catch (err) {
			// A ping crash must not fail the caller's query; it leaves the outcome as
			// 'suspect' so the next query pings again - EXCEPT an unconfirmed condemnation,
			// which is the one ping failure the caller's query must see (the socket may still
			// be half-open and re-issued).
			if (err instanceof LivenessUnconfirmedError) throw err
			if (!settled) { settled = true; outcome = 'suspect' }
		} finally {
			clearTimeout(abortTimer)
		}
		return outcome
	}

	// Raises the suspicion in one place so the epoch bump can never be missed. The
	// invariant "the epoch grows on every raise" is what lets a success that started
	// before the raise leave a newer suspicion alone (see _markUsed).
	private _raiseSuspicion(): void {
		this._suspect = true
		this._suspectEpoch++
	}

	// Records a query's end for the idle clock. A timeout, connect failure or abort leaves
	// the connection in an unknown state (it may be exactly the half-open socket the ping
	// is meant to catch): flag it suspect and bump the epoch. A successful query that
	// started after the last suspicion was raised (startEpoch unchanged) clears it - a live
	// query is the best proof there is, and relying only on the ping would loop forever on
	// slow-but-healthy connections. A query error does neither: the server answered, but a
	// failed statement is not proof the socket is fine.
	private _markUsed(error?: { kind?: TDbErrorKind; code?: string }, startEpoch?: number): void {
		const kind = error?.kind
		// COMMIT_TIMEOUT (kind 'tx') means the COMMIT got no confirmation, so the connection
		// is as suspect as after a timeout/abort. COMMIT_ABORTED (also 'tx') is the same: an
		// aborted/ambiguous COMMIT leaves the connection in an unknown state. COMMIT_ROLLED_BACK
		// does not: the server answered, so the socket is alive. Connection failures are
		// classified by the same predicate the auto-probe uses (isConnectionFailure), so a
		// FB_CONN_LOST/CONNECTION_LOST that a driver reports under kind 'query' (not just
		// 'connect'/'timeout'/'aborted') also flags the connection suspect instead of being
		// treated as a plain SQL error.
		if ((error !== undefined && isConnectionFailure(error)) || error?.code === 'COMMIT_TIMEOUT' || error?.code === 'COMMIT_ABORTED') {
			this._raiseSuspicion()
		} else if ((kind === undefined || error?.code === 'COMMIT_ROLLED_BACK') && startEpoch === this._suspectEpoch) {
			this._suspect = false
		}
		this._lastUseAt = performance.now()
	}

	public async exec(query: string, params: TDbParam[], options?: TExecOptions): Promise<TResult<TDbRes[], TDbError>> {
		const results: TDbRes[] = []
		let current: TDbRes | undefined
		// Whether `current` was opened by a real `schema` event (rather than by
		// ensureCurrent below). A row is only attached to a result that declared its
		// columns: a row arriving with no schema is a driver bug and stays dropped, even
		// after a rowsAffected/outParams event materialised an empty result.
		let currentHasSchema = false
		let execError: TDbError | undefined
		// rowsAffected / outParams may legally arrive with no preceding schema (a DML
		// statement, or an out-only bind), so give them a result to attach to instead of
		// silently dropping them. A row with no schema is a driver bug and stays dropped.
		const ensureCurrent = (): TDbRes => {
			if (!current) {
				current = { schema: [], rows: [] }
				results.push(current)
			}
			return current
		}
		// Validate the silence deadlines before running: a bad value is a programming
		// error and must reject from exec() too. execStream already validates its own
		// deadlines, but with an 'execStream:' prefix; exec re-checks up front so the
		// TypeError carries its own 'exec:' prefix.
		// Read the silence deadlines once: a getter answering a valid value to this
		// validation and a different one to execStream's re-read would escape it. Snapshot
		// the validated values and hand execStream that snapshot.
		const firstTimeout = timeoutOption(options?.firstDataTimeoutMs, FIRST_DATA_TIMEOUT_MS)
		const idleTimeout = timeoutOption(options?.idleTimeoutMs, NEXT_ROW_TIMEOUT_MS)
		assertTimeoutMs('exec: firstDataTimeoutMs', firstTimeout)
		assertTimeoutMs('exec: idleTimeoutMs', idleTimeout)
		const opts: TExecOptions = { signal: options?.signal, firstDataTimeoutMs: firstTimeout, idleTimeoutMs: idleTimeout }
		try {
			await this.execStream(query, params, (event) => {
				if (event.kind === 'schema') {
					current = { schema: event.schema, rows: [] }
					currentHasSchema = true
					results.push(current)
				} else if (event.kind === 'row') {
					if (currentHasSchema) current?.rows.push(event.row)
				} else if (event.kind === 'rowsAffected') {
					// One result per affected statement. A rowsAffected event landing on a
					// result that already carries a count (two DML statements with no schema in
					// between) opens a fresh result instead of overwriting the first statement's
					// count. The same guard fires when the current result was opened by a
					// NON-empty schema: a rowsAffected belongs to a DML statement (which the
					// adapters open with an EMPTY schema), never to a SELECT/RETURNING result
					// set, so a count landing on one is the NEXT statement's - a SELECT followed
					// by a DML whose empty-schema boundary a driver omitted is otherwise
					// indistinguishable from a single statement that returned both rows and a
					// count. Grouping on the schema boundary (not the previous counter) is what
					// keeps the two apart.
					if (current?.rowsAffected !== undefined || current?.schema.length) {
						current = { schema: [], rows: [] }
						currentHasSchema = false
						results.push(current)
					}
					ensureCurrent().rowsAffected = event.count
				} else if (event.kind === 'outParams') {
					ensureCurrent().outParams = event.params
				} else if (event.kind === 'finish') {
					execError = event.error
				}
			}, opts)
		} catch (err) {
			return { ok: false, error: toDbError(err, 'query') }
		}
		if (execError !== undefined) return { ok: false, error: execError }
		return { ok: true, result: results }
	}

	// A query that has stopped sending data is cut off here, whatever the reason and
	// whatever the database. A lost connection the driver did not notice, a frozen server,
	// a statement waiting on a lock - none of them ends on its own, and the job above
	// would count as running forever and hold its pipe and its queue. The finish with
	// the error is given from here and the call returns at once; the adapter is only
	// asked to drop its connection, so a driver stuck in its own teardown cannot hold
	// it either.
	// Public entry point: auto-probe is always on for an arbitrary query. The internal
	// probe toggle (startProbe) is private, so a caller can never disable the auto-check
	// for its own statement - only ping(), which is itself a probe, passes false.
	public async execStream(query: string, params: TDbParam[], callback: (event: TDbStreamEvent) => void, options?: TExecOptions): Promise<void> {
		return this._execStream(query, params, callback, options, true)
	}

	private async _execStream(query: string, params: TDbParam[], callback: (event: TDbStreamEvent) => void, options?: TExecOptions, startProbe = true): Promise<void> {
		// The caller's requested first-phase deadline, before the shared-probe wait may deduct
		// from it (see the liveness block below). `let` because an explicit ping that joins a
		// shared auto-probe passes only its unspent budget on to its own query.
		let firstTimeout = timeoutOption(options?.firstDataTimeoutMs, FIRST_DATA_TIMEOUT_MS)
		const requestedFirstTimeout = firstTimeout
		const idleTimeout  = timeoutOption(options?.idleTimeoutMs, NEXT_ROW_TIMEOUT_MS)
		// Validate the silence deadlines first, before any driver is loaded: a negative,
		// NaN or infinite value would otherwise fire at once (or never) instead of failing
		// as the programming error it is. 0 means "no deadline for this phase". A bad value
		// is a programming error, so it throws a TypeError exactly like execTxDynamic's
		// timeout validation instead of being reported as a 'query' error.
		assertTimeoutMs('execStream: firstDataTimeoutMs', firstTimeout)
		assertTimeoutMs('execStream: idleTimeoutMs', idleTimeout)
		// Capture the signal once: the listener added below and the cleanup in the finally
		// must agree on the SAME signal object. Reading options.signal again at cleanup
		// would leave the listener registered on a signal the caller has since swapped out
		// or dropped (e.g. from inside a row handler).
		const signal = options?.signal
		// An already-aborted external signal must not even load the driver: end the call
		// as aborted before any driver module is imported.
		if (signal?.aborted) {
			// The finish reaches the consumer's callback too; a throw from that handler must
			// not reject execStream (symmetric with the other finish paths).
			invokeConsumer(callback, { kind: 'finish', error: abortError(safeReason(signal)) }, () => {})
			return
		}
		let adapter: IDbAdapterInternal
		try {
			// The adapter load (driver import, first pool connect) is shared and must not be
			// cancelled for everyone, but a cancellation while it is still loading must end
			// THIS call as aborted now rather than waiting out the load and then mislabelling
			// its outcome. awaitWithSignal lets this waiter go early, the load keeps running.
			adapter = await awaitWithSignal(this._adapter(), signal)
		} catch (err) {
			// The driver is missing (an optional peer dependency), the kind is unknown, or the
			// caller aborted during the load: end with a finish instead of a bare rejection,
			// matching exec()'s contract.
			invokeConsumer(callback, { kind: 'finish', error: signal?.aborted ? abortError(safeReason(signal)) : toDbError(err, 'connect') }, () => {})
			return
		}
		// Reserve this call's slot BEFORE the liveness decision: _ensureLiveness starts a ping
		// only when this call is the sole admitted one (_active === 1), and holding the slot
		// from here (rather than after the ping) closes the window where the ping's shared
		// promise is cleared but its waiters have not yet re-entered the adapter - without it a new
		// call would see _active === 0 and start a second ping while the first was still in
		// flight. The slot is released when the adapter call settles (run.then below), or by an
		// explicit decrement on the paths that never launch it (abort while waiting on the ping,
		// a synchronous throw): holding it until the adapter call settles - not until this public
		// call stops waiting - mirrors the probe's flight slot (_probesInFlight), because a driver
		// stuck in cancel after a timeout still holds a pool slot and a concurrent ping would
		// test the wrong socket.
		this._active++
		// Whether the adapter call below was launched, and whether it has settled. The slot
		// is released only after BOTH the call's outcome is published (_markUsed in the
		// finally) AND the adapter call has settled - or the orphan grace below expired -
		// so a concurrent ping can never read a stale suspicion nor probe a socket a driver
		// is still tearing down.
		let runStarted = false
		let runSettled = false
		let outcomePublished = false
		let orphaned = false
		let slotReleased = false
		// Declared outside the try so the surrounding catch shares the terminal guard with
		// every other publication path: exactly one finish, whatever throws on any path.
		let settled = false
		let endError: TDbError | undefined
		// The finish handler receives the SAME error object _markUsed inspects below: a consumer
		// mutating error.kind/error.code would otherwise change how the connection's health is
		// judged after the call. Snapshot the two fields _markUsed keys on at each assignment.
		let endMark: { kind?: TDbErrorKind; code?: string } | undefined
		let orphanTimer: ReturnType<typeof setTimeout> | undefined
		// Idempotent and throw-free by construction: it only guards on two booleans and
		// decrements a counter, so the surrounding finally can rely on it never breaking
		// the structural slot guarantee (unlike _markUsed, which is wrapped defensively).
		const releaseSlot = (): void => {
			if (slotReleased || !outcomePublished) return
			if (runStarted && !runSettled && !orphaned) return
			slotReleased = true
			this._active--
		}
		// The slot reserved above is released in the surrounding finally on every path -
		// the abort below, a throw before the inner try/finally, and the normal run through
		// releaseSlot - so _active can never leak and leave liveness permanently disabled.
		try {
			// Before a query that follows a long idle, probe the connection with a short
			// liveness ping: a server/NAT/firewall may have dropped the idle socket without
			// the client noticing (half-open), and the real query would otherwise hang until
			// its silence deadline. The ping tears such a socket down so the query runs on a
			// fresh one. Skipped when the caller already aborted.
			const livenessStart = performance.now()
			const liveness = await this._ensureLiveness(adapter, signal, startProbe, startProbe ? undefined : firstTimeout)
			// An explicit ping (startProbe=false) that joined a shared auto-probe waited with its
			// own first-phase budget as the bound; deduct the time actually spent waiting so the
			// ping query itself only gets the unspent remainder. The shared probe keeps running
			// for the other waiters (see _ensureLiveness). Deduct ONLY when the ping actually
			// joined a foreign probe to completion ('joined'): 'timed-out' is an immediate TIMEOUT
			// below (no query sent, nothing to debit), and 'none' means no probe was in flight -
			// the sub-millisecond call overhead must not round up into a consumed budget (a 1ms
			// firstDataTimeoutMs would otherwise become an instant TIMEOUT with no query sent).
			// The remainder stays unrounded; setTimeout truncates it when the deadline is armed,
			// so the query never gains more than one timer tick of unearned budget.
			if (!startProbe && liveness === 'joined') {
				const waited = performance.now() - livenessStart
				firstTimeout = Math.max(0, firstTimeout - waited)
			}
			// The epoch the query's own outcome is compared against when deciding whether its
			// success may clear the suspicion (a suspicion raised later must not be erased).
			const startEpoch = this._suspectEpoch
			// A cancel that arrived while the call waited on the shared ping: _ensureLiveness
			// resolves on abort, but the query itself must not run on a signal the caller already
			// gave up on. End as aborted without touching the connection (the adapter call below
			// never launched, so the surrounding finally releases the slot).
			if (signal?.aborted) {
				invokeConsumer(callback, { kind: 'finish', error: abortError(safeReason(signal)) }, () => {})
				return
			}
			// The explicit ping's first-phase budget was fully consumed waiting on the shared
			// probe: fail now with a first-data timeout instead of sending the ping query. Two
			// paths converge here: 'timed-out' (the wait budget expired before the shared probe
			// finished - the socket is not yet known healthy, and sending the query would skip
			// the probe's possible condemnation) and 'joined' with the deduction eating the whole
			// budget (running the ping query with a zero/disarmed deadline would hang on a
			// half-open socket). Guarded by requestedFirstTimeout > 0 because firstDataTimeoutMs:
			// 0 means "no deadline" and must not be turned into an instant timeout ('timed-out'
			// can only arise with a positive budget, since waitBudgetMs > 0 is what arms the
			// budget timer in the first place, but the guard also covers the 'joined' path).
			if (!startProbe && requestedFirstTimeout > 0 && (liveness === 'timed-out' || firstTimeout === 0)) {
				settled = true
				const budgetError: TDbError = {
					message: `timeout: budget ${humanMs(requestedFirstTimeout)} was exhausted before the ping query could be sent (awaiting a shared connection check)`,
					kind: 'timeout',
					code: 'TIMEOUT',
				}
				invokeConsumer(callback, { kind: 'finish', error: budgetError }, () => {})
				// Only 'joined' (the shared probe actually finished, then the deduction ate the
				// whole budget) carries a real query outcome to bookkeep: a timeout there leaves
				// the connection suspect and advances the idle clock, exactly like the normal
				// timeout path. 'timed-out' means the ping merely did not wait out the shared
				// probe - the socket is not known unhealthy - so the connection state must stay
				// untouched: the shared probe's own outcome updates it, and a suspicion raised
				// here (an epoch bump) would survive a later successful probe, forcing an extra
				// check on the next query. Wrapped like the inner finally's _markUsed so a throw
				// cannot break the structural slot guarantee in the surrounding finally.
				if (liveness === 'joined') {
					try { this._markUsed(budgetError, startEpoch) } catch { /* never break the structural slot guarantee */ }
				}
				return
			}
			const abort = new AbortController()
			let timer: ReturnType<typeof setTimeout> | undefined
			let giveUp!: () => void
			// Whether the adapter has signalled it is inside COMMIT (its onCommitting hook): an
			// abort or silence deadline from then on has an ambiguous outcome and must not be
			// reported as a plain ABORTED / TIMEOUT a retry loop would re-run.
			let committing = false
			const gaveUp = new Promise<void>((resolve) => { giveUp = resolve })

			const timeoutError = (phase: 'first' | 'idle', ms: number): TDbError => ({
				message: phase === 'first'
					? `timeout: no data from the database within ${humanMs(ms)} after the query was sent`
					: `timeout: no new data from the database within ${humanMs(ms)}`,
				kind: 'timeout',
				// An identifier keeps this synthetic error recognizable to isDbError() (the
				// message is dynamic and there is no stack to fall back on).
				code: 'TIMEOUT',
			})
			// Ends the call from here: tells the adapter to tear its connection down, hands
			// the error to the callback and releases the race, all at once.
			const finishEarly = (error: TDbError): void => {
				if (settled) return
				// The error is already classified by the caller: the signal handler turns an
				// external abort into COMMIT_ABORTED when it lands inside COMMIT, the silence
				// timer fires with COMMIT_TIMEOUT, and the rejection branch keeps a known
				// commit code. finishEarly must not re-classify by kind, or an adapter that
				// rejects with kind 'aborted' + code 'COMMIT_ABORTED' would lose its own
				// diagnostic to a fresh commitAbortedError(safeReason(signal)).
				settled = true
				clearTimeout(timer)
				endError = error
				endMark = error && { kind: error.kind, code: error.code }
				// The signal carries the very error that is reported here (StreamAbort), not a
				// bare Error around its message: an adapter - or any other subscriber - that maps
				// the reason back through abortError() gets this error with its own kind and code,
				// so a timeout stays a timeout instead of turning into a generic abort.
				abort.abort(new StreamAbort(error))
				// The finish reaches the consumer's callback too. A throw from that handler
				// has nowhere left to report and must not reach the driver either, so it is
				// dropped. This also covers finishEarly being called from the catch below.
				invokeConsumer(callback, { kind: 'finish', error }, () => {})
				giveUp()
			}

			// Re-arming the silence timer per row used to be clearTimeout + setTimeout, which
			// allocates a fresh Timeout object on every row - measurable on millions of rows.
			// The deadline and the error text stay the same between rows, so refresh() the
			// existing timer (O(1), no allocation) and only rebuild it when the deadline itself
			// changes (first data -> idle). pendingError is read at fire time so the timer always
			// reports the current phase, not the one it was first armed with.
			let timerMs: number | undefined
			let pendingError: TDbError | undefined
			const arm = (ms: number, error: TDbError): void => {
				pendingError = error
				if (ms === 0) {
					// 0 means "no deadline for this phase": disarm the timer entirely.
					clearTimeout(timer)
					timer = undefined
					timerMs = ms
					return
				}
				if (timer !== undefined && timerMs === ms) {
					timer.refresh()
				} else {
					clearTimeout(timer)
					timerMs = ms
					timer = setTimeout(() => finishEarly(pendingError!), ms)
				}
			}
			// Both the deadline and the error text stay fixed between rows, so build the
			// two error objects once instead of allocating one per row (timeoutError()
			// used to run on every idle re-arm); arm() only refreshes the timer.
			const firstError = timeoutError('first', firstTimeout)
			const idleError = timeoutError('idle', idleTimeout)
			// A silence deadline that fires while the adapter is inside COMMIT: the server may
			// already have applied the changes, so it is a non-retryable COMMIT_TIMEOUT, not a
			// plain idle TIMEOUT.
			const commitTimeoutError: TDbError = {
				message: `COMMIT outcome unknown: no confirmation from the database within ${humanMs(idleTimeout)}`,
				kind: 'tx',
				code: 'COMMIT_TIMEOUT',
			}
			// An adapter that rejects (or resolves without a finish) AFTER signalling COMMIT
			// (onCommitting) may already have applied the changes: the commit outcome is unknown,
			// so a plain 'query' error here would let a retry loop re-run them. Report the
			// ambiguous outcome (kind 'tx' + code COMMIT_ABORTED, like commitTimeoutError) with
			// the original cause preserved, and let _markUsed flag the connection suspect.
			const commitFailedError = (cause: TDbError): TDbError => ({
				...cause,
				kind: 'tx',
				code: 'COMMIT_ABORTED',
				message: `${cause.message} (COMMIT outcome unknown)`,
			})
			let offExternal: (() => void) | undefined
			// From here the connection is demonstrably busy: concurrent callers see _active > 0
			// and skip the ping while a real query is running. The first-response timer and the
			// external-abort subscription are set up INSIDE the protected region below (not before
			// it): the finally clears the timer and removes the listener, and if onAbort() throws
			// - e.g. a JavaScript caller passing a non-AbortSignal object - that cleanup must still
			// run, otherwise the armed first-response timer would stay active for its whole deadline
			// and keep the process alive long after the finish was published.
			try {
				arm(firstTimeout, firstError)
				// Forward the external signal to the internal controller, which is what the adapter
				// listens to. The two awaits above (the adapter load and the shared ping) each had an
				// aborted re-check on their other side, so by here the signal is not yet aborted.
				if (signal) {
					// An external abort that lands while the adapter is inside COMMIT has an
					// ambiguous outcome (the server may already have applied the changes): classify
					// here so finishEarly receives the final error and never re-classifies by kind
					// (which would overwrite a rejection that already carried a known commit code).
					offExternal = onAbort(signal, () => finishEarly(committing ? commitAbortedError(safeReason(signal)) : abortError(safeReason(signal))))
				}
				// The adapter signals it is about to send COMMIT through this separate hook (not
				// through the stream callback, so the consumer's event type stays TDbStreamEvent).
				// From here an abort or deadline has an ambiguous outcome, so re-arm the silence
				// timer to report COMMIT_TIMEOUT; the signal handler maps an external abort to
				// COMMIT_ABORTED. Only the FIRST signal arms: a repeated one must not reset the
				// COMMIT deadline and give a misbehaving adapter unlimited time.
				const onCommitting = (): void => {
					// A late hook (the adapter enters COMMIT after the call already ended, e.g. a
					// timeout/abort published the finish) must not re-arm the timer and hold the
					// process for a fresh idleTimeout after cleanup already ran.
					if (settled || committing) return
					committing = true
					arm(idleTimeout, commitTimeoutError)
				}
				const run = adapter.execStream(query, params, (event) => {
					if (settled) return
					if (event.kind === 'finish') {
						settled = true
						clearTimeout(timer)
						endError = event.error
						// A finish error landing after onCommitting (the COMMIT may already have
						// been applied) must not surface as a plain query/timeout/abort a retry
						// loop would re-run: remap it to the ambiguous commit outcome, symmetric
						// with the promise-rejection path. Only an explicitly classified COMMIT
						// outcome stays as-is - an exact match against KNOWN_COMMIT_CODES
						// (COMMIT_ABORTED/COMMIT_TIMEOUT/COMMIT_ROLLED_BACK). Anything else is an
						// unknown outcome once COMMIT has started, including a bare kind 'tx' (a
						// non-COMMIT tx error, e.g. a lost connection the adapter labels "not
						// committed") and a code that merely *starts with* 'COMMIT_' but is not
						// one the facade itself emits.
						if (committing && endError && !KNOWN_COMMIT_CODES.has(endError.code ?? '')) {
							endError = commitFailedError(endError)
						}
						endMark = endError && { kind: endError.kind, code: endError.code }
						// The finish is the terminal event and ends the caller's wait on its own:
						// the adapter must not strand the caller by resolving late (or never) in
						// its own teardown after the finish was already delivered.
						giveUp()
					} else {
						// Once inside COMMIT the adapter must not emit further data; if it does,
						// that data must not downgrade the COMMIT deadline back to a plain timeout.
						if (!committing) arm(idleTimeout, idleError)
					}
					// The consumer's callback runs synchronously inside the driver's own event
					// handlers (mssql request.on('row'), pg q.on('row'), ora stream.on('data'),
					// fb sequentially). A throw here would otherwise reach the driver's
					// EventEmitter and become an uncaughtException or corrupt the driver, so it
					// is caught and turned into the error of the final finish.
					invokeConsumer(callback, event.kind === 'finish' ? { kind: 'finish', error: endError } : event, (err) => {
						// A late rejection - a consumer returning a thenable despite the sync-observer
						// contract - must not abort a query already inside COMMIT: the COMMIT outcome is
						// the adapter's to report, and a consumer error here is not evidence the COMMIT
						// failed. Drop it (the finish event, already guarded by `settled`, ends the call
						// on the adapter's own terms).
						if (committing) return
						// The rejection/throw handler must itself never throw (a hostile thrown value
						// with a throwing getter): fall back like the outer catch instead of letting
						// the error escape into the driver or surface as an unhandled rejection.
						let e: TDbError
						try { e = consumerError(err) } catch { e = { message: 'unknown error', kind: 'query' } }
						finishEarly(e)
					})
				}, abort.signal, onCommitting)
				runStarted = true
				// The reserved slot is released only after the adapter call settles (either side)
				// AND the outcome is published in the finally below - see releaseSlot. Settling
				// here only records the fact; the finally decides when both halves are done. Both
				// handlers resolve (the returned promise never rejects), so no unhandledRejection
				// comes from this chain.
				run.then(
					() => { runSettled = true; if (orphanTimer) clearTimeout(orphanTimer); releaseSlot() },
					() => { runSettled = true; if (orphanTimer) clearTimeout(orphanTimer); releaseSlot() },
				)

				await Promise.race([run, gaveUp])
				// A well-behaved adapter ends with a finish event (which set `settled` above). If
				// the adapter resolved without one (an adapter bug), the consumer must not mistake
				// an incomplete stream for a complete one - report the contract violation as an
				// error finish, not a successful empty finish.
				if (!settled) {
					settled = true
					const contractError = toDbError(new Error('adapter resolved without emitting a finish event'), 'query')
					endError = committing ? commitFailedError(contractError) : contractError
					endMark = endError && { kind: endError.kind, code: endError.code }
					invokeConsumer(callback, { kind: 'finish', error: endError }, () => {})
				}
			} catch (err) {
				// A synchronous throw from the adapter - a non-async implementation throwing
				// before it returns its promise, or queryStream on Oracle rejecting run without
				// emitting a finish. exec() catches this above, but a direct execStream call must
				// also end with a finish rather than a bare rejection, and the cleanup below must
				// still run (the external-abort listener was already added above). The adapter
				// call never launched, so releaseSlot below frees the reserved slot right after
				// the outcome is published.
				// The error is built with a fallback (like the outer catch), so toDbError throwing
				// on an exotic value cannot leave the finally's _markUsed() with an empty endError.
				let e: TDbError
				try { e = toDbError(err, 'query') } catch { e = { message: 'unknown error', kind: 'query' } }
				// A rejection/sync throw after onCommitting() means the COMMIT may already have
				// applied: remap to the ambiguous outcome. finishEarly() only remaps an 'aborted'
				// error itself, so the 'query' kinds are remapped here - except a KNOWN commit
				// code (e.g. COMMIT_ROLLED_BACK), which must survive a rejection exactly as it
				// survives the finish event above.
				if (committing && !KNOWN_COMMIT_CODES.has(e.code ?? '')) e = commitFailedError(e)
				finishEarly(e)
			} finally {
				clearTimeout(timer)
				offExternal?.()
				// A throw from _markUsed must not break the structural slot guarantee below;
				// it only reads/writes instance state, so a failure there never changes the
				// public outcome either way.
				try { this._markUsed(endMark, startEpoch) } catch { /* never break the structural slot guarantee */ }
				// The outcome is now visible to the next caller (suspicion, idle clock). Only
				// then may the slot go: releaseSlot needs both this and the adapter call having
				// settled, so a concurrent ping can never read a stale suspicion or probe a
				// socket a driver is still tearing down.
				outcomePublished = true
				releaseSlot()
				// A launched run still unsettled after the outcome is published is a driver
				// tearing the socket down (or hung in cancel on a dead socket): give it the
				// grace, then release the slot anyway so one orphan does not disable liveness
				// forever on the pool's other idle sockets.
				if (runStarted && !runSettled && !orphaned) {
					orphanTimer = setTimeout(() => { orphaned = true; releaseSlot() }, this._orphanGraceMs)
					orphanTimer.unref?.()
				}
			}
		} catch (err) {
			// A throw from liveness or from the setup before the inner try must still end
			// the call as a finish, never a bare rejection. But this catch also sees throws
			// from the inner catch/finally AFTER the finish was already published, so it
			// must go through the same terminal guard as every other path: publish only if
			// no outcome is out yet; a cleanup error after the outcome must not re-answer it.
			// The error is built BEFORE settled is locked, with a fallback that does not call
			// toDbError, so a throw while reading an exotic thrown value (a throwing
			// getter/toString) can never leave the call with zero finish.
			if (!settled) {
				let error: TDbError
				if (err instanceof LivenessUnconfirmedError) {
					// The liveness ping condemned the socket but its teardown was never
					// confirmed: the query was withheld so it would not grab the half-open
					// socket, and now the caller learns why via a connection-level error.
					error = { message: err.message, kind: 'connect' }
				} else {
					try { error = toDbError(err, 'query') } catch { error = { message: 'unknown error', kind: 'query' } }
				}
				settled = true
				invokeConsumer(callback, { kind: 'finish', error }, () => {})
			}
		} finally {
			// Structural guarantee: whatever happens between _active++ above and here - a
			// throw from _ensureLiveness or from the setup before the inner try - the slot
			// still goes back. The normal paths have already released it (slotReleased) or
			// deliberately hold it until the adapter call settles / the grace passes
			// (runStarted && !runSettled && !orphaned), which must not be pre-empted here.
			if (!slotReleased && !(runStarted && !runSettled && !orphaned)) {
				slotReleased = true
				this._active--
			}
		}
	}

	public async version(options?: TExecOptions): Promise<TResult<string, TDbError>> {
		// Validate the silence deadlines before loading the adapter: an unknown `kind`
		// together with a bad timeout must fail as the programming error it is (TypeError),
		// not as a 'connect' error from a driver that never should have been loaded.
		const firstTimeout = timeoutOption(options?.firstDataTimeoutMs, FIRST_DATA_TIMEOUT_MS)
		const idleTimeout = timeoutOption(options?.idleTimeoutMs, NEXT_ROW_TIMEOUT_MS)
		assertTimeoutMs('version: firstDataTimeoutMs', firstTimeout)
		assertTimeoutMs('version: idleTimeoutMs', idleTimeout)
		const signal = options?.signal
		const opts: TExecOptions = { signal, firstDataTimeoutMs: firstTimeout, idleTimeoutMs: idleTimeout }
		// An already-aborted signal must not load the driver: fail as aborted (symmetric
		// with exec/execStream/execTxDynamic) instead of a missing driver surfacing as 'connect'.
		if (signal?.aborted) return { ok: false, error: abortError(safeReason(signal)) }
		let adapter: IDbAdapterInternal
		try {
			// The shared load must not be cancelled for everyone, but a cancellation while it
			// is still running must end THIS call as aborted now, not wait out the load and
			// then report its outcome (or a 'connect' failure) instead.
			adapter = await awaitWithSignal(this._adapter(), signal)
		} catch (err) {
			return { ok: false, error: signal?.aborted ? abortError(safeReason(signal)) : toDbError(err, 'connect') }
		}
		const res = await this.exec(adapter.versionQuery(), [], opts)
		if (res.ok) {
			const firstRow = res.result[0]?.rows[0]
			if (firstRow) {
				const v = Object.values(firstRow)[0]
				// A NULL (or an empty row) is "no version", not the string "null"/"undefined".
				if (v == null) return { ok: false, error: { message: 'no version returned', kind: 'query', code: 'NO_VERSION' } }
				return { ok: true, result: String(v) }
			}
			return { ok: false, error: { message: 'no version returned', kind: 'query', code: 'NO_VERSION' } }
		}
		// Some servers hide the primary version source from unprivileged users (Oracle's
		// v$version needs SELECT_CATALOG_ROLE). Fall back to a query anyone can run - but
		// only when the primary failed as a plain query: a timeout, abort or connect
		// failure would just repeat the same failure against the fallback and wait it out
		// again. A connection failure reported under kind 'query' (FB_CONN_LOST /
		// CONNECTION_LOST) is the same: the socket is dead, so the fallback would fail the
		// same way - report the original failure instead of masking it with a retry.
		if (res.error.kind === 'query' && !isConnectionFailure(res.error) && adapter.versionFallbackQuery) {
			// An abort that fired between the primary query and the fallback must not run
			// the fallback: it would come back 'aborted' and get folded into the primary
			// 'query' error as a confusing "fallback also failed" message. Report it directly.
			if (signal?.aborted) return { ok: false, error: abortError(safeReason(signal)) }
			const fb = await this.exec(adapter.versionFallbackQuery(), [], opts)
			if (fb.ok) {
				const firstRow = fb.result[0]?.rows[0]
				if (firstRow) {
					const v = Object.values(firstRow)[0]
					if (v == null) return { ok: false, error: { message: 'no version returned (fallback returned NULL)', kind: 'query', code: 'NO_VERSION' } }
					return { ok: true, result: String(v) }
				}
				// The fallback ran (so the primary failure is not the whole story) but also
				// returned no rows: report that instead of the primary error, which would
				// hide the fact that the fallback actually succeeded and came back empty.
				return { ok: false, error: { message: 'no version returned (fallback returned no rows)', kind: 'query', code: 'NO_VERSION' } }
			} else {
				// An abort during the fallback means the caller cancelled mid-flight: that is
				// the whole story, not a 'query' failure to fold into the primary error. Report
				// the abort directly instead of masking it behind the primary 'query' error.
				if (fb.error.kind === 'aborted') return { ok: false, error: fb.error }
				// A fallback that failed as timeout/connect/etc. (not a plain query error) is the
				// more meaningful outcome: keep ITS kind and code so a caller deciding on structured
				// fields sees the real failure, and fold the primary error into the message instead.
				if (fb.error.kind !== 'query' || isConnectionFailure(fb.error)) {
					const primaryDetail = res.error.code ? `${res.error.code} ${res.error.message}` : res.error.message
					return { ok: false, error: { ...fb.error, message: `${fb.error.message} (primary failed as query: ${primaryDetail})` } }
				}
				// Both failed as queries: report the primary error and keep the fallback's own reason
				// too, instead of hiding it. The fallback's own code goes into the message as well -
				// the error object keeps the primary's `code` (that is what callers retry on), so the
				// fallback's identifier must not be lost entirely.
				const fbDetail = fb.error.code ? `${fb.error.code} ${fb.error.message}` : fb.error.message
				return { ok: false, error: { ...res.error, message: `${res.error.message} (fallback also failed: ${fbDetail})` } }
			}
		}
		return { ok: false, error: res.error }
	}

	public kind(): TDbKind {
		return this._connection.kind
	}

	public title(): string {
		return dbTitle(this._connection)
	}

	public user(): string {
		return dbUser(this._connection)
	}

	/** Каталог метаданных БД (схемы, таблицы, представления, индексы, FK, рутины, триггеры, последовательности). */
	public get meta(): DbMeta {
		return (this._meta ??= new DbMeta(this))
	}

	// Accepts either the legacy positional timeout in milliseconds or a TTxOptions
	// object ({ timeoutMs, signal }). A number is kept for backward compatibility - a
	// bare timeout is the old call shape, and a signal alone is now expressible via
	// { signal }. The callback's resolved value is returned as the result, so a value
	// computed inside the transaction does not need a closure to escape.
	public async execTxDynamic<T = void>(cb: TDbTxCb<T>, options?: TTxOptions): Promise<TResult<T, TDbError>>
	/** @deprecated Pass { timeoutMs } instead of a bare number of milliseconds. */
	public async execTxDynamic<T = void>(cb: TDbTxCb<T>, timeoutMs?: number): Promise<TResult<T, TDbError>>
	public async execTxDynamic<T = void>(cb: TDbTxCb<T>, options?: number | TTxOptions): Promise<TResult<T, TDbError>> {
		// Validate the SHAPE of the second argument before reading any field off it: a value
		// in the positional slot that is neither a number nor a settings object (a JSON string
		// like "5000" parsed from a settings file) would silently read options?.timeoutMs ===
		// undefined and start the transaction without the requested deadline. Accept undefined
		// (absent), a number (the legacy positional timeout) or a non-null, non-array settings
		// object; reject everything else with a TypeError before any driver is loaded.
		if (options !== undefined && typeof options !== 'number' && (typeof options !== 'object' || options === null || Array.isArray(options))) {
			const got = options === null ? 'null' : Array.isArray(options) ? 'array' : typeof options
			throw new TypeError(`execTxDynamic: options must be a number of milliseconds, a settings object { timeoutMs, signal }, or undefined, got ${got}`)
		}
		const timeoutMs = typeof options === 'number' ? options : options?.timeoutMs
		const signal = typeof options === 'number' ? undefined : options?.signal
		// Validate the deadline before touching any driver: an invalid timeoutMs is a
		// programming error (a TypeError, per README) and must not be masked by a
		// connect error when the driver is missing.
		assertTimeoutMs('execTxDynamic: timeoutMs', timeoutMs)
		// An already-aborted signal should fail the transaction without loading a driver,
		// symmetric with execStream's early abort.
		if (signal?.aborted) return { ok: false, error: abortError(safeReason(signal)) }
		let adapter: IDbAdapterInternal
		try {
			// Same as execStream: a cancellation while the shared load is still running ends
			// THIS call as aborted now instead of waiting out the load and then reporting a
			// 'connect' error.
			adapter = await awaitWithSignal(this._adapter(), signal)
		} catch (err) {
			return { ok: false, error: signal?.aborted ? abortError(safeReason(signal)) : toDbError(err, 'connect') }
		}
		// The signal may have aborted right after the load resolved: do not open a
		// transaction the caller has already given up on.
		if (signal?.aborted) return { ok: false, error: abortError(safeReason(signal)) }
		// Reserve the slot, then share the same liveness admission as execStream: a tx started
		// while a streaming query's ping is in flight must wait for it, because the ping probes
		// the pool's NEXT socket - a tx racing it would grab exactly the half-open socket the
		// ping is about to condemn.
		this._active++
		let startEpoch = this._suspectEpoch
		try {
			await this._ensureLiveness(adapter, signal)
			// The epoch the tx's own outcome is compared against, read AFTER the ping: a
			// successful tx then counts as live proof and clears a suspicion the ping raised.
			// The comparison still protects a suspicion raised DURING the tx — its epoch is
			// newer, so the tx's own success leaves it alone.
			startEpoch = this._suspectEpoch
			// A cancel that arrived while the call waited on the shared ping must not open a
			// transaction the caller already gave up on.
			if (signal?.aborted) return { ok: false, error: abortError(safeReason(signal)) }
			const res = await adapter.execTxDynamic(cb, timeoutMs, signal)
			this._markUsed(res.ok ? undefined : res.error, startEpoch)
			return res
		} catch (err) {
			// The adapter contract is to resolve TResult, so a rejection here is an adapter
			// bug - report 'tx' (not a retryable 'query') and still record the use. The one
			// exception is an unconfirmed condemnation from the shared liveness ping: the tx
			// never opened, and the ping already raised suspicion, so report the connection
			// error without recording a use that never happened.
			if (err instanceof LivenessUnconfirmedError) {
				return { ok: false, error: { message: err.message, kind: 'connect' } }
			}
			const e = toDbError(err, 'tx')
			this._markUsed(e, startEpoch)
			return { ok: false, error: e }
		} finally {
			this._active--
		}
	}

	// Releases whatever the adapter holds between calls - the connection pool where the
	// driver has one, nothing for Firebird (each attach is closed by its own query). If
	// the adapter was never loaded, there is nothing to release.
	public async close(): Promise<void> {
		if (!this._adapterPromise) return
		// A load still in flight can reject (missing driver / unknown kind); there is
		// nothing to close then, so swallow it instead of making close() throw on a
		// machine that never had the driver installed.
		const adapter = await this._adapterPromise.catch(() => undefined)
		if (adapter) await adapter.close()
	}

	public async ping(options?: TExecOptions): Promise<TResult<null, TDbError>> {
		// Same as version(): a bad timeout must fail as a TypeError before any driver is
		// loaded, not surface as a 'connect' error.
		const firstTimeout = timeoutOption(options?.firstDataTimeoutMs, FIRST_DATA_TIMEOUT_MS)
		const idleTimeout = timeoutOption(options?.idleTimeoutMs, NEXT_ROW_TIMEOUT_MS)
		assertTimeoutMs('ping: firstDataTimeoutMs', firstTimeout)
		assertTimeoutMs('ping: idleTimeoutMs', idleTimeout)
		const signal = options?.signal
		const opts: TExecOptions = { signal, firstDataTimeoutMs: firstTimeout, idleTimeoutMs: idleTimeout }
		// An already-aborted signal must not load the driver: fail as aborted (symmetric
		// with exec/execStream/execTxDynamic) instead of a missing driver surfacing as 'connect'.
		if (signal?.aborted) return { ok: false, error: abortError(safeReason(signal)) }
		let adapter: IDbAdapterInternal
		try {
			// A cancellation during the shared load must end THIS call as aborted, exactly as
			// execStream's load does - without cancelling the load itself.
			adapter = await awaitWithSignal(this._adapter(), signal)
		} catch (err) {
			return { ok: false, error: signal?.aborted ? abortError(safeReason(signal)) : toDbError(err, 'connect') }
		}
		// Run the ping query through execStream, but never start a fresh auto-probe: an
		// explicit ping is itself a probe, and the auto-probe would not be bounded by
		// firstDataTimeoutMs. A shared probe already in flight is still awaited.
		let error: TDbError | undefined
		await this._execStream(adapter.pingQuery(), [], (event) => {
			if (event.kind === 'finish') error = event.error
		}, opts, false)
		if (error) return { ok: false, error }
		return { ok: true, result: null }
	}

}
