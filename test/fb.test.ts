import { test, type TestContext } from 'node:test'
import assert from 'node:assert/strict'
import { EventEmitter } from 'node:events'
import { createRequire } from 'node:module'
import { constants as bufferConstants } from 'node:buffer'
import { setTimeout as realSetTimeout, clearTimeout as realClearTimeout } from 'node:timers'
import { loadConnections, reachable, runDbSuite, connHost, connPort, scratchName, withScratchDrop } from './helpers'
import { DbConnection } from '../src/index'
import type { TDbStreamEvent } from '../src/index'
import { FbAdapter, buildQuery, execBlockBodyAt } from '../src/db/adapters/fb'
import { withTxTimeout } from '../src/db/helpers'
import type { TConnFb } from '../src/db/connection'

// Bounds a wait on a RESULT promise with an independent wall-clock timer from node:timers
// (unaffected by t.mock.timers). If the attach/abort never settles the promise, a bare
// `await p` would hang the suite — this races against a real 5s deadline instead.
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

// Bounds a wait on a condition using the real (unmocked) timer: mock timers freeze
// setTimeout, so the poll must use the saved real timer from node:timers, never the
// mocked one. A condition that never becomes true fails the test instead of hanging it.
async function waitFor(pred: () => boolean, what: string): Promise<void> {
	const deadline = Date.now() + 5000
	while (!pred()) {
		if (Date.now() >= deadline) assert.fail(`timed out waiting for ${what}`)
		await new Promise((resolve) => realSetTimeout(resolve, 1))
	}
}

// Captures setTimeout callbacks directly instead of MockTimers: MockTimers.enable()'s
// argument form flip-flopped between the deprecated array and the { apis } object across
// Node 20.x, and the API is absent before 20.4, so driving the deadline manually works on
// every Node the package supports (engines >=18.19). Each arm records the callback and its
// delay; calling fn() fires it. clearTimeout is a no-op so a fired timer's own cleanup
// never touches a real handle.
function captureTimers(t: TestContext): Array<{ fn: () => void; ms: number }> {
	const arms: Array<{ fn: () => void; ms: number }> = []
	t.mock.method(globalThis, 'setTimeout', (fn: () => void, ms?: number) => {
		arms.push({ fn, ms: ms ?? 0 })
		return { fn } as unknown as ReturnType<typeof setTimeout>
	})
	t.mock.method(globalThis, 'clearTimeout', () => {})
	return arms
}

const conns = await loadConnections()
const conn = conns?.fb ?? null
const skip = conn
	? ((await reachable(connHost(conn), connPort(conn))) ? false : 'fb: host unreachable')
	: 'fb: .connect.json missing'

runDbSuite('fb', conn, 'SELECT CAST(:v AS VARCHAR(20)) AS v FROM rdb$database', (table) => ({
	create: `CREATE TABLE ${table} (id INTEGER, name VARCHAR(20))`,
	insert: `INSERT INTO ${table} (id, name) VALUES (1, 'a')`,
	update: `UPDATE ${table} SET name = 'x' WHERE id = 1`,
	del: `DELETE FROM ${table} WHERE id = 1`,
	drop: `DROP TABLE ${table}`,
}), skip)

// review2 §3 (group A): out/inout binds are Oracle-only. fb rejects the direction in
// buildQuery before any attach, so this runs without a live database.
test('fb: an out param is rejected', async () => {
	const db = new DbConnection({ kind: 'fb', host: 'localhost', database: '/tmp/x.fdb', user: 'u', password: 'p' } as TConnFb)
	const r = await db.exec('SELECT 1 FROM rdb$database WHERE 1 = :v', [{ name: 'v', value: 1, direction: 'out' }])
	assert.equal(r.ok, false)
	if (!r.ok) assert.match(r.error.message, /fb: out parameters are not supported/)
})

// review2 §3 (group A): LOB and BigInt for Firebird. node-firebird uploads a Buffer/string
// value to a BLOB column automatically. The BIGINT test below round-trips a value beyond the
// safe JS Number range (2^53) exactly: numericMode 'string' decodes it as a string, while the
// default 'lossy' mode decodes through JS Number and silently rounds.
test('fb: Buffer round-trips through a BLOB column', { skip }, async () => {
	const db = new DbConnection(conn as TConnFb)
	// A run-wide unique name so a leftover table from an aborted run can neither fail the
	// CREATE (already exists) nor be dropped out from under another test; only a table
	// this test actually created is dropped.
	const table = scratchName('vv_ra_blob')
	try {
		const created = await db.exec(`CREATE TABLE ${table} (id INTEGER, data BLOB SUB_TYPE TEXT)`, [])
		assert.equal(created.ok, true, created.ok ? '' : created.error.message)
		if (!created.ok) return
		await withScratchDrop(db, `DROP TABLE ${table}`, async () => {
			const ins = await db.exec(`INSERT INTO ${table} (id, data) VALUES (1, :d)`, [{ name: 'd', value: Buffer.from('hello blob') }])
			assert.equal(ins.ok, true, ins.ok ? '' : ins.error.message)
			if (!ins.ok) return
			const sel = await db.exec(`SELECT data FROM ${table} WHERE id = 1`, [])
			assert.equal(sel.ok, true, sel.ok ? '' : sel.error.message)
			if (!sel.ok) return
			const row = sel.result[0]!.rows[0] as Record<string, unknown>
			assert.equal(Object.values(row)[0], 'hello blob')
		})
	} finally {
		await db.close()
	}
})

test('fb: bigint round-trips exactly with numericMode string', { skip }, async () => {
	const db = new DbConnection({ ...(conn as TConnFb), numericMode: 'string' } as TConnFb)
	const table = scratchName('vv_ra_big')
	try {
		const created = await db.exec(`CREATE TABLE ${table} (id INTEGER, n BIGINT)`, [])
		assert.equal(created.ok, true, created.ok ? '' : created.error.message)
		if (!created.ok) return
		const row = await withScratchDrop(db, `DROP TABLE ${table}`, async () => {
			const big = 9007199254740993n // 2^53 + 1, not exactly representable as a Number
			const ins = await db.exec(`INSERT INTO ${table} (id, n) VALUES (1, :n)`, [{ name: 'n', value: big }])
			assert.equal(ins.ok, true, ins.ok ? '' : ins.error.message)
			if (!ins.ok) return undefined
			const sel = await db.exec(`SELECT n FROM ${table} WHERE id = 1`, [])
			assert.equal(sel.ok, true, sel.ok ? '' : sel.error.message)
			if (!sel.ok) return undefined
			return sel.result[0]!.rows[0] as Record<string, unknown>
		})
		// A soft early-return (undefined) means the INSERT/SELECT never produced a row and
		// must fail the test; a cleanup DROP error is surfaced by withScratchDrop itself.
		assert.notEqual(row, undefined, 'the INSERT must succeed so the SELECT can read the value back')
		assert.equal(Object.values(row!)[0], '9007199254740993')
	} finally {
		await db.close()
	}
})

// review2 §4 (group C): node-firebird has no attach timeout, so a stuck attach (a driver
// that never calls its callback) used to hang for the OS's TCP timeout. With connectTimeout
// the socket is ripped and the call fails as kind 'connect' promptly. attach() is mocked to
// never answer and the connect-timeout deadline is captured and fired manually - no real network is involved.
test('fb: a stuck attach is cut off by connectTimeout', async (t) => {
	const timers = captureTimers(t)
	guardFbConnection(t)
	let destroyed = 0
	let attachStarted!: () => void
	const attachEntered = new Promise<void>((resolve) => { attachStarted = resolve })
	const fakeConn = { _isDetach: false, _retry_connection_id: undefined, _socket: { destroy: () => { destroyed += 1 } } }
	// Saved so an unfinished attach can be settled in the finally below (#68): if an
	// assertion above throws before the connect timeout fires, the attach stays stuck and
	// must be completed through its own callback before node:test restores the mocks.
	let savedCb!: (err: unknown, db: unknown) => void

	t.mock.method(fbLive, 'attach', (_options: unknown, cb: (err: unknown, db: unknown) => void) => {
		// node-firebird assigns the in-flight Connection synchronously; never call cb so
		// the attach stays stuck until the connect timeout tears the socket. Signal that
		// attach() ran (arming the connectTimeout timer) before the deadline is fired.
		savedCb = cb
		fbLive.connection = fakeConn
		attachStarted()
	})

	const adapter = new FbAdapter({ kind: 'fb', host: '127.0.0.1', database: '/tmp/x.fdb', user: 'u', password: 'p', connectTimeout: 500 } as TConnFb)
	let settled = false
	const p = adapter.execTxDynamic(async () => { throw new Error('body must not run') }).then((r) => { settled = true; return r })
	p.catch(() => {}) // handled at launch (#67): the result await comes only after the barrier waits

	let failed = false
	let caught: unknown
	try {
		// Wait for the explicit signal that attach() ran (bounded by a real timer so a mock
		// that never runs fails the test instead of hanging it), then for the connect-timeout
		// timer to actually be armed with the 500ms delay.
		await bounded(attachEntered, 'attach() to be called')
		await waitFor(() => timers.length >= 1, 'the connect-timeout timer to be armed')
		const firstArm = timers[0]
		assert.ok(firstArm, 'the connect-timeout timer must have been armed before the deadline fires')
		assert.equal(firstArm.ms, 500, 'the connect timeout must be armed with 500ms')

		// The attach must stay stuck until the deadline fires; then the timeout rips the socket.
		assert.equal(settled, false, 'the attach must stay stuck until the deadline')
		firstArm.fn()
		const r = await bounded(p, 'the connect timeout to settle the call')
		assert.equal(r.ok, false)
		if (!r.ok) assert.equal(r.error.kind, 'connect')
		assert.equal(destroyed, 1, 'the connect timeout must rip the stuck socket')
	} catch (err) {
		failed = true
		caught = err
	} finally {
		// Finish an attach an earlier assertion left stuck (never called back) and bound the
		// wait so the attach settles before node:test restores the mocks (#68); a cleanup
		// wait failure is secondary to the primary assertion error.
		if (!settled && savedCb) savedCb(new Error('fb: test cleanup: attach finished without its timeout'), undefined)
		await bounded(p, 'the stuck attach to settle on cleanup').catch(() => {})
	}
	if (failed) throw caught
})

// node-firebird stores the in-flight Connection on one global (exports.connection); the
// adapter reaches it through the same live require used by the code under test, so the
// attach function can be substituted and the connection handle observed.
const fbLive = createRequire(import.meta.url)('node-firebird') as {
	connection?: { _isDetach?: boolean; _retry_connection_id?: unknown; _socket?: { destroy(): void } | null }
	attach: (options: unknown, callback: (err: unknown, db: unknown) => void) => void
}

// node-firebird wire constants used to build BLOB column metadata in the mocks below.
const Const = createRequire(import.meta.url)('node-firebird/lib/wire/const') as { SQL_BLOB: number; isc_blob_text: number; isc_info_sql_stmt_insert: number }

// Tests that mock attach() also assign to fbLive.connection, and node:test only restores
// the mocked attach method — the connection property would otherwise leak into the next
// test (a later mock that never assigns would observe the previous test's connection).
// Save and restore it, or its absence, around every test that touches it.
function guardFbConnection(t: { after: (fn: () => void) => void }): void {
	const live = fbLive as unknown as Record<string, unknown>
	const had = Object.prototype.hasOwnProperty.call(live, 'connection')
	const saved = live.connection
	t.after(() => {
		if (had) live.connection = saved
		else delete live.connection
	})
}

// review3 1.3: two concurrent attaches overwrite the global handle, and the old timeout
// handler read that global at fire time - so the first timeout ripped the *second* attach's
// socket and left the first one hanging. The fix captures each attach's own connection
// synchronously right after calling attach(). This test drives the connect-timeout callbacks
// manually: after BOTH attaches enter, it fires only the FIRST timer and checks that it rips
// connA while connB (whose attach is still stuck) stays open. A sequential-execution
// regression would pass a count-only check; the pairing is what pins the fix.
test('fb: a connect timeout tears down its own socket, not a concurrent attach', async (t) => {
	guardFbConnection(t)
	let destroyedA = 0
	let destroyedB = 0
	const connA = { _isDetach: false, _retry_connection_id: undefined, _socket: { destroy: () => { destroyedA += 1 } } }
	const connB = { _isDetach: false, _retry_connection_id: undefined, _socket: { destroy: () => { destroyedB += 1 } } }

	// Capture the connect-timeout callbacks instead of letting them fire on the clock, so
	// the test can run each attach's timer individually and observe which socket it rips.
	const timers: Array<() => void> = []
	t.mock.method(globalThis, 'setTimeout', (fn: () => void) => {
		timers.push(fn)
		return { fn } as unknown as ReturnType<typeof setTimeout>
	})
	t.mock.method(globalThis, 'clearTimeout', () => {})

	let attachCall = 0
	let bothEntered!: () => void
	const bothEnteredP = new Promise<void>((resolve) => { bothEntered = resolve })
	t.mock.method(fbLive, 'attach', () => {
		attachCall += 1
		// node-firebird assigns the in-flight Connection to exports.connection
		// synchronously inside attach() - the second attach overwrites the first.
		fbLive.connection = attachCall === 1 ? connA : connB
		// never call cb: both attaches stay stuck so the timeout tears the socket.
		if (attachCall === 2) bothEntered()
	})

	const adapter = new FbAdapter({ kind: 'fb', host: '127.0.0.1', database: '/tmp/x.fdb', user: 'u', password: 'p', connectTimeout: 50 } as TConnFb)
	const a = adapter.execTxDynamic(async () => { throw new Error('body must not run') })
	const b = adapter.execTxDynamic(async () => { throw new Error('body must not run') })
	a.catch(() => {}) // handled at launch (#67): the result await comes only after the barrier waits
	b.catch(() => {})

	let failed = false
	let caught: unknown
	try {
		// Wait for BOTH attaches to have entered (the body runs on a microtask), so two
		// connect-timeout callbacks are captured and the first-timer/first-socket pairing is
		// well-defined. The wait lives inside the protected block so that a timeout (or any
		// later assertion) still runs the cleanup that settles attaches already started.
		await bounded(bothEnteredP, 'both attaches to enter')

		assert.equal(timers.length, 2, 'each attach must arm its own connect timeout')

		// Fire only the FIRST timer: it must rip its own (connA) socket and leave connB open.
		timers[0]()
		assert.equal(destroyedA, 1, 'the first timeout must tear down its own socket, not the concurrent attach')
		assert.equal(destroyedB, 0, 'the second attach must stay open until its own timer fires')

		// Fire the second timer too, so both calls settle and nothing dangles.
		timers[1]()
		const [ra, rb] = await bounded(Promise.all([a, b]), 'both attaches to tear down')
		assert.equal(ra.ok, false)
		if (!ra.ok) assert.equal(ra.error.kind, 'connect')
		assert.equal(rb.ok, false)
		if (!rb.ok) assert.equal(rb.error.kind, 'connect')
		assert.equal(destroyedA, 1, 'the first attach tears down its own socket exactly once')
		assert.equal(destroyedB, 1, 'the second attach tears down its own socket exactly once')
	} catch (err) {
		failed = true
		caught = err
	} finally {
		// On every path (including a failed assertion above) fire any remaining
		// connect-timeout mocks so both attach() calls settle, and bounded-wait them so
		// they finish before node:test restores the mocks. Firing an already-fired timer
		// is a no-op in the adapter's done(); allSettled waits for BOTH attaches instead of
		// Promise.all abandoning the second on the first rejection. A cleanup timeout is
		// secondary to the primary failure (re-thrown below), but with no primary failure
		// it is the only error and must surface.
		for (const tmr of timers) {
			try { tmr() } catch { /* already settled */ }
		}
		try {
			await bounded(Promise.allSettled([a, b]), 'both attaches to settle on cleanup')
		} catch (cleanupErr) {
			if (!failed) throw cleanupErr
		}
	}

	// The failure flag is kept separate from the caught value: a rejection that carries
	// `undefined` must still rethrow, so a bare `caught !== undefined` check would lose it.
	if (failed) throw caught
})

// If the attach does complete after the deadline (the socket survived long enough), the
// connection that came back has no one waiting for it. The fix drops it so it does not
// leak a socket; the old code ignored it (done() is a no-op once the timeout settled).
test('fb: an attach that completes after the timeout drops the connection', async (t) => {
	guardFbConnection(t)
	const timers = captureTimers(t)
	let dropped = 0
	let savedCb!: (err: unknown, db: unknown) => void
	let attachStarted!: () => void
	const attachEntered = new Promise<void>((resolve) => { attachStarted = resolve })
	const fakeDbConn = { _isDetach: false, _retry_connection_id: undefined, _socket: null as { destroy(): void } | null }

	t.mock.method(fbLive, 'attach', (_options: unknown, cb: (err: unknown, db: unknown) => void) => {
		savedCb = cb
		fbLive.connection = fakeDbConn
		attachStarted()
	})

	const adapter = new FbAdapter({ kind: 'fb', host: '127.0.0.1', database: '/tmp/x.fdb', user: 'u', password: 'p', connectTimeout: 50 } as TConnFb)
	const p = adapter.execTxDynamic(async () => { throw new Error('body must not run') })
	p.catch(() => {}) // handled at launch (#67): the result await comes only after the barrier waits

	let failed = false
	let caught: unknown
	let timeoutFired = false
	try {
		// Wait for the explicit signal that attach() ran (bounded by a real timer so a mock
		// that never runs fails loudly), then confirm the connect-timeout timer was armed with
		// the 50ms delay before firing it.
		await bounded(attachEntered, 'attach() to be called')
		await waitFor(() => timers.length >= 1, 'the connect-timeout timer to be armed')
		const firstArm = timers[0]
		assert.ok(firstArm, 'the connect-timeout timer must be armed before the deadline fires')
		assert.equal(firstArm.ms, 50, 'the connect timeout must be armed with 50ms')

		firstArm.fn() // the connect timeout fires; the attach is now settled
		timeoutFired = true
		const r = await bounded(p, 'the connect timeout to settle the call')
		assert.equal(r.ok, false)
		if (!r.ok) assert.equal(r.error.kind, 'connect')
		// the attach now completes late, with an open socket
		fakeDbConn._socket = { destroy: () => { dropped += 1 } }
		savedCb(null, { connection: fakeDbConn })
		assert.equal(dropped, 1, 'the late connection must be dropped, not leaked')
	} catch (err) {
		failed = true
		caught = err
	} finally {
		// Fire the connect timeout if an earlier assertion threw before it did, so the
		// stuck attach settles before node:test restores the mocks (#68); a cleanup wait
		// failure is secondary to the primary assertion error.
		if (!timeoutFired) timers[0]?.fn()
		await bounded(p, 'the stuck attach to settle on cleanup').catch(() => {})
	}
	if (failed) throw caught
})

// A driver callback that answers `cb(null, undefined)` AFTER the connect timeout already
// settled (a broken/odd release) must be ignored, not crash inside the driver's own
// callback: the settled branch of attach() is a no-op that must not read `.connection` of
// undefined and throw a TypeError there. The companion test below covers the same answer
// on an ACTIVE attach (before any deadline).
test('fb: a late attach answer without an error and without a db does not throw', async (t) => {
	guardFbConnection(t)
	let savedCb!: (err: unknown, db: unknown) => void
	let attached = false

	t.mock.method(fbLive, 'attach', (_options: unknown, cb: (err: unknown, db: unknown) => void) => {
		savedCb = cb
		attached = true
	})

	const adapter = new FbAdapter({ kind: 'fb', host: '127.0.0.1', database: '/tmp/x.fdb', user: 'u', password: 'p', connectTimeout: 30 } as TConnFb)
	const p = adapter.execTxDynamic(async () => { throw new Error('body must not run') })
	// Bound the wait: if the connect timeout ever stops firing, the test must fail fast
	// here instead of hanging on the result promise for the whole suite timeout.
	const r = await bounded(p, 'the connect timeout to settle the call')
	assert.equal(r.ok, false)
	if (!r.ok) assert.equal(r.error.kind, 'connect')
	// Confirm attach() actually ran and kept its callback before simulating the late
	// answer — otherwise the next line would throw a TypeError instead of exercising the
	// settled branch.
	assert.ok(attached, 'attach must have run and kept its callback')
	// The late answer carries no error and no connection: the `settled` branch must
	// simply do nothing instead of calling dropConnection(undefined).
	assert.doesNotThrow(() => savedCb(null, undefined))
})

// A driver that answers `cb(null, undefined)` on an ACTIVE attach (before any deadline)
// has handed back nothing to attach to: the adapter must reject with a 'connect' error at
// once and never run the transaction body. The companion test above covers the same answer
// arriving AFTER the timeout (the no-op settled branch).
test('fb: an active attach that answers without an error and without a db fails as connect', async (t) => {
	guardFbConnection(t)
	// The connect timer must not settle this scenario: cb(null, undefined) on an ACTIVE
	// attach is an immediate answer the adapter must reject with 'connect' at once. Mock
	// (and never fire) the connect timer so a regression that drops the answer on the
	// floor — leaving the promise to the 30ms connectTimeout — hangs p and the independent
	// bounded() fails the test instead of silently passing on the deadline.
	const timers = captureTimers(t)
	let bodyRan = false

	t.mock.method(fbLive, 'attach', (_options: unknown, cb: (err: unknown, db: unknown) => void) => {
		cb(null, undefined)
	})

	const adapter = new FbAdapter({ kind: 'fb', host: '127.0.0.1', database: '/tmp/x.fdb', user: 'u', password: 'p', connectTimeout: 30 } as TConnFb)
	const r = await bounded(adapter.execTxDynamic(async () => { bodyRan = true; throw new Error('body must not run') }), 'the active attach to fail as connect')
	assert.equal(r.ok, false)
	if (!r.ok) assert.equal(r.error.kind, 'connect')
	assert.equal(bodyRan, false, 'the transaction body must not run when the active attach answers without a db')
	assert.equal(timers.length, 0, 'an immediate active-attach answer must not arm the connect timer')
})

// review3 4.20 (second half): aborting during an in-flight attach must rip the socket at
// once instead of leaving it until the OS TCP timeout. The attach timeout already tore it
// down; the same teardown is now shared with the external abort signal.
test('fb: aborting execStream during a stuck attach tears the socket down', async (t) => {
	guardFbConnection(t)
	let destroyed = 0
	let attachStarted!: () => void
	const attachP = new Promise<void>((resolve) => { attachStarted = resolve })
	const fakeConn = { _isDetach: false, _retry_connection_id: undefined, _socket: { destroy: () => { destroyed += 1 } } }

	t.mock.method(fbLive, 'attach', () => {
		// node-firebird assigns the in-flight Connection synchronously; never call cb so
		// the attach stays stuck until the abort signal fires.
		fbLive.connection = fakeConn
		attachStarted()
	})

	const ac = new AbortController()
	const adapter = new FbAdapter({ kind: 'fb', host: '127.0.0.1', database: '/tmp/x.fdb', user: 'u', password: 'p' } as TConnFb)
	const events: TDbStreamEvent[] = []
	const p = adapter.execStream('SELECT 1 FROM rdb$database', [], (e) => events.push(e), ac.signal)
	try {
		// Wait (bounded) for attach() to be entered; if the stream settles before attach() is
		// entered, the scenario is broken — fail distinctly instead of hanging or mis-testing.
		const first = await bounded(
			Promise.race([
				attachP.then(() => 'entered' as const),
				p.then(() => 'stream' as const, () => 'stream' as const),
			]),
			'attach() to be entered or the stream to settle',
		)
		assert.equal(first, 'entered', 'the stream must not settle before attach() is entered')

		ac.abort()
		await bounded(p, 'the aborted stream to settle')
	} finally {
		// On every path (including a failed assertion or a timed-out wait above) abort and
		// bounded-wait the stream so the stuck attach is torn down before node:test restores
		// the mocks. The cleanup wait is swallowed so it never overrides the primary error.
		ac.abort()
		await bounded(p, 'the aborted stream to settle').catch(() => {})
	}

	assert.equal(destroyed, 1, 'the in-flight attach socket must be ripped on abort')
	const finishes = events.filter((e) => e.kind === 'finish')
	assert.equal(finishes.length, 1, 'exactly one finish must be emitted')
	const finish = finishes[0] as Extract<TDbStreamEvent, { kind: 'finish' }>
	assert.equal(finish.error?.kind, 'aborted')
})

// review9 §1.2: a lost connection inside a transaction used to be re-labelled 'user'
// (the {message, kind} literal carried no code/stack, so isDbError() said false). The
// loss now carries code 'FB_CONN_LOST' and stays kind 'query', so retry logic sees it.
test('fb: a connection lost in a transaction is classified as query, not user', async (t) => {
	guardFbConnection(t)
	const fakeDb = new EventEmitter() as EventEmitter & Record<string, unknown>
	const fakeSocket = Object.assign(new EventEmitter(), { destroy: (): void => {} })
	const fakeDbConn = { _isDetach: false, _retry_connection_id: undefined, _socket: fakeSocket }
	fakeDb.connection = fakeDbConn
	const fakeTx = {
		queryAsync: async (): Promise<unknown> => ({ rows: [], recordCounts: undefined }),
		newStatementAsync: async (): Promise<unknown> => ({ output: [], releaseAsync: async (): Promise<void> => {} }),
		commit: (cb: (e: unknown) => void): void => cb(null),
		rollback: (cb: () => void): void => cb(),
	}
	fakeDb.transaction = (_iso: unknown, cb: (e: unknown, t: unknown) => void): void => cb(null, fakeTx)

	t.mock.method(fbLive, 'attach', (_options: unknown, cb: (err: unknown, db: unknown) => void) => {
		fbLive.connection = fakeDbConn
		cb(null, fakeDb)
	})

	const adapter = new FbAdapter({ kind: 'fb', host: '127.0.0.1', database: '/tmp/x.fdb', user: 'u', password: 'p' } as TConnFb)
	const r = await bounded(adapter.execTxDynamic(async (exec) => {
		// Lose the connection mid-transaction, then run a statement on it.
		fakeDb.emit('error', new Error('socket hang up'))
		await exec('SELECT 1 FROM rdb$database', [])
		return undefined
	}), 'the transaction to classify the loss')

	assert.equal(r.ok, false)
	if (!r.ok) {
		assert.equal(r.error.kind, 'query')
		assert.equal(r.error.code, 'FB_CONN_LOST')
	}
})

// review11 §4: the reconnect branch of watchConnection was untested. A driver that
// reattaches on its own mid-transaction must read as a connection loss (kind 'query',
// code 'FB_CONN_LOST'), so a subsequent exec rejects instead of running on the new socket.
test('fb: a driver reattach in a transaction is classified as query', async (t) => {
	guardFbConnection(t)
	const fakeDb = new EventEmitter() as EventEmitter & Record<string, unknown>
	const fakeSocket = Object.assign(new EventEmitter(), { destroy: (): void => {} })
	const fakeDbConn = { _isDetach: false, _retry_connection_id: undefined, _socket: fakeSocket }
	fakeDb.connection = fakeDbConn
	// Record driver-level statement calls: after the reconnect event the adapter must fail
	// with FB_CONN_LOST WITHOUT reaching the driver, so neither newStatementAsync nor
	// queryAsync may be called — the final FB_CONN_LOST alone would not catch an adapter
	// that sent the next request to the driver and only then returned the saved error.
	const driverCalls: string[] = []
	const fakeTx = {
		queryAsync: async (): Promise<unknown> => { driverCalls.push('queryAsync'); return { rows: [], recordCounts: undefined } },
		newStatementAsync: async (): Promise<unknown> => { driverCalls.push('newStatementAsync'); return { output: [], releaseAsync: async (): Promise<void> => {} } },
		commit: (cb: (e: unknown) => void): void => cb(null),
		rollback: (cb: () => void): void => cb(),
	}
	fakeDb.transaction = (_iso: unknown, cb: (e: unknown, t: unknown) => void): void => cb(null, fakeTx)

	t.mock.method(fbLive, 'attach', (_options: unknown, cb: (err: unknown, db: unknown) => void) => {
		fbLive.connection = fakeDbConn
		cb(null, fakeDb)
	})

	const adapter = new FbAdapter({ kind: 'fb', host: '127.0.0.1', database: '/tmp/x.fdb', user: 'u', password: 'p' } as TConnFb)
	const r = await bounded(adapter.execTxDynamic(async (exec) => {
		fakeDb.emit('reconnect')
		await exec('SELECT 1 FROM rdb$database', [])
		return undefined
	}), 'the transaction to classify the reattach')

	assert.equal(r.ok, false)
	if (!r.ok) {
		assert.equal(r.error.kind, 'query')
		assert.equal(r.error.code, 'FB_CONN_LOST')
	}
	assert.equal(driverCalls.length, 0, `after reconnect no statement may reach the driver; got: ${driverCalls.join(', ')}`)
})

// review11 §4: the socket 'close' branch of watchConnection was untested. An unsolicited
// socket close (not our own detach) must read as a connection loss, not be swallowed.
test('fb: a socket close in a transaction is classified as query', async (t) => {
	guardFbConnection(t)
	const fakeDb = new EventEmitter() as EventEmitter & Record<string, unknown>
	const fakeSocket = Object.assign(new EventEmitter(), { destroy: (): void => {} })
	const fakeDbConn = { _isDetach: false, _retry_connection_id: undefined, _socket: fakeSocket }
	fakeDb.connection = fakeDbConn
	const fakeTx = {
		queryAsync: async (): Promise<unknown> => ({ rows: [], recordCounts: undefined }),
		newStatementAsync: async (): Promise<unknown> => ({ output: [], releaseAsync: async (): Promise<void> => {} }),
		commit: (cb: (e: unknown) => void): void => cb(null),
		rollback: (cb: () => void): void => cb(),
	}
	fakeDb.transaction = (_iso: unknown, cb: (e: unknown, t: unknown) => void): void => cb(null, fakeTx)

	t.mock.method(fbLive, 'attach', (_options: unknown, cb: (err: unknown, db: unknown) => void) => {
		fbLive.connection = fakeDbConn
		cb(null, fakeDb)
	})

	const adapter = new FbAdapter({ kind: 'fb', host: '127.0.0.1', database: '/tmp/x.fdb', user: 'u', password: 'p' } as TConnFb)
	const r = await bounded(adapter.execTxDynamic(async (exec) => {
		fakeSocket.emit('close')
		await exec('SELECT 1 FROM rdb$database', [])
		return undefined
	}), 'the transaction to classify the socket close')

	assert.equal(r.ok, false)
	if (!r.ok) {
		assert.equal(r.error.kind, 'query')
		assert.equal(r.error.code, 'FB_CONN_LOST')
	}
})

// review12 §4: the loss listeners must not outlive the query. After a successful
// transaction the error/reconnect listeners on the db and the close listener on the socket
// are removed (a future pooled Firebird would otherwise accumulate one set per query).
test('fb: the connection-loss listeners are removed when the transaction ends', async (t) => {
	guardFbConnection(t)
	const fakeDb = new EventEmitter() as EventEmitter & Record<string, unknown>
	const fakeSocket = Object.assign(new EventEmitter(), { destroy: (): void => {} })
	const fakeDbConn = { _isDetach: false, _retry_connection_id: undefined, _socket: fakeSocket }
	fakeDb.connection = fakeDbConn
	const fakeTx = {
		queryAsync: async (): Promise<unknown> => ({ rows: [], recordCounts: undefined }),
		newStatementAsync: async (): Promise<unknown> => ({ output: [], releaseAsync: async (): Promise<void> => {} }),
		commit: (cb: (e: unknown) => void): void => cb(null),
		rollback: (cb: () => void): void => cb(),
	}
	fakeDb.transaction = (_iso: unknown, cb: (e: unknown, t: unknown) => void): void => cb(null, fakeTx)

	t.mock.method(fbLive, 'attach', (_options: unknown, cb: (err: unknown, db: unknown) => void) => {
		fbLive.connection = fakeDbConn
		cb(null, fakeDb)
	})

	let duringError = -1
	let duringReconnect = -1
	let duringClose = -1
	const adapter = new FbAdapter({ kind: 'fb', host: '127.0.0.1', database: '/tmp/x.fdb', user: 'u', password: 'p' } as TConnFb)
	const r = await bounded(adapter.execTxDynamic(async (exec) => {
		await exec('SELECT 1 FROM rdb$database', [])
		// Pin that each loss listener was actually installed while the transaction was
		// running — a `0` after the fact would otherwise pass even if a listener had
		// never been wired up at all.
		duringError = fakeDb.listenerCount('error')
		duringReconnect = fakeDb.listenerCount('reconnect')
		duringClose = fakeSocket.listenerCount('close')
		return undefined
	}), 'the transaction to end and remove its listeners')

	assert.equal(r.ok, true)
	assert.equal(duringError, 1, 'the error listener must be installed during the transaction')
	assert.equal(duringReconnect, 1, 'the reconnect listener must be installed during the transaction')
	assert.equal(duringClose, 1, 'the socket close listener must be installed during the transaction')
	assert.equal(fakeDb.listenerCount('error'), 0, 'error listener must be removed')
	assert.equal(fakeDb.listenerCount('reconnect'), 0, 'reconnect listener must be removed')
	assert.equal(fakeSocket.listenerCount('close'), 0, 'socket close listener must be removed')
})

// review19 2.1: a connection lost inside a transaction dropped the socket (connLost →
// dropConnection) but the cb-throw catch still ran rollback on that dead socket — the
// driver never answers rollback on a destroyed connection, so the call hung without a
// deadline (the same class as mssql's tornDown watchdog). The rollback must be skipped
// once the connection is lost; nothing is left to roll back.
test('fb: a lost connection before a throwing callback skips rollback on the dead socket', async (t) => {
	guardFbConnection(t)
	let rollbacks = 0
	const fakeDb = new EventEmitter() as EventEmitter & Record<string, unknown>
	const fakeSocket = Object.assign(new EventEmitter(), { destroy: (): void => {} })
	const fakeDbConn = { _isDetach: false, _retry_connection_id: undefined, _socket: fakeSocket }
	fakeDb.connection = fakeDbConn
	const fakeTx = {
		queryAsync: async (): Promise<unknown> => ({ rows: [], recordCounts: undefined }),
		newStatementAsync: async (): Promise<unknown> => ({ output: [], releaseAsync: async (): Promise<void> => {} }),
		commit: (cb: (e: unknown) => void): void => cb(null),
		rollback: (cb: () => void): void => { rollbacks += 1; cb() },
	}
	fakeDb.transaction = (_iso: unknown, cb: (e: unknown, t: unknown) => void): void => cb(null, fakeTx)

	t.mock.method(fbLive, 'attach', (_options: unknown, cb: (err: unknown, db: unknown) => void) => {
		fbLive.connection = fakeDbConn
		cb(null, fakeDb)
	})

	const adapter = new FbAdapter({ kind: 'fb', host: '127.0.0.1', database: '/tmp/x.fdb', user: 'u', password: 'p' } as TConnFb)
	const r = await bounded(adapter.execTxDynamic(async (exec) => {
		// Lose the connection mid-transaction, then fail: the connection is already
		// dropped, so rollback must be skipped rather than sent over a dead socket.
		fakeDb.emit('error', new Error('socket hang up'))
		await exec('SELECT 1 FROM rdb$database', [])
		return undefined
	}), 'the transaction to skip rollback')

	assert.equal(r.ok, false)
	if (!r.ok) {
		assert.equal(r.error.kind, 'query')
		assert.equal(r.error.code, 'FB_CONN_LOST')
	}
	assert.equal(rollbacks, 0, 'rollback must not run on a connection already dropped by connLost')
})

// The AS that closes an EXECUTE BLOCK header is not always followed by BEGIN: local
// declarations sit between the two ("as declare variable x ..."). The header used to be
// missed, which turned every variable reference in the PSQL body into a parameter nobody
// had passed and failed the query with "param not found". Only the header is rewritten.
test('fb: EXECUTE BLOCK rewrites the header only, the PSQL body keeps its :vars', () => {
	const { sql, values } = buildQuery(
		'EXECUTE BLOCK (p INTEGER = :p) RETURNS (r INTEGER) AS DECLARE VARIABLE x INTEGER; BEGIN r = :p; x = :x; END',
		[{ name: 'p', value: 7 }],
	)
	assert.equal(sql, 'EXECUTE BLOCK (p INTEGER = ?) RETURNS (r INTEGER) AS DECLARE VARIABLE x INTEGER; BEGIN r = :p; x = :x; END')
	assert.deepEqual(values, [7])
})

test('fb: execBlockBodyAt finds the AS outside parentheses, literals and comments', () => {
	const plain = 'EXECUTE BLOCK (p VARCHAR(10) = :p) RETURNS (r INTEGER) AS BEGIN r = 1; END'
	assert.equal(execBlockBodyAt(plain), plain.lastIndexOf('AS'))
	// an AS inside a string literal (or inside the parenthesised header) is not the body opener
	const literal = "EXECUTE BLOCK (p VARCHAR(10) = ':as') RETURNS (r INTEGER) AS BEGIN END"
	assert.equal(execBlockBodyAt(literal), literal.lastIndexOf('AS'))
	// a literal that itself contains a closing parenthesis and an AS (') AS fake') is the
	// harder case: a scanner that tracked depth but not literals would see the ')' inside
	// the literal close the header paren and the 'AS' after it as the body opener. The
	// literal must be skipped whole, so the real AS before BEGIN wins.
	const closeParen = "EXECUTE BLOCK (p VARCHAR(10) = ') AS fake') RETURNS (r INTEGER) AS BEGIN r = 1; END"
	assert.equal(execBlockBodyAt(closeParen), closeParen.indexOf('AS BEGIN'))
	// not an EXECUTE BLOCK at all
	assert.equal(execBlockBodyAt('SELECT :a FROM t'), -1)
})

// Firebird nests block comments; an AS inside an outer comment must not be read as the
// body opener (the flat /*...*/ stop at the first */ used to expose it).
test('fb: execBlockBodyAt skips an AS inside a nested block comment', () => {
	// The false AS sits after the inner comment closes but before the outer one does; a
	// flat scanner (stops at the first */) would read it as the body opener, a nested one
	// must skip the whole outer comment and find only the real AS before BEGIN.
	const q = 'EXECUTE BLOCK (p INTEGER = :p) /* outer /* inner */ AS still */ AS BEGIN END'
	assert.equal(execBlockBodyAt(q), q.lastIndexOf('AS'))
})

test('fb: buildQuery leaves a non-EXECUTE BLOCK statement unbounded', () => {
	assert.deepEqual(
		buildQuery('SELECT * FROM t WHERE a = :a AND b = :b', [{ name: 'a', value: 1 }, { name: 'b', value: 2 }]),
		{ sql: 'SELECT * FROM t WHERE a = ? AND b = ?', values: [1, 2] },
	)
})

// scan-0002 #3: the flat placeholder scan stopped a block comment at the first */, which
// exposed the tail of a nested comment (and any :name inside it) as a bind. buildQuery
// must leave such a :name untouched.
test('fb: buildQuery leaves a :name inside a nested block comment untouched', () => {
	assert.deepEqual(
		buildQuery('SELECT :a /* outer /* inner */ :ghost */ FROM t', [{ name: 'a', value: 1 }]),
		{ sql: 'SELECT ? /* outer /* inner */ :ghost */ FROM t', values: [1] },
	)
})

// scan-20261205-0010 #4: the deadline timer must be armed AFTER the abort subscription is
// registered. A hostile external signal (addAbortListener throws on a non-AbortSignal) used
// to leave the timer running with nothing to clear it; now the subscription is set up first,
// so a throwing subscription arms no timer at all.
test('fb: a throwing abort subscription does not arm the deadline timer', async (t) => {
	const timers = captureTimers(t)
	const fakeSignal = { aborted: false } as unknown as AbortSignal
	const p = withTxTimeout<void>(500, async () => ({ ok: true, result: undefined }), fakeSignal)
	await p.catch(() => {})
	assert.equal(timers.length, 0, 'no deadline timer may be armed when the abort subscription throws')
})

// scan-20261205-0010 #8: a BLOB reader that hands back an emitter whose .on() throws must
// fail the read (kind 'query') instead of escaping the callback and never settling the
// promise. The emitter registration is now guarded inside the callback.
test('fb: a BLOB reader whose emitter.on() throws fails as query', async (t) => {
	guardFbConnection(t)
	const fakeDb = new EventEmitter() as EventEmitter & Record<string, unknown>
	const fakeSocket = Object.assign(new EventEmitter(), { destroy: (): void => {} })
	const fakeDbConn = { _isDetach: false, _retry_connection_id: undefined, _socket: fakeSocket }
	fakeDb.connection = fakeDbConn
	const fakeTx = {
		newStatementAsync: async (): Promise<unknown> => ({ output: [{ type: Const.SQL_BLOB, subType: 0, alias: 'b' }], releaseAsync: async (): Promise<void> => {} }),
		queryAsync: async (): Promise<unknown> => ({ rows: [{ b: (_tx: unknown, cb: (e: unknown, n: unknown, em: unknown) => void): void => { cb(null, 'b', { on(): void { throw new Error('emitter.on threw') } }) } }], recordCounts: undefined }),
		commit: (cb: (e: unknown) => void): void => cb(null),
		rollback: (cb: () => void): void => cb(),
	}
	fakeDb.transaction = (_iso: unknown, cb: (e: unknown, t: unknown) => void): void => cb(null, fakeTx)

	t.mock.method(fbLive, 'attach', (_options: unknown, cb: (err: unknown, db: unknown) => void) => {
		fbLive.connection = fakeDbConn
		cb(null, fakeDb)
	})

	const adapter = new FbAdapter({ kind: 'fb', host: '127.0.0.1', database: '/tmp/x.fdb', user: 'u', password: 'p' } as TConnFb)
	const r = await bounded(adapter.execTxDynamic(async (exec) => {
		await exec('SELECT b FROM t', [])
		return undefined
	}), 'the transaction to reject the throwing BLOB emitter')

	assert.equal(r.ok, false)
	if (!r.ok) {
		assert.equal(r.error.kind, 'query')
		assert.match(String(r.error.message), /emitter\.on threw/)
	}
})

// scan-20261205-0013 #10: after the read was rejected the data/end handlers kept running, so
// a late 'end' still called succeed(Buffer.concat(chunks)) and allocated a buffer for data
// nobody needs. The handlers now check `settled` first and the accumulated chunks are dropped
// on rejection, so a late 'end' neither concatenates nor re-settles the promise.
test('fb: a rejected BLOB read does not concatenate on a late end', async (t) => {
	guardFbConnection(t)
	let concatCalls = 0
	t.mock.method(Buffer, 'concat', () => { concatCalls += 1; return Buffer.alloc(0) })
	const fakeDb = new EventEmitter() as EventEmitter & Record<string, unknown>
	const fakeSocket = Object.assign(new EventEmitter(), { destroy: (): void => {} })
	const fakeDbConn = { _isDetach: false, _retry_connection_id: undefined, _socket: fakeSocket }
	fakeDb.connection = fakeDbConn
	// The reader registers the listeners and then fires an over-limit chunk (which rejects
	// the read) followed by a late 'end' - the exact sequence that used to concatenate.
	const listeners: Record<string, Array<(arg?: unknown) => void>> = {}
	const emitter = {
		on(ev: string, l: (arg?: unknown) => void): unknown { (listeners[ev] = listeners[ev] ?? []).push(l); return undefined },
		emit(ev: string, arg?: unknown): void { for (const l of listeners[ev] ?? []) l(arg) },
	}
	const overLimit = { length: bufferConstants.MAX_LENGTH + 1 } as unknown as Buffer
	const fakeTx = {
		newStatementAsync: async (): Promise<unknown> => ({ output: [{ type: Const.SQL_BLOB, subType: 0, alias: 'b' }], releaseAsync: async (): Promise<void> => {} }),
		queryAsync: async (): Promise<unknown> => ({
			rows: [{
				b: (_tx: unknown, cb: (e: unknown, n: unknown, em: unknown) => void): void => {
					cb(null, 'b', emitter)
					emitter.emit('data', overLimit)
					emitter.emit('end')
				},
			}],
			recordCounts: undefined,
		}),
		commit: (cb: (e: unknown) => void): void => cb(null),
		rollback: (cb: () => void): void => cb(),
	}
	fakeDb.transaction = (_iso: unknown, cb: (e: unknown, t: unknown) => void): void => cb(null, fakeTx)

	t.mock.method(fbLive, 'attach', (_options: unknown, cb: (err: unknown, db: unknown) => void) => {
		fbLive.connection = fakeDbConn
		cb(null, fakeDb)
	})

	const adapter = new FbAdapter({ kind: 'fb', host: '127.0.0.1', database: '/tmp/x.fdb', user: 'u', password: 'p' } as TConnFb)
	const r = await bounded(adapter.execTxDynamic(async (exec) => {
		await exec('SELECT b FROM t', [])
		return undefined
	}), 'the transaction to reject the over-limit BLOB')

	assert.equal(r.ok, false)
	if (!r.ok) {
		assert.equal(r.error.kind, 'query')
		assert.match(String(r.error.message), /exceeds the maximum buffer size/)
	}
	assert.equal(concatCalls, 0, 'a late end after the rejection must not concatenate the accumulated chunks')
})

// scan-20261205-0010 #9: failIfDown must run right before the COMMIT is issued, including
// after onCommitting(). A committing handler that drops the connection (connDown becomes
// true) without aborting the signal used to fall through the old `if (signal.aborted)`
// check and still send COMMIT on a dead socket. Now it fails with FB_CONN_LOST first.
test('fb: a connection dropped by onCommitting stops the COMMIT from being sent', async (t) => {
	guardFbConnection(t)
	let commitCalls = 0
	let committingRan = false
	const fakeTx = {
		newStatementAsync: async (): Promise<unknown> => ({ output: [], type: 0, releaseAsync: async (): Promise<void> => {}, executeAsync: async (): Promise<unknown> => ({ data: [], fetched: true }) }),
		commitAsync: async (): Promise<void> => { commitCalls += 1 },
	}
	const fakeConn = {
		_isDetach: false,
		_retry_connection_id: undefined,
		_socket: { destroyed: false, destroy(): void { this.destroyed = true } },
		startTransaction: (_iso: unknown, cb: (err: unknown, tx: unknown) => void): void => { cb(null, fakeTx) },
	}
	const fakeDb = { connection: fakeConn }

	const adapter = new FbAdapter({ kind: 'fb', host: '127.0.0.1', database: '/tmp/x.fdb', user: 'u', password: 'p' } as TConnFb)
	const priv = adapter as unknown as { _execStream: (db: unknown, sql: string, values: unknown[], signal: AbortSignal | undefined, cb: (e: unknown) => void, onCommitting?: () => void, markCommitting?: () => void) => Promise<void> }

	await assert.rejects(
		bounded(
			priv._execStream(fakeDb, 'UPDATE t SET x = 1', [], undefined, () => {}, () => { committingRan = true; fakeConn._isDetach = true }, undefined),
			'the stream to fail after the commit-phase loss',
		),
		(err: unknown) => (err as { kind?: string }).kind === 'query' && (err as { code?: string }).code === 'FB_CONN_LOST',
	)
	assert.equal(committingRan, true, 'onCommitting must run before the COMMIT guard')
	assert.equal(commitCalls, 0, 'COMMIT must not be sent on a connection onCommitting just dropped')
})

// scan-20261205-0010 #10: a connection loss that lands while queryAsync is in flight must
// stop the transaction path before it reads BLOBs or returns rows the caller would take as
// valid. The loss is re-checked after queryAsync, before each BLOB read and before the return.
test('fb: a loss during queryAsync skips the BLOB read and fails as query', async (t) => {
	guardFbConnection(t)
	const fakeDb = new EventEmitter() as EventEmitter & Record<string, unknown>
	const fakeSocket = Object.assign(new EventEmitter(), { destroy: (): void => {} })
	const fakeDbConn = { _isDetach: false, _retry_connection_id: undefined, _socket: fakeSocket }
	fakeDb.connection = fakeDbConn
	let readerCalled = false
	const fakeTx = {
		newStatementAsync: async (): Promise<unknown> => ({ output: [{ type: Const.SQL_BLOB, subType: 0, alias: 'b' }], releaseAsync: async (): Promise<void> => {} }),
		queryAsync: async (): Promise<unknown> => {
			// Lose the connection while queryAsync is "in flight", before it resolves.
			fakeDb.emit('error', new Error('socket hang up'))
			return { rows: [{ b: (): never => { readerCalled = true; throw new Error('blob must not be read') } }], recordCounts: undefined }
		},
		commit: (cb: (e: unknown) => void): void => cb(null),
		rollback: (cb: () => void): void => cb(),
	}
	fakeDb.transaction = (_iso: unknown, cb: (e: unknown, t: unknown) => void): void => cb(null, fakeTx)

	t.mock.method(fbLive, 'attach', (_options: unknown, cb: (err: unknown, db: unknown) => void) => {
		fbLive.connection = fakeDbConn
		cb(null, fakeDb)
	})

	const adapter = new FbAdapter({ kind: 'fb', host: '127.0.0.1', database: '/tmp/x.fdb', user: 'u', password: 'p' } as TConnFb)
	const r = await bounded(adapter.execTxDynamic(async (exec) => {
		await exec('SELECT b FROM t', [])
		return undefined
	}), 'the transaction to fail after the in-flight loss')

	assert.equal(r.ok, false)
	if (!r.ok) {
		assert.equal(r.error.kind, 'query')
		assert.equal(r.error.code, 'FB_CONN_LOST')
	}
	assert.equal(readerCalled, false, 'the BLOB must not be read after the loss')
})

// scan-20261205-0011 #6: a loss that lands while executeAsync is pending (the driver still
// answers, so executeAsync returns a result on a dead socket) must not send the DML
// record-count statementInfo on that socket. failIfDown() now runs right before
// statementInfo, so the stream fails with FB_CONN_LOST instead of queuing an info request
// that will never be answered.
test('fb: a loss during executeAsync stops the DML record-count statementInfo', async (t) => {
	guardFbConnection(t)
	let infoCalls = 0
	const fakeSocket = { destroyed: false, destroy(): void { this.destroyed = true } }
	const fakeConn = {
		_isDetach: false,
		_retry_connection_id: undefined,
		_socket: fakeSocket,
		startTransaction: (_iso: unknown, cb: (err: unknown, tx: unknown) => void): void => { cb(null, fakeTx) },
	}
	const fakeTx = {
		newStatementAsync: async (): Promise<unknown> => ({
			output: [],
			type: Const.isc_info_sql_stmt_insert,
			releaseAsync: async (): Promise<void> => {},
			executeAsync: async (): Promise<unknown> => {
				// The connection dies while the execute is still in flight; the driver still
				// answers, so executeAsync returns a result on a dead socket.
				fakeSocket.destroyed = true
				return { data: [], fetched: true }
			},
			connection: { statementInfo: (): void => { infoCalls += 1 } },
		}),
	}
	const fakeDb = { connection: fakeConn }

	const adapter = new FbAdapter({ kind: 'fb', host: '127.0.0.1', database: '/tmp/x.fdb', user: 'u', password: 'p' } as TConnFb)
	const priv = adapter as unknown as { _execStream: (db: unknown, sql: string, values: unknown[], signal: AbortSignal | undefined, cb: (e: unknown) => void, onCommitting?: () => void, markCommitting?: () => void) => Promise<void> }

	await assert.rejects(
		bounded(priv._execStream(fakeDb, 'INSERT INTO t VALUES (1)', [], undefined, () => {}, undefined, undefined), 'the DML stream to fail after the loss'),
		(err: unknown) => (err as { kind?: string }).kind === 'query' && (err as { code?: string }).code === 'FB_CONN_LOST',
	)
	assert.equal(infoCalls, 0, 'statementInfo must not be sent on a connection that is already gone')
})

// scan-20261205-0011 #7: a callback that returns while an exec() is still in flight must not
// leave the issued exec() promise pending forever. trackedExec() rejects it when the
// transaction tears down (here the UNFINISHED_EXEC gate), so an await in the caller settles
// instead of hanging, and the late rejection of the raw driver operation stays observed.
test('fb: an exec still in flight when the callback returns rejects instead of hanging', async (t) => {
	guardFbConnection(t)
	const fakeDb = new EventEmitter() as EventEmitter & Record<string, unknown>
	const fakeSocket = Object.assign(new EventEmitter(), { destroy: (): void => {} })
	const fakeDbConn = { _isDetach: false, _retry_connection_id: undefined, _socket: fakeSocket }
	fakeDb.connection = fakeDbConn
	const fakeTx = {
		newStatementAsync: async (): Promise<unknown> => ({ output: [], releaseAsync: async (): Promise<void> => {} }),
		// queryAsync never settles: the exec() stays in flight until the transaction ends.
		queryAsync: async (): Promise<unknown> => new Promise<never>(() => {}),
		commit: (cb: (e: unknown) => void): void => cb(null),
		rollback: (cb: () => void): void => cb(),
	}
	fakeDb.transaction = (_iso: unknown, cb: (e: unknown, t: unknown) => void): void => cb(null, fakeTx)

	t.mock.method(fbLive, 'attach', (_options: unknown, cb: (err: unknown, db: unknown) => void) => {
		fbLive.connection = fakeDbConn
		cb(null, fakeDb)
	})

	const adapter = new FbAdapter({ kind: 'fb', host: '127.0.0.1', database: '/tmp/x.fdb', user: 'u', password: 'p' } as TConnFb)
	let abandonedOutcome: unknown = 'PENDING'
	const r = await bounded(adapter.execTxDynamic(async (exec) => {
		// Fire-and-forget on purpose: observe the late rejection so it is never unhandled.
		void exec('SELECT 1 FROM rdb$database', []).then(
			(): unknown => (abandonedOutcome = 'RESOLVED'),
			(e: unknown): unknown => (abandonedOutcome = e),
		)
		return undefined
	}), 'the transaction to fail with UNFINISHED_EXEC')

	assert.equal(r.ok, false)
	if (!r.ok) assert.equal(r.error.code, 'UNFINISHED_EXEC')
	await new Promise((resolve) => setImmediate(resolve))
	assert.notEqual(abandonedOutcome, 'PENDING', 'the abandoned exec() must settle, not hang')
	assert.equal((abandonedOutcome as { code?: string }).code, 'UNFINISHED_EXEC')
})

// scan-20261205-0012 #10: a fire-and-forget exec() with NO handler attached (not awaited, not
// .then()'d) must not leave the returned race promise rejecting unhandled. The transaction
// tears down around it, rejectInFlight() rejects inFlightAbort, so the race rejects while the
// raw driver op stays pending - and if nobody observes the race, Node crashes on
// unhandledRejection. The adapter must observe the race's own rejection (an awaiting caller
// still receives it), so a dropped exec() stays silent.
test('fb: a fire-and-forget exec with no handler does not reject unhandled', async (t) => {
	guardFbConnection(t)
	const fakeDb = new EventEmitter() as EventEmitter & Record<string, unknown>
	const fakeSocket = Object.assign(new EventEmitter(), { destroy: (): void => {} })
	const fakeDbConn = { _isDetach: false, _retry_connection_id: undefined, _socket: fakeSocket }
	fakeDb.connection = fakeDbConn
	const fakeTx = {
		newStatementAsync: async (): Promise<unknown> => ({ output: [], releaseAsync: async (): Promise<void> => {} }),
		queryAsync: async (): Promise<unknown> => new Promise<never>(() => {}),
		commit: (cb: (e: unknown) => void): void => cb(null),
		rollback: (cb: () => void): void => cb(),
	}
	fakeDb.transaction = (_iso: unknown, cb: (e: unknown, t: unknown) => void): void => cb(null, fakeTx)

	t.mock.method(fbLive, 'attach', (_options: unknown, cb: (err: unknown, db: unknown) => void) => {
		fbLive.connection = fakeDbConn
		cb(null, fakeDb)
	})

	// Capture any unhandledRejection (and keep it from crashing the process) so the test can
	// assert none fired for the dropped exec() promise.
	const unhandled: unknown[] = []
	const onUnhandled = (reason: unknown): void => { unhandled.push(reason) }
	process.on('unhandledRejection', onUnhandled)
	t.after(() => { process.off('unhandledRejection', onUnhandled) })

	const adapter = new FbAdapter({ kind: 'fb', host: '127.0.0.1', database: '/tmp/x.fdb', user: 'u', password: 'p' } as TConnFb)
	const r = await bounded(adapter.execTxDynamic(async (exec) => {
		// Fire-and-forget with NO .then/.catch/await: the returned promise is dropped.
		void exec('SELECT 1 FROM rdb$database', [])
		return undefined
	}), 'the transaction to fail with UNFINISHED_EXEC')

	assert.equal(r.ok, false)
	if (!r.ok) assert.equal(r.error.code, 'UNFINISHED_EXEC')

	// unhandledRejection fires on a later macrotask; give it a few turns to surface.
	await new Promise((resolve) => setImmediate(resolve))
	await new Promise((resolve) => setImmediate(resolve))
	await new Promise((resolve) => realSetTimeout(resolve, 20))

	assert.deepEqual(unhandled, [], 'no unhandledRejection may fire for the dropped exec() promise')
})

// scan-20261206-0001 #7: a callback that throws BEFORE calling exec() rejects inFlightAbort
// via rejectInFlight() at teardown while no trackedExec race has subscribed to it yet, so
// the rejection would be unhandled and crash the process on unhandledRejection — instead of
// the normal { ok: false, error: <callback error> } result. The adapter must observe
// inFlightAbort's own rejection (mirroring abortPromise), so the throw is reported normally
// and no unhandledRejection fires.
test('fb: a callback that throws before any exec does not reject unhandled', async (t) => {
	guardFbConnection(t)
	const fakeDb = new EventEmitter() as EventEmitter & Record<string, unknown>
	const fakeSocket = Object.assign(new EventEmitter(), { destroy: (): void => {} })
	const fakeDbConn = { _isDetach: false, _retry_connection_id: undefined, _socket: fakeSocket }
	fakeDb.connection = fakeDbConn
	const fakeTx = {
		queryAsync: async (): Promise<unknown> => ({ rows: [], recordCounts: undefined }),
		newStatementAsync: async (): Promise<unknown> => ({ output: [], releaseAsync: async (): Promise<void> => {} }),
		commit: (cb: (e: unknown) => void): void => cb(null),
		rollback: (cb: () => void): void => cb(),
	}
	fakeDb.transaction = (_iso: unknown, cb: (e: unknown, t: unknown) => void): void => cb(null, fakeTx)

	t.mock.method(fbLive, 'attach', (_options: unknown, cb: (err: unknown, db: unknown) => void) => {
		fbLive.connection = fakeDbConn
		cb(null, fakeDb)
	})

	// Capture any unhandledRejection (and keep it from crashing the process) so the test
	// can assert none fired for the callback that threw before its first exec().
	const unhandled: unknown[] = []
	const onUnhandled = (reason: unknown): void => { unhandled.push(reason) }
	process.on('unhandledRejection', onUnhandled)
	t.after(() => { process.off('unhandledRejection', onUnhandled) })

	const adapter = new FbAdapter({ kind: 'fb', host: '127.0.0.1', database: '/tmp/x.fdb', user: 'u', password: 'p' } as TConnFb)
	const r = await bounded(adapter.execTxDynamic(async () => {
		// Throw before calling exec(): no trackedExec race has subscribed to inFlightAbort.
		throw new Error('boom before exec')
	}), 'the transaction to report the callback error')

	assert.equal(r.ok, false)
	if (!r.ok) {
		assert.equal(r.error.kind, 'user')
		assert.match(r.error.message, /boom before exec/)
	}

	// unhandledRejection fires on a later macrotask; give it a few turns to surface.
	await new Promise((resolve) => setImmediate(resolve))
	await new Promise((resolve) => setImmediate(resolve))
	await new Promise((resolve) => realSetTimeout(resolve, 20))

	assert.deepEqual(unhandled, [], 'no unhandledRejection may fire for the callback error')
})

// scan-20261206-0003 #7: a param whose getter throws synchronously (read by buildQuery
// inside exec) must surface as a 'query' rejection of the tracked promise — never escape
// the callback's exec() call. exec() is deferred into the tracked promise, which is
// registered in inFlightExecs before it runs, so a synchronous throw becomes a rejection
// that the firstExecError COMMIT gate (fire-and-forget) or the callback-throw path (await)
// classifies as 'query'. An escape would abort the callback and misreport the throw as
// 'user', bypassing firstExecError.
test('fb: a synchronously-throwing param getter in a fire-and-forget exec fails as query', async (t) => {
	guardFbConnection(t)
	const fakeDb = new EventEmitter() as EventEmitter & Record<string, unknown>
	const fakeSocket = Object.assign(new EventEmitter(), { destroy: (): void => {} })
	const fakeDbConn = { _isDetach: false, _retry_connection_id: undefined, _socket: fakeSocket }
	fakeDb.connection = fakeDbConn
	let driverCalls = 0
	const fakeTx = {
		newStatementAsync: async (): Promise<unknown> => { driverCalls += 1; return { output: [], releaseAsync: async (): Promise<void> => {} } },
		queryAsync: async (): Promise<unknown> => { driverCalls += 1; return { rows: [], recordCounts: undefined } },
		commit: (cb: (e: unknown) => void): void => cb(null),
		rollback: (cb: () => void): void => cb(),
	}
	fakeDb.transaction = (_iso: unknown, cb: (e: unknown, t: unknown) => void): void => cb(null, fakeTx)

	t.mock.method(fbLive, 'attach', (_options: unknown, cb: (err: unknown, db: unknown) => void) => {
		fbLive.connection = fakeDbConn
		cb(null, fakeDb)
	})

	const adapter = new FbAdapter({ kind: 'fb', host: '127.0.0.1', database: '/tmp/x.fdb', user: 'u', password: 'p' } as TConnFb)
	let abandonedOutcome: unknown = 'PENDING'
	const r = await bounded(adapter.execTxDynamic(async (exec) => {
		// Fire-and-forget on purpose: the value getter throws synchronously while buildQuery
		// resolves :v. The tracked promise must reject (not escape), so the firstExecError
		// gate fails the transaction as 'query' even though the callback already returned.
		void exec('SELECT :v FROM rdb$database', [{ name: 'v', get value(): unknown { throw new Error('param value getter boom') } }]).then(
			(): unknown => (abandonedOutcome = 'RESOLVED'),
			(e: unknown): unknown => (abandonedOutcome = e),
		)
		return undefined
	}), 'the transaction to fail with the firstExecError')

	assert.equal(r.ok, false)
	if (!r.ok) {
		assert.equal(r.error.kind, 'query', 'a throwing param getter is a query error, not a user error')
		assert.match(r.error.message, /param value getter boom/)
	}
	await new Promise((resolve) => setImmediate(resolve))
	assert.notEqual(abandonedOutcome, 'PENDING', 'the abandoned exec() must reject, not hang')
	assert.equal((abandonedOutcome as { kind?: string }).kind, 'query')
	assert.equal(driverCalls, 0, 'the throwing getter must fail the exec before it reaches the driver')
})

test('fb: an awaited exec with a synchronously-throwing param getter fails as query, not user', async (t) => {
	guardFbConnection(t)
	const fakeDb = new EventEmitter() as EventEmitter & Record<string, unknown>
	const fakeSocket = Object.assign(new EventEmitter(), { destroy: (): void => {} })
	const fakeDbConn = { _isDetach: false, _retry_connection_id: undefined, _socket: fakeSocket }
	fakeDb.connection = fakeDbConn
	const fakeTx = {
		newStatementAsync: async (): Promise<unknown> => ({ output: [], releaseAsync: async (): Promise<void> => {} }),
		queryAsync: async (): Promise<unknown> => ({ rows: [], recordCounts: undefined }),
		commit: (cb: (e: unknown) => void): void => cb(null),
		rollback: (cb: () => void): void => cb(),
	}
	fakeDb.transaction = (_iso: unknown, cb: (e: unknown, t: unknown) => void): void => cb(null, fakeTx)

	t.mock.method(fbLive, 'attach', (_options: unknown, cb: (err: unknown, db: unknown) => void) => {
		fbLive.connection = fakeDbConn
		cb(null, fakeDb)
	})

	const adapter = new FbAdapter({ kind: 'fb', host: '127.0.0.1', database: '/tmp/x.fdb', user: 'u', password: 'p' } as TConnFb)
	const r = await bounded(adapter.execTxDynamic(async (exec) => {
		// The value getter throws synchronously while buildQuery resolves :v; the tracked
		// promise must reject with the 'query' error so the callback throw is not relabelled
		// 'user'.
		await exec('SELECT :v FROM rdb$database', [{ name: 'v', get value(): unknown { throw new Error('param value getter boom') } }])
		return undefined
	}), 'the transaction to report the throwing getter as query')

	assert.equal(r.ok, false)
	if (!r.ok) {
		assert.equal(r.error.kind, 'query', 'a throwing param getter is a query error, not a user error')
		assert.match(r.error.message, /param value getter boom/)
	}
})
