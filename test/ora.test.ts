import { test } from 'node:test'
import assert from 'node:assert/strict'
import oracledb from 'oracledb'
import { EventEmitter } from 'node:events'
import { randomBytes } from 'node:crypto'
import { DbConnection } from '../src/index'
import type { TDbTxResult, TDbStreamEvent, TResult, TDbRes } from '../src/index'
import { OraAdapter, oraBind, buildQuery, isRowQuery, oracleReferencingNames, txTerminatingKeyword, materializeLob, materializeRow, materializeRows, materializeLobs, destroyLobs } from '../src/db/adapters/ora'

type FinishEvent = Extract<TDbStreamEvent, { kind: 'finish' }>
type SchemaEvent = Extract<TDbStreamEvent, { kind: 'schema' }>
type RowEvent = Extract<TDbStreamEvent, { kind: 'row' }>
import type { TConnOra } from '../src/db/connection'
import { loadConnections, reachable, runDbSuite, connHost, connPort } from './helpers'

const conns = await loadConnections()
const conn = conns?.ora ?? null
const skip = conn
	? ((await reachable(connHost(conn), connPort(conn))) ? false : 'ora: host unreachable')
	: 'ora: .connect.json missing'

runDbSuite('ora', conn, 'SELECT :v AS v FROM dual', (table) => ({
	create: `CREATE TABLE ${table} (id NUMBER, name VARCHAR2(20))`,
	insert: `INSERT INTO ${table} (id, name) VALUES (1, 'a')`,
	update: `UPDATE ${table} SET name = 'x' WHERE id = 1`,
	del: `DELETE FROM ${table} WHERE id = 1`,
	drop: `DROP TABLE ${table}`,
}), skip)

// Bounds a wait for a launched operation so a regression that never settles (a gate left
// unopened, a deadlocked release) fails the test quickly instead of hanging the suite.
function withTimeout<T>(p: Promise<T>, ms: number, label: string): Promise<T> {
	return new Promise<T>((resolve, reject) => {
		const timer = setTimeout(() => reject(new Error(`${label} timed out after ${ms}ms`)), ms)
		p.then(
			(v) => { clearTimeout(timer); resolve(v) },
			(e) => { clearTimeout(timer); reject(e) },
		)
	})
}

// Polls a condition with a bounded deadline, so a background teardown whose completion is
// only observable via a counter (not a promise) can be awaited without an unbounded spin.
async function waitUntil(cond: () => boolean, ms: number, label: string): Promise<void> {
	const deadline = Date.now() + ms
	while (!cond()) {
		if (Date.now() > deadline) throw new Error(`${label} timed out after ${ms}ms`)
		await new Promise((resolve) => setTimeout(resolve, 5))
	}
}

// Surfaces a boxed launch rejection. The `{ error } | null` box (not a bare null sentinel)
// keeps a rejection reason of `null`/`undefined` distinguishable from "no rejection", and
// reading it here avoids TS narrowing a closure-assigned variable to `null` at the call site
// (which would make `box.error` unreachable).
function throwBoxedError(box: { error: unknown } | null): void {
	if (box !== null) throw box.error
}

// Drains pending microtasks so a promise chain kicked off synchronously can reach its next
// await before the test observes the state.
async function flushMicrotasks(): Promise<void> {
	for (let i = 0; i < 5; i++) await new Promise<void>((resolve) => queueMicrotask(() => resolve()))
}

// review2 2.9: a SELECT hidden behind a leading comment used to be misrouted to
// execute(), which discards rows - the same query returned an empty result silently.
test('ora: SELECT behind a leading comment still returns rows', { skip }, async () => {
	const db = new DbConnection(conn!)
	try {
		const r = await db.exec('/* leading comment */ SELECT :v AS v FROM dual', [{ name: 'v', value: 'hello' }])
		assert.equal(r.ok, true, r.ok ? '' : r.error.message)
		if (r.ok) {
			assert.equal(r.result.length, 1)
			assert.equal(Object.values(r.result[0]!.rows[0] as Record<string, unknown>)[0], 'hello')
		}
	} finally {
		await db.close()
	}
})

// review2 §3 (group A): TDbParam.type pins the oracledb bind type instead of letting the
// driver infer it from the JS value. No live database needed.
test('ora: a typed param builds a BIND_IN bind parameter', async () => {
	const b = oraBind({ name: 'x', value: 42, type: 'NUMBER' }) as { dir: number; type: unknown; val: unknown }
	assert.equal(b.dir, oracledb.BIND_IN)
	assert.equal(b.type, oracledb.NUMBER)
	assert.equal(b.val, 42)
})

test('ora: an untyped param passes the raw value through', async () => {
	assert.equal(oraBind({ name: 'x', value: 'abc' }), 'abc')
})

test('ora: an unknown type name throws', async () => {
	assert.throws(() => oraBind({ name: 'x', value: 1, type: 'NoSuch' }), /unknown param type: NoSuch/)
})

// review2 §3 (group A): out/inout binds. oracledb needs a type to allocate the out
// buffer, so a direction out/inout without `type` is rejected client-side.
test('ora: an out param without a type throws', async () => {
	assert.throws(() => oraBind({ name: 'x', value: 42, direction: 'out' }), /out parameter x needs a type/)
})

test('ora: an out param builds a BIND_OUT bind with no in value', async () => {
	const b = oraBind({ name: 'x', value: 42, type: 'NUMBER', direction: 'out' }) as { dir: number; type: unknown; val: unknown }
	assert.equal(b.dir, oracledb.BIND_OUT)
	assert.equal(b.type, oracledb.NUMBER)
	assert.equal(b.val, undefined)
})

test('ora: an inout param without a type throws', async () => {
	// @ts-expect-error - deliberately omit the required type to assert the client-side rejection
	assert.throws(() => oraBind({ name: 'x', value: 42, direction: 'inout' }), /inout parameter x needs a type/)
})

test('ora: an inout param keeps its value and sets BIND_INOUT', async () => {
	const b = oraBind({ name: 'x', value: 42, type: 'NUMBER', direction: 'inout' }) as { dir: number; type: unknown; val: unknown }
	assert.equal(b.dir, oracledb.BIND_INOUT)
	assert.equal(b.type, oracledb.NUMBER)
	assert.equal(b.val, 42)
})

// review2 §3 (group A): out/inout binds against a live Oracle - the value comes back in
// TDbRes.outParams via oracledb outBinds.
test('ora: an OUT parameter returns its value in outParams', { skip }, async () => {
	const db = new DbConnection(conn!)
	try {
		const r = await db.exec('BEGIN :n := 42; END;', [{ name: 'n', direction: 'out', type: 'NUMBER' }])
		assert.equal(r.ok, true, r.ok ? '' : r.error.message)
		if (!r.ok) return
		assert.equal(r.result[0]!.outParams!.n, 42)
	} finally {
		await db.close()
	}
})

test('ora: an INOUT parameter keeps its input and returns the updated value', { skip }, async () => {
	const db = new DbConnection(conn!)
	try {
		const r = await db.exec('BEGIN :n := :n * 2; END;', [{ name: 'n', direction: 'inout', type: 'NUMBER', value: 21 }])
		assert.equal(r.ok, true, r.ok ? '' : r.error.message)
		if (!r.ok) return
		assert.equal(r.result[0]!.outParams!.n, 42)
	} finally {
		await db.close()
	}
})

// review2 §4 (group C): :new/:old are trigger correlation names, not bind placeholders.
// A CREATE TRIGGER using them must run without a "param not found: new" error, and the
// trigger must actually fire.
test('ora: CREATE TRIGGER with :new/:old correlation names runs', { skip }, async () => {
	const db = new DbConnection(conn!)
	// Unique table and trigger names per run: a leftover object from an aborted run can
	// neither fail the CREATE (already exists) nor overwrite a foreign trigger; only
	// objects this test actually created are dropped. Plain CREATE TRIGGER (not OR
	// REPLACE) makes any name collision fail instead of silently replacing someone else's.
	const suffix = randomBytes(8).toString('hex')
	const table = `vv_ra_trg_${suffix}`
	const trig = `vv_trg_${suffix}`
	const trigUpd = `vv_trg_upd_${suffix}`
	let createdTable = false
	let createdTrig = false
	let createdTrigUpd = false
	let bodyErr: unknown = null
	let bodyFailed = false
	try {
		const created = await db.exec(`CREATE TABLE ${table} (id NUMBER, name VARCHAR2(20))`, [])
		createdTable = created.ok
		assert.equal(created.ok, true, created.ok ? '' : created.error.message)
		const trigRes = await db.exec(`CREATE TRIGGER ${trig} BEFORE INSERT ON ${table} FOR EACH ROW BEGIN :new.name := UPPER(:new.name); END;`, [])
		createdTrig = trigRes.ok
		assert.equal(trigRes.ok, true, trigRes.ok ? '' : trigRes.error.message)
		// :new alone is not the whole story: an UPDATE trigger must also read :old to
		// compute the new value, proving the correlation name is preserved on the read
		// side, not just the write side.
		const trigUpdRes = await db.exec(`CREATE TRIGGER ${trigUpd} BEFORE UPDATE ON ${table} FOR EACH ROW BEGIN :new.name := :old.name || ':upd'; END;`, [])
		createdTrigUpd = trigUpdRes.ok
		assert.equal(trigUpdRes.ok, true, trigUpdRes.ok ? '' : trigUpdRes.error.message)
		const ins = await db.exec(`INSERT INTO ${table} (id, name) VALUES (1, :name)`, [{ name: 'name', value: 'lower' }])
		assert.equal(ins.ok, true, ins.ok ? '' : ins.error.message)
		const sel = await db.exec(`SELECT name FROM ${table} WHERE id = 1`, [])
		assert.equal(sel.ok, true, sel.ok ? '' : sel.error.message)
		if (sel.ok) assert.equal(Object.values(sel.result[0]!.rows[0] as Record<string, unknown>)[0], 'LOWER')
		// UPDATE fires the :old-driven trigger: the stored value is derived from the old
		// row's name, not from the literal in the SET clause.
		const upd = await db.exec(`UPDATE ${table} SET name = 'replaced' WHERE id = 1`, [])
		assert.equal(upd.ok, true, upd.ok ? '' : upd.error.message)
		const sel2 = await db.exec(`SELECT name FROM ${table} WHERE id = 1`, [])
		assert.equal(sel2.ok, true, sel2.ok ? '' : sel2.error.message)
		if (sel2.ok) assert.equal(Object.values(sel2.result[0]!.rows[0] as Record<string, unknown>)[0], 'LOWER:upd')
	} catch (err) {
		bodyErr = err
		bodyFailed = true
		throw err
	} finally {
		// Run every cleanup step independently: a DROP that rejects must not skip the
		// remaining DROP nor the connection close, and a db.close() rejection must not
		// mask the body's own failure. Collect returned errors (ok:false) and thrown
		// exceptions alike, then report every failure together with the original error.
		const cleanupErrs: Error[] = []
		const drop = async (label: string, run: () => Promise<TResult<TDbRes[]>>): Promise<void> => {
			try {
				const dr = await run()
				if (!dr.ok) cleanupErrs.push(new Error(`${label} failed: ${dr.error.message}`))
			} catch (err) {
				cleanupErrs.push(err instanceof Error ? err : new Error(`${label} failed: ${String(err)}`))
			}
		}
		if (createdTrigUpd) await drop(`DROP TRIGGER ${trigUpd}`, () => db.exec(`DROP TRIGGER ${trigUpd}`, []))
		if (createdTrig) await drop(`DROP TRIGGER ${trig}`, () => db.exec(`DROP TRIGGER ${trig}`, []))
		if (createdTable) await drop(`DROP TABLE ${table}`, () => db.exec(`DROP TABLE ${table}`, []))
		try {
			await db.close()
		} catch (err) {
			cleanupErrs.push(err instanceof Error ? err : new Error(`db.close() failed: ${String(err)}`))
		}
		if (cleanupErrs.length > 0) {
			if (bodyFailed) throw new AggregateError([bodyErr, ...cleanupErrs], 'test body and cleanup both failed')
			throw cleanupErrs.length === 1 ? cleanupErrs[0]! : new AggregateError(cleanupErrs, 'multiple cleanup steps failed')
		}
	}
})

// review3 1.2: on abort, break() interrupts the statement running on the server; close()
// must wait for it - a close() while a call is in flight answers NJS-032 and the
// connection is not returned to the pool, so its slot leaks. The old code fired break()
// and close() in parallel and swallowed the NJS-032 from the raced close(). The fake
// connection below reproduces that: close() before break() settles rejects with NJS-032.
test('ora: abort waits for break() before close(), returning the slot', async (t) => {
	let breakDone = false
	let breakResolve: (() => void) | undefined
	let executeReject: ((err: Error) => void) | undefined
	let closed = 0
	let dropped = 0
	let closeAttempts = 0
	const fakeConn = {
		break: () => new Promise<void>((resolve) => { breakResolve = () => { breakDone = true; resolve() } }),
		close: (opts?: { drop?: boolean }) => {
			// Count every attempt on entry, not just the successful one: a close() that
			// fires before break() lands rejects with NJS-032, and a later retry would
			// still leave `closed === 1`, masking the race this test must catch. A drop
			// (drop:true) is counted separately so it cannot masquerade as a pool return.
			closeAttempts += 1
			if (opts?.drop) { dropped += 1; return Promise.resolve() }
			if (!breakDone) return Promise.reject(Object.assign(new Error('NJS-032: connection cannot be released'), { code: 'NJS-032' }))
			closed += 1
			return Promise.resolve()
		},
		// On a real server break() ends the running statement (ORA-01013); model that so
		// the interrupted execute() settles and close() waits for the interrupt AND the
		// statement's settle, not just break().
		execute: () => new Promise((_, reject) => { executeReject = reject }),
		queryStream: () => { throw new Error('not a row query') },
	}
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} }))

	const adapter = new OraAdapter({ kind: 'ora', host: '127.0.0.1', port: 1521, service: 'x', user: 'u', password: 'p' } as TConnOra)
	const controller = new AbortController()
	const run = adapter.execStream('UPDATE t SET x = 1', [], () => {}, controller.signal)
	// Observe the launch immediately: an execStream that rejects before the awaits below
	// must not surface as an unhandledRejection while the test waits on the barriers, but the
	// reason is recorded (not swallowed) so an early rejection surfaces in the checks instead
	// of the test spinning on a barrier that will never open.
	let runErr: { error: unknown } | null = null
	run.catch((err: unknown) => { runErr = { error: err } })
	await new Promise((resolve) => setImmediate(resolve)) // let execute() start (stuck)
	controller.abort()
	await new Promise((resolve) => setImmediate(resolve)) // onAbort ran, finally awaits break()

	// A failed check must still open every barrier and await the launched run, or the test
	// would park the release on an unopened barrier and leak the torn-down state after the
	// mocks are restored. The original check error is preserved below. The failure is stored
	// as `{ error }` so a rejection whose reason is `undefined` is still recorded as a
	// failure (an `undefined` sentinel would conflate "no error" with "rejected undefined").
	let check: { error: unknown } | null = null
	try {
		if (runErr !== null) throwBoxedError(runErr)
		assert.equal(closeAttempts, 0, 'close() must not even be attempted before break() lands')
		// break() landed, but the interrupted execute() is still in flight: close() must still
		// wait for the statement to settle, or it would race the running statement into NJS-032.
		// The finally awaits dmlDone (the execute() settle) before close(), so after break()
		// resolves the release must be parked on that wait, not closing the connection. The old
		// test resolved break() and rejected execute() in one synchronous block, so a close()
		// that fired right after break() (while execute() was still running) would have passed.
		breakResolve?.()
		await new Promise((resolve) => setImmediate(resolve))
		assert.equal(closeAttempts, 0, 'close() must not be attempted while the interrupted execute() is still in flight')
	} catch (err) {
		check = { error: err }
	} finally {
		try {
			breakResolve?.()
			executeReject?.(Object.assign(new Error('ORA-01013: user requested cancel of current operation'), { errorNum: 1013 }))
			await withTimeout(run, 5000, 'cancelled execStream to settle')
		} catch (cleanupErr) {
			if (check === null) check = { error: cleanupErr }
		}
	}
	if (check !== null) throw check.error

	assert.equal(closeAttempts, 1, 'close() must be attempted exactly once, after break() lands and execute() settles')
	assert.equal(closed, 1, 'the connection must be returned to the pool')
	assert.equal(dropped, 0, 'the single close() must not drop the connection')
})

// review finding #8: the wait for break() itself must be bounded. A break() that never
// lands used to hang release before the bounded waits for the stream/DML, so a stuck
// statement could never be released and repeated cancels exhausted the pool. The wait is
// now bounded, and a timed-out break() drops the session instead of pooling a busy one.
test('ora: a hung break() drops the connection instead of hanging release', { timeout: 10000 }, async (t) => {
	let dropped = 0
	let closed = 0
	const fakeConn = {
		break: () => new Promise<void>(() => {}), // never settles
		close: (opts?: { drop?: boolean }) => {
			if (opts?.drop) { dropped += 1 } else { closed += 1 }
			return Promise.resolve()
		},
		execute: () => new Promise(() => {}), // a stuck DML: never settles
		queryStream: () => { throw new Error('not a row query') },
	}
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} }))

	const adapter = new OraAdapter({ kind: 'ora', host: '127.0.0.1', port: 1521, service: 'x', user: 'u', password: 'p' } as TConnOra)
	const controller = new AbortController()
	const run = adapter.execStream('UPDATE t SET x = 1', [], () => {}, controller.signal)
	// Observe the launch immediately: the final `await run` still surfaces any rejection, but
	// the handler must be attached before the two awaits below so a launch that rejects while
	// execute() is starting does not surface as an unhandledRejection.
	run.catch(() => {})
	await new Promise((resolve) => setImmediate(resolve)) // let execute() start (stuck)
	controller.abort()
	await run // the finally bounds the break() wait (~1s) then drops the session

	assert.equal(dropped, 1, 'a break() that never lands must drop the session')
	assert.equal(closed, 0, 'a busy session must not be returned to the pool')
})

// The same NJS-032 race on the transaction path: a mid-transaction abort tears the
// connection down while a statement is still running on the server.
test('ora: execTxDynamic closes only after break() lands on a mid-transaction abort', async (t) => {
	let breakDone = false
	let breakResolve: (() => void) | undefined
	let executeReject: ((err: Error) => void) | undefined
	let closed = 0
	let closeAttempts = 0
	let closeDrop = false
	const fakeConn = {
		break: () => new Promise<void>((resolve) => { breakResolve = () => { breakDone = true; resolve() } }),
		close: (options?: { drop?: boolean }) => {
			// Count every attempt on entry, not just the successful one: a close() that
			// fires before break() lands rejects with NJS-032, and a later retry would
			// still leave `closed === 1`, masking the race this test must catch.
			closeAttempts += 1
			if (!breakDone) return Promise.reject(Object.assign(new Error('NJS-032: connection cannot be released'), { code: 'NJS-032' }))
			closed += 1
			closeDrop = options?.drop ?? false
			return Promise.resolve()
		},
		// On a real server break() ends the running statement (ORA-01013); model that so
		// close() waits for both the interrupt and the statement's settle, not just break().
		execute: () => new Promise((_, reject) => { executeReject = (err) => reject(err) }),
		rollback: () => Promise.resolve(),
		commit: () => Promise.resolve(),
	}
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} }))

	const adapter = new OraAdapter({ kind: 'ora', host: '127.0.0.1', port: 1521, service: 'x', user: 'u', password: 'p' } as TConnOra)
	const p = adapter.execTxDynamic(async (exec) => {
		await exec('SELECT 1 FROM dual', [])
	}, 50)

	// Bound the result wait and keep every later check inside one try: a failure at any
	// point must still open the break()/execute() barriers and wait out the teardown
	// (bounded), preserving the original error, so the release cannot stay parked past
	// the mock restoration.
	let r!: Awaited<typeof p>
	let check: { error: unknown } | null = null
	try {
		r = await withTimeout(p, 5000, 'the transaction to settle on its deadline')
		assert.equal(r.ok, false)
		if (!r.ok) assert.equal(r.error.kind, 'timeout')

		// Let the abort handler run, then let break() land and the interrupted statement
		// settle (as it does on a real server) so close() may proceed.
		await new Promise((resolve) => setImmediate(resolve))
		assert.equal(closeAttempts, 0, 'close() must not even be attempted before break() lands')
	} catch (err) {
		check = { error: err }
	} finally {
		try {
			breakResolve?.()
			executeReject?.(Object.assign(new Error('ORA-01013: user requested cancel of current operation'), { errorNum: 1013 }))
			await waitUntil(() => closeAttempts === 1, 5000, 'close() to be attempted after break() lands')
		} catch (cleanupErr) {
			if (check === null) check = { error: cleanupErr }
		}
	}
	if (check !== null) throw check.error
	await new Promise((resolve) => setImmediate(resolve))

	assert.equal(closeAttempts, 1, 'close() must be attempted exactly once, after break() lands')
	assert.equal(closed, 1)
	assert.equal(closeDrop, false, 'close() must return the connection to the pool, not drop it')
})

// review4 §2.3: an abort that lands while commit() is in flight tears the connection down
// in the abort handler (break + close). The commit catch used to roll back unconditionally,
// so rollback() raced the handler's close() on the same connection. The fix only rolls back
// a real commit failure (signal not aborted) and leaves the aborted path to the teardown.
test('ora: an abort during commit skips rollback (no race with the closing connection)', async (t) => {
	let breakResolve: (() => void) | undefined
	let commitReject!: (err: Error) => void
	let rollbackCalls = 0
	let closed = 0
	const controller = new AbortController()
	const fakeConn = {
		// break() interrupts the in-flight commit on the server, which rejects it.
		break: () => {
			commitReject(Object.assign(new Error('ORA-01013: user requested cancel'), { code: 'NJS-005' }))
			return new Promise<void>((resolve) => { breakResolve = resolve })
		},
		close: () => { closed += 1; return Promise.resolve() },
		execute: async () => ({ rowsAffected: 0, implicitResults: undefined, outBinds: undefined }),
		rollback: () => { rollbackCalls += 1; return Promise.resolve() },
		commit: () => new Promise<void>((_res, rej) => {
			commitReject = rej
			// The commit is now pending; abort while it is in flight. (The deadline is
			// cleared before commit, so an external abort is what interrupts it now.)
			controller.abort()
		}),
	}
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} }))

	const adapter = new OraAdapter({ kind: 'ora', host: '127.0.0.1', port: 1521, service: 'x', user: 'u', password: 'p' } as TConnOra)
	// The callback succeeds immediately, so the transaction reaches commit(); the
	// external abort then fires while commit() is still pending.
	const p = adapter.execTxDynamic(async () => {}, undefined, controller.signal)

	// Bound the result wait and open the break() barrier in a finally: a failed check (or a
	// hang) must still let the aborted teardown proceed to close(), and the cleanup wait is
	// bounded so a stuck release() cannot hang the suite past the mock restoration.
	let r!: Awaited<typeof p>
	let check: { error: unknown } | null = null
	try {
		r = await withTimeout(p, 5000, 'the transaction to settle on the abort')
		assert.equal(r.ok, false)
	} catch (err) {
		check = { error: err }
	} finally {
		try {
			// Let the abort handler finish its teardown (release() awaits break(), then closes).
			await new Promise((resolve) => setImmediate(resolve))
			breakResolve?.()
			await waitUntil(() => closed === 1, 5000, 'the teardown to close the connection once break() lands')
		} catch (cleanupErr) {
			if (check === null) check = { error: cleanupErr }
		}
	}
	if (check !== null) throw check.error
	await new Promise((resolve) => setImmediate(resolve))

	assert.equal(rollbackCalls, 0, 'an aborted commit must not rollback against the closing connection')
	assert.equal(closed, 1, 'the teardown must close the connection exactly once')
})

// review4 1.2: the deadline can fire while getConnection() is still in flight; break() on
// a connection where nothing is executing would leave the session cancelled, so its next
// statement answers ORA-01013. The fix finishes without break() and lets the finally close
// the idle connection back to the pool.
test('ora: execStream early abort closes without break() on an idle connection', async (t) => {
	let release!: () => void
	const gate = new Promise<void>((resolve) => { release = resolve })
	let enteredResolve!: () => void
	const entered = new Promise<void>((resolve) => { enteredResolve = resolve })
	let broken = 0
	let closed = 0
	let dropped = 0
	let sqlRan = 0
	const fakeConn = {
		break: () => { broken += 1; return Promise.resolve() },
		// Count a dropped connection separately from a normal pool return: the early abort
		// must hand the idle connection BACK, and counting every close() as a return would
		// let a regression that drops the session pass the closed===1 check below (#55).
		close: (opts?: { drop?: boolean }) => {
			if (opts?.drop) dropped += 1
			else closed += 1
			return Promise.resolve()
		},
		execute: () => { sqlRan += 1; return new Promise(() => {}) },
		queryStream: () => { sqlRan += 1; throw new Error('must not be reached') },
	}
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({
		getConnection: () => { enteredResolve(); return gate.then(() => fakeConn) },
		close: async () => {},
	}))

	const adapter = new OraAdapter({ kind: 'ora', host: '127.0.0.1', port: 1521, service: 'x', user: 'u', password: 'p' } as TConnOra)
	const controller = new AbortController()
	const events: TDbStreamEvent[] = []
	const run = adapter.execStream('SELECT 1 FROM dual', [], (e) => events.push(e), controller.signal)
	// Observe the launch immediately: a launch that rejects before the awaits below must not
	// surface as an unhandledRejection, but the reason is recorded (not swallowed) so an early
	// rejection surfaces in the entry wait instead of the test timing out on a barrier that
	// will never open.
	let runErr: { error: unknown } | null = null
	run.catch((err: unknown) => { runErr = { error: err } })

	// Abort only after getConnection() has actually started, while the connection is still
	// gated. The cancelled call must finish with kind 'aborted' WITHOUT waiting for the
	// gated getConnection(): a regression that deferred the abort report until the slot
	// arrived would hang below until the bounded wait expires. The entry wait is bounded
	// too: a regression that never reaches getConnection() must fail fast instead of
	// hanging before the barrier below can open.
	let entryCheck: { error: unknown } | null = null
	try {
		// Race getConnection() entry against the run's own settle: an early rejection must
		// surface as the original error, not a timeout on an entry signal that never fires.
		// The deadline is cleared in a finally so a settling run cannot leak the timer.
		let timer!: ReturnType<typeof setTimeout>
		let enteredNow: boolean
		try {
			enteredNow = await Promise.race([
				entered.then(() => true as const),
				run.then(() => false as const, () => false as const),
				new Promise<false>((resolve) => { timer = setTimeout(() => resolve(false), 1000) }),
			])
		} finally {
			clearTimeout(timer)
		}
		if (runErr !== null) throwBoxedError(runErr)
		assert.equal(enteredNow, true, 'getConnection() must start before the abort')
	} catch (err) {
		entryCheck = { error: err }
	}
	controller.abort(new Error('timeout: no data'))

	// Open the barrier in a finally: a failure of any early check (including the race
	// result below) must still let the gated getConnection() settle, and the run must still
	// settle (resolve, not reject or hang) once it opens. The original check error wins over
	// a cleanup failure, so a double failure reports the check, not the cleanup.
	let check: { error: unknown } | null = entryCheck
	try {
		let timer!: ReturnType<typeof setTimeout>
		const deadline = new Promise<false>((resolve) => { timer = setTimeout(() => resolve(false), 1000) })
		let finished: boolean
		try {
			finished = await Promise.race([run.then(() => true as const), deadline])
		} finally {
			clearTimeout(timer)
		}
		assert.equal(finished, true, 'the abort must be reported before the gated getConnection() returns')

		assert.equal(broken, 0, 'break() must not poison an idle connection')
		assert.equal(sqlRan, 0, 'the cancelled call must not run any SQL')
		const finishes = events.filter((e) => e.kind === 'finish') as FinishEvent[]
		assert.equal(finishes.length, 1, 'exactly one finish')
		assert.equal(finishes[0]!.error?.kind, 'aborted', 'the finish must be kind aborted, not a query error')
	} catch (err) {
		if (check === null) check = { error: err }
	} finally {
		release()
		// The aborted call must still settle once the barrier opens (bounded): a rejection
		// or a hang is a regression that deferred the abort report past the barrier, so it
		// must be reported — not swallowed as an equally-valid outcome.
		try {
			await withTimeout(run, 2000, 'the aborted call to settle once the barrier opens')
		} catch (cleanupErr) {
			if (check === null) check = { error: cleanupErr }
		}
	}
	if (check !== null) throw check.error

	// Now let the raced getConnection() settle: the connection is returned to the pool
	// asynchronously (fire-and-forget close scheduled when the raced getConnection settles)
	// without ever running SQL. Poll instead of asserting right after release().
	for (let i = 0; i < 100 && closed === 0 && dropped === 0; i++) await new Promise((r) => setImmediate(r))
	assert.equal(closed, 1, 'the idle connection must be closed back to the pool')
	assert.equal(dropped, 0, 'the idle connection must be returned to the pool, not dropped')
	assert.equal(sqlRan, 0, 'the returned connection must not run SQL')
	assert.equal(broken, 0, 'the late cleanup must not break() the idle connection either')
})

// review4 1.3: a rejected createPool used to be cached in this._pool forever, so a
// transient failure (network down, misconfiguration) replayed the same stale rejection on
// every call until close(). The fix clears the promise on rejection so the next call
// retries, mirroring DbConnection._adapter's non-caching failure.
test('ora: a rejected createPool is retried on the next call', async (t) => {
	let attempts = 0
	let commits = 0
	const m = t.mock.method(oracledb, 'createPool', () => {
		attempts += 1
		if (attempts === 1) return Promise.reject(new Error('network down'))
		return Promise.resolve({
			getConnection: async () => ({ close: () => Promise.resolve(), commit: () => { commits += 1; return Promise.resolve() }, execute: async () => ({ rowsAffected: 0, implicitResults: undefined, outBinds: undefined }) }),
			close: async () => {},
		})
	})
	try {
		const adapter = new OraAdapter({ kind: 'ora', host: 'h', port: 1521, service: 's', user: 'u', password: 'p' } as TConnOra)
		const first: TDbStreamEvent[] = []
		await adapter.execStream('UPDATE t SET x = 1', [], (e) => first.push(e))
		assert.equal(first.length, 1, 'the first call must emit exactly one (failed) finish')
		assert.equal(first[0]!.kind, 'finish')
		assert.equal((first[0]! as FinishEvent).error?.kind, 'connect', 'the first call must surface the connect failure')
		const retry: TDbStreamEvent[] = []
		await adapter.execStream('UPDATE t SET x = 1', [], (e) => retry.push(e))
		const retryFinishes = retry.filter((e) => e.kind === 'finish')
		assert.equal(retryFinishes.length, 1, 'the retried call must emit exactly one finish')
		const retryFinish = retryFinishes[0] as FinishEvent
		assert.equal(retryFinish.error, undefined, 'the retried call must commit without error once the pool recovers')
		assert.equal(commits, 1, 'the retried call must commit exactly once')
	} finally {
		m.mock.restore()
	}
	assert.equal(attempts, 2, 'the second call must create the pool afresh, not replay the stale rejection')
})

// review finding #17: the live pool-abort test below fired execStarted() right after
// exec() returned, which only proves the callback entered execTxDynamic and
// conn.execute() was *invoked* — oracledb queues the round-trip asynchronously, so an
// abort at that point can land before the statement actually runs on the server (an
// idle abort), yet the two-slot check still passes because nothing was ever in flight.
// Prove deterministically that "exec() returned" is not "the statement is running":
// gate the round-trip inside the mocked execute() and show the entry signal fires while
// the statement is still parked before the wire, so break() interrupts an idle session —
// not the running statement the pool test claims to exercise.
test('ora: exec() returning is not proof the statement reached the server', async (t) => {
	let executeInvoked = false
	let statementRunning = false
	let releaseSend!: () => void
	const sendGate = new Promise<void>((resolve) => { releaseSend = resolve })
	const brokenWhileRunning: boolean[] = []
	const fakeConn = {
		break: () => { brokenWhileRunning.push(statementRunning); return Promise.resolve() },
		close: () => Promise.resolve(),
		rollback: () => Promise.resolve(),
		commit: () => Promise.resolve(),
		execute: () => {
			executeInvoked = true
			// The driver dispatches the statement to the wire asynchronously: mark it
			// "running" only once the gated send is released, not at execute() invocation.
			return sendGate.then(() => {
				statementRunning = true
				return { resultSet: undefined, rowsAffected: 0, implicitResults: undefined, outBinds: undefined }
			})
		},
	}
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} }))

	const adapter = new OraAdapter({ kind: 'ora', host: 'h', port: 1521, service: 's', user: 'u', password: 'p' } as TConnOra)
	const controller = new AbortController()
	let entered = false
	const p = adapter.execTxDynamic(async (exec) => {
		const execP = exec('BEGIN DBMS_LOCK.SLEEP(10); END;', [])
		entered = true // the live test's execStarted() fires here, right after exec() returns
		await execP
	}, undefined, controller.signal)
	// Observe the launch immediately: a launch that rejects before the awaits below must not
	// surface as an unhandledRejection while the test waits for the callback, but the reason
	// is recorded (not swallowed) so an early rejection surfaces in the entry wait instead of
	// the test timing out on a callback that will never run.
	let pErr: { error: unknown } | null = null
	p.catch((err: unknown) => { pErr = { error: err } })

	// A failed check must still abort and open the gated send (never leave it dangling) and
	// await the aborted transaction (bounded), preserving the original error, so the parked
	// statement cannot stay in flight past the mock restoration. The entry wait lives inside
	// the protected block: if the callback never runs, the barrier still opens and the
	// launched transaction is still aborted and awaited below.
	let r!: Awaited<typeof p>
	let check: { error: unknown } | null = null
	try {
		await waitUntil(() => entered || pErr !== null, 5000, 'the transaction callback to run')
		if (pErr !== null) throwBoxedError(pErr)
		assert.equal(executeInvoked, true, 'execute() was invoked synchronously by exec()')
		assert.equal(statementRunning, false, 'but the statement is not running: execute() invocation is not the server round-trip')
	} catch (err) {
		check = { error: err }
	} finally {
		try {
			controller.abort(new Error('cancel'))
			releaseSend() // never leave the gated send dangling
			r = await withTimeout(p, 5000, 'the aborted transaction to settle')
		} catch (cleanupErr) {
			if (check === null) check = { error: cleanupErr }
		}
	}
	if (check !== null) throw check.error
	await new Promise((resolve) => setImmediate(resolve)) // let the background release() finish

	assert.equal(r.ok, false)
	if (!r.ok) assert.equal(r.error.kind, 'aborted')
	assert.deepEqual(brokenWhileRunning, [false], 'break() fired while the statement was NOT running - an idle break, not the mid-statement interrupt the pool test claims to exercise')
})

// review3 §4 (Oracle): the review left open whether a connection torn down mid-transaction
// (break() while a statement is still running) comes back into the pool in a healthy state
// or leaks its slot. Prove it live: abort more transactions than the pool has slots while
// DBMS_LOCK.SLEEP keeps a statement running on the server, then run a plain query — it must
// succeed on a healthy connection, so every slot was released and none left dangling.
test('ora: pool stays healthy after repeated mid-transaction aborts', { skip }, async (t) => {
	// A pool of 2 makes a leak impossible to hide: if a torn-down connection is not
	// returned, the next getConnection() stalls and queueTimeout fails the test.
	const oraConn = { ...(conn as TConnOra), poolMax: 2, queueTimeout: 8000 } as TConnOra
	const db = new DbConnection(oraConn)
	// The observer is the "second session" that confirms the first session's statement is
	// still executing. It runs on its own single-slot pool so its getConnection() never
	// contends with the two slots the aborts are exercising (#52/#53).
	const observer = new DbConnection({ ...(conn as TConnOra), poolMax: 1, queueTimeout: 8000 } as TConnOra)
	const markerTable = `vv_abort_marker_${randomBytes(6).toString('hex')}`
	// Finding scan-0009 #56: drop only the table THIS run actually created (never a same-named
	// foreign object) and only after CREATE succeeded. The pre-create DROP is gone: a name
	// collision must fail the CREATE here, not silently destroy someone else's table. The two
	// pools are closed independently so a failed DROP or a failed first close cannot skip the
	// other close, and every cleanup error is reported.
	let markerCreated = false
	t.after(async () => {
		const cleanupErrs: Error[] = []
		if (markerCreated) {
			try {
				const drop = await observer.exec(`DROP TABLE ${markerTable}`, [])
				if (!drop.ok) cleanupErrs.push(new Error(`DROP TABLE ${markerTable} failed: ${drop.error.message}`))
			} catch (err) {
				cleanupErrs.push(err instanceof Error ? err : new Error(`DROP TABLE ${markerTable} failed: ${String(err)}`))
			}
		}
		try {
			await observer.close()
		} catch (err) {
			cleanupErrs.push(err instanceof Error ? err : new Error(`observer.close() failed: ${String(err)}`))
		}
		try {
			await db.close()
		} catch (err) {
			cleanupErrs.push(err instanceof Error ? err : new Error(`db.close() failed: ${String(err)}`))
		}
		if (cleanupErrs.length > 0) throw cleanupErrs.length === 1 ? cleanupErrs[0]! : new AggregateError(cleanupErrs, 'marker-table cleanup failed')
	})
	const created = await observer.exec(`CREATE TABLE ${markerTable} (round_id NUMBER PRIMARY KEY, sid NUMBER)`, [])
	markerCreated = created.ok
	assert.equal(created.ok, true, created.ok ? '' : created.error.message)

	// Finding scan-0008 #52: a probe that FAILS to take a DBMS_LOCK only proves the first
	// session already ACQUIRED it — with release_on_commit => FALSE a cancelled or crashed
	// block can skip RELEASE and leave the lock with a still-open session, so "lock held"
	// does not mean "still executing". Instead each round's statement commits a unique
	// marker (an autonomous transaction, visible to other sessions) and then blocks on a
	// long server-side barrier (DBMS_LOCK.SLEEP(60)). The observer sees this round's own
	// marker — a stale marker from another round or run carries a different key and can
	// never be mistaken for it — and a 60s barrier cannot have elapsed in the milliseconds
	// before the abort, so the statement is provably still executing (inside the barrier)
	// when break() fires.
	for (let round = 0; round < 4; round++) {
		const controller = new AbortController()
		const p = db.execTxDynamic(async (exec) => {
			await exec(
				`DECLARE PROCEDURE mark IS PRAGMA AUTONOMOUS_TRANSACTION; BEGIN ` +
					`INSERT INTO ${markerTable} (round_id, sid) VALUES (${round}, SYS_CONTEXT('USERENV','SID')); COMMIT; END; ` +
					`BEGIN mark; DBMS_LOCK.SLEEP(60); END;`,
				[],
			)
		}, { signal: controller.signal })
		// Observe the transaction immediately after launch: a tx that rejects while the
		// marker is still being polled must not surface as an unhandledRejection, and its
		// premature settle (success or failure) must stop the poll instead of spinning to the
		// marker deadline with a misleading "never reached the barrier" error (#52).
		let pErr: { error: unknown } | null = null
		let pSettled = false
		p.then(() => { pSettled = true }, (err: unknown) => { pSettled = true; pErr = { error: err } })

		let r!: Awaited<typeof p>
		let check: { error: unknown } | null = null
		let probe: ReturnType<typeof observer.exec> | undefined
		let stateProbe: ReturnType<typeof observer.exec> | undefined
		try {
			// Poll until this round's marker is visible. Each probe is bounded by the
			// REMAINING round budget (not a fresh 8s) and is cancellable through the round's
			// signal, so a hung probe cannot stall the round past its deadline (#53).
			const deadline = Date.now() + 8000
			let started = false
			let markerSid = 0
			for (;;) {
				if (pErr !== null) throwBoxedError(pErr)
				if (pSettled) break // the transaction ended before the barrier was entered (#52)
				const remaining = deadline - Date.now()
				if (remaining <= 0) break
				probe = observer.exec(
					`SELECT COUNT(*) AS n, MAX(sid) AS sid FROM ${markerTable} WHERE round_id = ${round}`,
					[],
					{ signal: controller.signal },
				)
				const s = await withTimeout(
					probe,
					remaining,
					`round ${round}: one marker probe to settle`,
				)
				// Finding scan-0009 #56: surface a failed probe immediately instead of spinning
				// until the marker deadline and masking the real cause behind a generic timeout.
				if (!s.ok) throw new Error(`round ${round}: marker probe failed: ${s.error.kind} (${s.error.message})`)
				const row = s.result[0]!.rows[0] as Record<string, unknown>
				if (Number(Object.values(row)[0]) > 0) { started = true; markerSid = Number(Object.values(row)[1]); break }
				await new Promise((resolve) => setTimeout(resolve, 5))
			}
			assert.equal(started, true, `round ${round}: the statement must reach the server and enter the barrier before the abort`)
			// Finding scan-0009 #57: the marker alone proves the autonomous COMMIT ran, not
			// that the session is still executing inside DBMS_LOCK.SLEEP — an error after the
			// marker write would leave the marker visible with the session already idle, and
			// break() would then interrupt an idle session, not the running statement this test
			// claims to exercise. Confirm from the observer that the recorded SID is actually
			// WAITING (blocked in the barrier) before the abort. v$session is the recommended
			// second-connection observation; the live-suite user needs SELECT on it. The raw
			// promise is saved (not just passed into withTimeout) so the abort cleanup below can
			// also await this probe, not only the last marker probe.
			stateProbe = observer.exec(`SELECT state AS st FROM v$session WHERE sid = ${markerSid}`, [], { signal: controller.signal })
			const state = await withTimeout(
				stateProbe,
				4000,
				`round ${round}: the session-state probe to settle`,
			)
			if (!state.ok) throw new Error(`round ${round}: session-state probe failed: ${state.error.kind} (${state.error.message})`)
			assert.equal(
				String(Object.values(state.result[0]!.rows[0] as Record<string, unknown>)[0]).toUpperCase(),
				'WAITING',
				`round ${round}: the session must be WAITING inside DBMS_LOCK.SLEEP before the abort`,
			)
		} catch (err) {
			check = { error: err }
		} finally {
			// Abort on every path: if the statement never reached the barrier, the abort
			// still tears down the (possibly queued) call instead of leaving a 60s sleep to
			// run. Then await the transaction (bounded) even when the start check failed,
			// so a stuck teardown cannot hang the suite.
			controller.abort()
			try {
				r = await withTimeout(p, 8000, `round ${round}: the aborted transaction to settle`)
			} catch (cleanupErr) {
				if (check === null) check = { error: cleanupErr }
			}
			// Finding scan-0009 #58: every probe still in flight (cancelled by the abort above)
			// must settle before the round ends so none can hold the observer's single slot while
			// the next round (or the teardown) needs it — the marker probe AND the session-state
			// probe, not just the last marker probe.
			for (const pending of [probe, stateProbe]) {
				if (pending === undefined) continue
				try {
					await withTimeout(pending, 8000, `round ${round}: the cancelled probe to settle`)
				} catch (cleanupErr) {
					if (check === null) check = { error: cleanupErr }
				}
			}
		}
		if (check !== null) throw check.error
		assert.equal(r.ok, false, `round ${round}: the abort should have fired`)
		if (r.ok) return
		assert.equal(r.error.kind, 'aborted', `round ${round}: ${r.error.kind} (${r.error.message})`)
	}

	// Prove BOTH slots are back in the pool: hold slot #1 behind a controlled barrier (an
	// execTxDynamic whose callback waits on a gate after its connection was claimed) and
	// run a second query in parallel. The gate is opened only after the second query
	// completes, so its success proves slot #2 existed while slot #1 was still held — a
	// bare 100ms pause would not confirm the hold had actually claimed a slot, and a 2s
	// server-side sleep finishes within queueTimeout (8s), so a leak would merely delay
	// the second query instead of failing it. If any slot leaked, only the held slot
	// remains and the second query queues until queueTimeout and fails.
	let releaseHold!: () => void
	const holdGate = new Promise<void>((resolve) => { releaseHold = resolve })
	let holdEntered!: () => void
	const holdClaimed = new Promise<void>((resolve) => { holdEntered = resolve })
	const hold = db.execTxDynamic(async (exec) => {
		// getConnection() happens before the callback runs, so signalling here is the
		// deterministic "slot #1 captured" that a timed pause cannot provide.
		holdEntered()
		await holdGate
		await exec('SELECT 1 AS p FROM dual', [])
	})

	let holdRes: Awaited<typeof hold> | undefined
	let body: { error: unknown } | null = null
	let cleanup: { error: unknown } | null = null
	try {
		// Wait (bounded) for the hold to actually claim its slot, racing the hold's own
		// completion: if the hold fails before its callback runs (a connect error),
		// holdClaimed never resolves and an unbounded await would hang the test forever.
		let timer!: ReturnType<typeof setTimeout>
		const deadline = new Promise<false>((resolve) => { timer = setTimeout(() => resolve(false), 8000) })
		const claimed = await Promise.race([holdClaimed.then(() => true as const), hold.then(() => false as const, () => false as const), deadline])
		clearTimeout(timer)
		assert.equal(claimed, true, 'slot #1 must be captured by the hold before the second query, not fail before the callback runs')

		// Finding scan-0009 #58: the second query gets its OWN cancellation signal. If a slot
		// leaked (only the held slot remains) the query queues on getConnection(); a bare
		// withTimeout would give up but leave the query pending, and it would then start
		// executing once the hold gate opens — racing the cleanup. Cancel it and bounded-wait
		// for it to settle so it cannot run concurrently with the teardown.
		const r2Controller = new AbortController()
		const r2 = db.exec('SELECT 1 AS p FROM dual', [], { signal: r2Controller.signal })
		try {
			const r2Res = await withTimeout(r2, 8000, 'the second query to complete')
			assert.equal(r2Res.ok, true, r2Res.ok ? '' : r2Res.error.message)
			if (r2Res.ok) assert.equal(Object.values(r2Res.result[0]!.rows[0] as Record<string, unknown>)[0], 1)
		} catch (err) {
			body = { error: err }
		} finally {
			r2Controller.abort(new Error('the second query was abandoned'))
			try {
				await withTimeout(r2, 8000, 'the second query to settle after cancellation')
			} catch (settleErr) {
				if (body === null) body = { error: settleErr }
			}
		}
	} catch (err) {
		body = { error: err }
	}
	try {
		releaseHold() // always release slot #1, even if the second query failed
		// Always await the hold (bounded) so its slot returns to the pool; a stuck hold
		// reports instead of hanging the test after the gate opened. The fallback timer is
		// cleared in a nested finally so a rejecting hold or a cleanup timeout cannot leave
		// it armed for 5s, and a cleanup failure is captured rather than masking the body's
		// own failure below.
		let holdTimer!: ReturnType<typeof setTimeout>
		try {
			holdRes = await Promise.race([
				hold,
				new Promise<never>((_, reject) => { holdTimer = setTimeout(() => reject(new Error('hold did not settle after its gate opened')), 5000) }),
			])
		} finally {
			clearTimeout(holdTimer)
		}
		// Finding scan-0008 #54: a hold that settles with { ok: false } does not reject, so
		// it must be surfaced here as a cleanup failure — otherwise a second-query failure
		// is rethrown first and the hold's own error never reaches the diagnostics.
		if (holdRes !== undefined && !holdRes.ok) throw new Error(`the hold failed: ${holdRes.error.kind} (${holdRes.error.message})`)
	} catch (err) {
		cleanup = { error: err }
	}
	if (body !== null || cleanup !== null) {
		if (body !== null && cleanup !== null) {
			throw new AggregateError([body.error, cleanup.error], 'the second query and the hold cleanup both failed')
		}
		throw body !== null ? body.error : cleanup!.error
	}
})

// review15 2.2 (live): an abort that lands between statements has nothing in flight, so
// the teardown must release the connection without break() - break() on an idle session
// leaves it cancelled, and the next statement it serves answers ORA-01013. poolMax 1 makes
// the leak impossible to hide: the same (only) session must come back clean.
test('ora: an abort between statements returns the same session to the pool', { skip }, async (t) => {
	const oraConn = { ...(conn as TConnOra), poolMax: 1 } as TConnOra
	const db = new DbConnection(oraConn)
	t.after(async () => { await db.close() })

	// Finding scan-0009 #55: proving "the next query succeeds" does not prove the SAME
	// session came back — after close({ drop: true }) the pool would simply create a fresh
	// one. Capture the physical SID before the abort and require it unchanged after: with
	// poolMax: 1 there is exactly one session, so a drop+recreate changes the SID (and a
	// break() on the idle session answers ORA-01013), and the assertion catches both.
	const sidQ = "SELECT SYS_CONTEXT('USERENV','SID') AS sid FROM dual"
	const controller = new AbortController()
	let sidBefore = 0
	const r = await db.execTxDynamic(async (exec) => {
		const first = await exec(sidQ, [])  // completes; the connection is now idle
		sidBefore = Number(Object.values(first.rows[0] as Record<string, unknown>)[0])
		controller.abort(new Error('cancel'))      // abort while idle, between statements
		await exec('SELECT 2 AS p FROM dual', [])  // rejects: the signal is already aborted
	}, { signal: controller.signal })

	assert.equal(r.ok, false)
	if (!r.ok) assert.equal(r.error.kind, 'aborted')

	// The torn-down connection is back in the pool. On the old code break() fired on
	// the idle session, leaving it cancelled so this next statement answers ORA-01013; and
	// if the teardown dropped instead of returned the session, the SID would differ.
	const r2 = await db.exec(sidQ, [])
	assert.equal(r2.ok, true, r2.ok ? '' : r2.error.message)
	if (r2.ok) assert.equal(Number(Object.values(r2.result[0]!.rows[0] as Record<string, unknown>)[0]), sidBefore, 'poolMax:1 must hand back the SAME physical session, not a recreated one')
})

// review3 §2.6: :new/:old are trigger correlation names only inside a CREATE [OR REPLACE]
// TRIGGER, in any case. Outside a trigger they are ordinary bind names, so :old/:new must
// still bind instead of being silently skipped (the server would answer ORA-01008).
test('ora: :NEW/:OLD are correlation names only inside CREATE TRIGGER', async () => {
	const t = buildQuery('CREATE TRIGGER trg BEFORE INSERT ON x FOR EACH ROW BEGIN :NEW.name := :OLD.name; END;', [])
	assert.equal(t.sql, 'CREATE TRIGGER trg BEFORE INSERT ON x FOR EACH ROW BEGIN :NEW.name := :OLD.name; END;')
	assert.deepEqual({ ...t.binds }, {})
	const u = buildQuery('UPDATE t SET ver = ver + 1 WHERE ver = :old', [{ name: 'old', value: 5 }])
	assert.deepEqual({ ...u.binds }, { old: 5 })
	const v = buildQuery('SELECT :new AS x FROM dual', [{ name: 'new', value: 1 }])
	assert.ok('new' in v.binds)
})

// scan-0012 #15 (corrects review7 §2.5): Oracle folds unquoted bind names to upper case, so
// :V and :v are the SAME variable. review7 bound both spellings, handing the driver two
// entries for one logical bind (it normalizes both keys to the folded name), which the
// server could reject. One canonical entry per folded name is built; the first spelling wins.
test('ora: a param written in two cases binds a single canonical entry (scan-0012 #15)', () => {
	const q = buildQuery('SELECT :V AS a, :v AS b FROM dual', [{ name: 'v', value: 1 }])
	assert.deepEqual({ ...q.binds }, { V: 1 }, ':V and :v are one folded variable and must produce exactly one bind')
})

// review8 §2.7: two params differing only by case (:V vs :v) are the same Oracle bind,
// so a silent overwrite would be wrong - buildQuery rejects the conflict up front.
test('ora: two params differing only by case are rejected', () => {
	assert.throws(
		() => buildQuery('SELECT :V AS a, :v AS b FROM dual', [
			{ name: 'V', value: 1 },
			{ name: 'v', value: 2 },
		]),
		/duplicate param \(case-insensitive\)/,
	)
})

// review24 2.2: the duplicate check used to scan every param, so two unused params
// differing only by case (:v/:V not in the SQL) falsely threw. README:215 says extra
// params the SQL does not mention are ignored - the check must only see used names.
test('ora: unused params differing only by case are ignored, not rejected', () => {
	const q = buildQuery('SELECT :a AS x FROM dual', [
		{ name: 'a', value: 1 },
		{ name: 'v', value: 2 },
		{ name: 'V', value: 3 },
	])
	assert.deepEqual({ ...q.binds }, { a: 1 })
})

// Finding scan-0008 #55: a used quoted placeholder (:\"foo\") resolves by exact spelling, so
// two params carrying that SAME exact name would silently overwrite each other's bind (the
// binding loop writes the same quoted key twice and the last one wins). buildQuery must
// reject that collision — the unquoted check above only sees case-folded names and cannot
// catch an exact quoted duplicate. Exact duplicates of a name the SQL does not use must stay
// ignored, exactly like the case-only duplicates above.
test('ora: duplicate params collide only for used placeholders', () => {
	assert.throws(
		() => buildQuery('SELECT :"foo" FROM dual', [{ name: 'foo', value: 1 }, { name: 'foo', value: 2 }]),
		/duplicate param \(quoted\): foo/,
		'two params with the same exact name for a used quoted placeholder must reject',
	)
	const q = buildQuery('SELECT :a AS x FROM dual', [
		{ name: 'a', value: 1 },
		{ name: 'unused', value: 2 },
		{ name: 'unused', value: 3 },
	])
	assert.deepEqual({ ...q.binds }, { a: 1 }, 'exact duplicates of an unused name must stay ignored')
})

// review4 §2.4: the isTrigger probe missed CREATE [OR REPLACE] EDITIONABLE/NONEDITIONABLE
// TRIGGER and the REFERENCING clause, so :new/:old inside those were treated as binds (the
// server answers ORA-01008) and a REFERENCING NEW AS n / OLD AS o rename was never honoured
// (param not found: n). Both must be correlation names, not placeholders.
test('ora: EDITIONABLE trigger and REFERENCING NEW AS are correlation names', async () => {
	const a = buildQuery('CREATE OR REPLACE EDITIONABLE TRIGGER trg BEFORE INSERT ON x FOR EACH ROW BEGIN :NEW.n := :OLD.o; END;', [])
	assert.deepEqual({ ...a.binds }, {})
	const b = buildQuery('CREATE OR REPLACE NONEDITIONABLE TRIGGER trg BEFORE UPDATE ON x REFERENCING NEW AS n OLD AS o FOR EACH ROW BEGIN :n.x := :o.y; END;', [])
	assert.deepEqual({ ...b.binds }, {})
})

// review finding #24: a quoted correlation name (REFERENCING NEW AS "new value") is
// referenced in the body as :"new value". The lexer must recognize the quoted reference and
// match it case-preserved against the correlation set, leaving it a correlation (not a
// bind); an unquoted :new value is folded to upper case and must never match a quoted name.
test('ora: quoted correlation references match case-preserved, not as binds', () => {
	const a = buildQuery(
		'CREATE TRIGGER trg BEFORE INSERT ON x REFERENCING NEW AS "new value" OLD AS "old ref" FOR EACH ROW BEGIN :"new value".a := :"old ref".b; :v := 1; END;',
		[{ name: 'v', value: 1 }],
	)
	assert.deepEqual(Object.keys(a.binds).sort(), ['v'])
	assert.ok(a.sql.includes(':"new value".a := :"old ref".b'), 'correlation references stay verbatim (quoted)')
	assert.ok(a.sql.includes(':v := 1'))
})

// #91: the REFERENCING keyword inside a quoted identifier in the header must not start a
// correlation clause; :new stays a correlation name (default) and nothing is bound, and the
// SQL passes through verbatim.
test('ora: REFERENCING inside a quoted header identifier is not a correlation clause', () => {
	// The quoted identifier carries the whole rename-like construct, so a parser that
	// failed to skip quoted identifiers would read REFERENCING NEW AS fake, treat :fake
	// as a correlation name and drop it from the bindings. :new must stay a correlation
	// reference; :fake must remain an ordinary bind.
	const sql = 'CREATE TRIGGER trg BEFORE INSERT ON "tbl REFERENCING NEW AS fake" FOR EACH ROW BEGIN :new.id := :fake.id; END;'
	const a = buildQuery(sql, [{ name: 'fake', value: 1 }])
	assert.deepEqual({ ...a.binds }, { fake: 1 }, ':fake must stay a bind - the quoted identifier is not a REFERENCING clause')
	assert.equal(a.sql, sql)
})

// A quoted bind name outside a trigger (or a quoted name that is not a correlation) is an
// ordinary bind: it must be added to binds and matched case-preserved, not silently dropped
// (which left the server answering ORA-01008 with an empty binds map).
test('ora: a quoted bind name is bound case-preserved', () => {
	const a = buildQuery('SELECT :"my col" FROM dual', [{ name: 'my col', value: 1 }])
	assert.deepEqual(Object.keys(a.binds), ['"my col"'])
	assert.ok(a.sql.includes(':"my col"'))
})

// A quoted :"foo" and an unquoted :foo in the same statement are distinct Oracle variables:
// the unquoted one folds to FOO (case-insensitive) while the quoted one stays byte-exact and
// oracledb needs the quoted key to reach it. FOO must land on :foo and foo on :"foo", and a
// param that exactly matches the quoted name must not also overwrite the unquoted binding.
test('ora: quoted and unquoted placeholders of the same name bind separately', () => {
	const a = buildQuery('SELECT :foo, :"foo" FROM dual', [
		{ name: 'FOO', value: 1 },
		{ name: 'foo', value: 2 },
	])
	assert.deepEqual({ ...a.binds }, { foo: 1, '"foo"': 2 })
})

// The quoted/unquoted split must hold against a live Oracle too: :foo (unquoted → FOO)
// and :"foo" (quoted → "foo") are distinct variables, so one SELECT proves each placeholder
// carries its own value through the driver round-trip, not just through buildQuery().
test('ora: quoted and unquoted binds return their own values from a live SELECT', { skip }, async () => {
	const db = new DbConnection(conn!)
	try {
		const r = await db.exec('SELECT :foo AS unquoted, :"foo" AS quoted FROM dual', [
			{ name: 'FOO', value: 'unq' },
			{ name: 'foo', value: 'quoted' },
		])
		assert.equal(r.ok, true, r.ok ? '' : r.error.message)
		if (!r.ok) return
		const row = r.result[0]!.rows[0] as Record<string, unknown>
		assert.equal(row.UNQUOTED, 'unq', 'the unquoted :foo must resolve to the FOO param')
		assert.equal(row.QUOTED, 'quoted', 'the quoted :"foo" must resolve to the foo param')
	} finally {
		await db.close()
	}
})

// REFERENCING may also rename PARENT (PARENT AS p), and the clause is bounded by the row /
// body part (FOR EACH ROW, WHEN, BEGIN, ...): a word later in the trigger body is not a
// rename, and the default NEW/OLD correlation names keep applying there.
test('ora: REFERENCING PARENT AS is a correlation name and the body is not scanned', () => {
	const a = buildQuery(
		'CREATE OR REPLACE TRIGGER trg BEFORE INSERT ON x REFERENCING OLD AS o NEW AS n PARENT AS p FOR EACH ROW BEGIN :p.id := :n.id + :o.id; END;',
		[],
	)
	assert.deepEqual({ ...a.binds }, {})
	const b = buildQuery(
		"CREATE TRIGGER trg2 BEFORE INSERT ON x REFERENCING OLD AS o FOR EACH ROW BEGIN :new.id := :o.id; INSERT INTO log VALUES ('NEW row'); END;",
		[],
	)
	assert.deepEqual({ ...b.binds }, {})
})

// oracleReferencingNames folds unquoted names to UPPER (Oracle folds unquoted identifiers)
// and keeps quoted names byte-exact, so a quoted "Foo" is never confused with an unquoted
// :foo bind. The clause ends at the first body keyword, and a quoted identifier containing
// the word REFERENCING is skipped rather than faking the clause.
test('ora: oracleReferencingNames folds unquoted and keeps quoted names', () => {
	assert.deepEqual(oracleReferencingNames('REFERENCING NEW AS n OLD AS o PARENT AS p FOR EACH ROW'), { quoted: [], unquoted: ['N', 'O', 'P'] })
	assert.deepEqual(oracleReferencingNames('REFERENCING NEW AS "Foo" OLD AS "old" FOR EACH ROW'), { quoted: ['Foo', 'old'], unquoted: [] })
	assert.deepEqual(oracleReferencingNames('REFERENCING NEW AS n BEGIN'), { quoted: [], unquoted: ['N'] })
	assert.deepEqual(oracleReferencingNames('CREATE TRIGGER trg BEFORE INSERT ON "tbl REFERENCING NEW AS fake" FOR EACH ROW'), { quoted: [], unquoted: [] })
})

// A reference resolves to a correlation name only when the two case-normalized forms are equal:
// unquoted identifiers fold to uppercase, quoted ones keep their case. For NEW AS "Foo" the
// reference :Foo folds to FOO while the quoted "Foo" keeps Foo, so they differ and :Foo stays
// a bind (requiring a matching param). A quoted :"NEW" keeps NEW, equal to the folded default
// NEW correlation, so it is not a bind.
test('ora: quoted correlation names match unquoted references only when the case aligns', () => {
	// :Foo is an unquoted reference and folds to FOO; the quoted correlation "Foo" stays
	// Foo, so FOO != Foo and :Foo remains a bind (a param must be present).
	assert.doesNotThrow(() => buildQuery('CREATE TRIGGER trg BEFORE INSERT ON x REFERENCING NEW AS "Foo" FOR EACH ROW BEGIN :Foo := 1; END;', [{ name: 'Foo', value: 1, type: 'NUMBER' }]))
	assert.throws(() => buildQuery('CREATE TRIGGER trg BEFORE INSERT ON x REFERENCING NEW AS "Foo" FOR EACH ROW BEGIN :Foo := 1; END;', []), /param not found: Foo/)
	// "FOO" is quoted but all-caps, so it equals the folded :foo (FOO): the reference is
	// the correlation, not a bind, and needs no param.
	assert.doesNotThrow(() => buildQuery('CREATE TRIGGER trg BEFORE INSERT ON x REFERENCING NEW AS "FOO" FOR EACH ROW BEGIN :foo := 1; END;', []))
	// a quoted :"NEW" reference normalizes to NEW, the same as the default unquoted NEW
	// correlation, so it is not a bind either.
	assert.doesNotThrow(() => buildQuery('CREATE TRIGGER trg BEFORE INSERT ON x FOR EACH ROW BEGIN :"NEW" := 1; END;', []))
})

// review3 §2.7: connection.ts documents queueTimeout 0 as "never", but the pool dropped it
// and fell back to the driver default. It must be passed through verbatim.
test('ora: queueTimeout 0 is passed through to createPool', async (t) => {
	let opts: { queueTimeout?: number } = {}
	const m = t.mock.method(oracledb, 'createPool', (o: { queueTimeout?: number }) => {
		opts = o
		return Promise.resolve({ getConnection: async () => { throw new Error('unreachable') }, close: async () => {} })
	})
	try {
		const adapter = new OraAdapter({ kind: 'ora', host: 'h', port: 1521, service: 's', user: 'u', password: 'p', queueTimeout: 0 } as TConnOra)
		await adapter.execStream('SELECT 1 FROM dual', [], () => {})
	} finally {
		m.mock.restore()
	}
	assert.equal(opts.queueTimeout, 0)
})

// review8 §3.d (deferred): pool sizing went into oracledb.createPool unvalidated, so a
// negative / fractional / NaN value failed (or misbehaved) there instead of at construction.
test('ora: invalid pool sizing throws a TypeError at construction', () => {
	const base = { kind: 'ora', host: 'h', port: 1521, service: 's', user: 'u', password: 'p' }
	assert.throws(() => new OraAdapter({ ...base, poolMin: -1 } as TConnOra), TypeError)
	assert.throws(() => new OraAdapter({ ...base, poolMax: 0 } as TConnOra), TypeError)
	assert.throws(() => new OraAdapter({ ...base, poolIncrement: 0 } as TConnOra), TypeError)
	assert.throws(() => new OraAdapter({ ...base, poolMin: 5, poolMax: 3 } as TConnOra), TypeError)
	assert.throws(() => new OraAdapter({ ...base, poolMin: 1.5 } as TConnOra), TypeError)
})

// review4 §2.10: the abort finish used to carry String(signal.reason), so an Error reason
// surfaced as "Error: timeout: ...". abortError() must take Error.message instead.
test('ora: execStream abort reason is the error message, not "Error: ..."', async (t) => {
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => ({ close: async () => {} }), close: async () => {} }))
	const adapter = new OraAdapter({ kind: 'ora', host: '127.0.0.1', port: 1521, service: 'x', user: 'u', password: 'p' } as TConnOra)
	const controller = new AbortController()
	controller.abort(new Error('cancelled by client'))
	const events: TDbStreamEvent[] = []
	await adapter.execStream('SELECT 1 FROM dual', [], (e) => events.push(e), controller.signal)
	assert.equal(events.length, 1)
	const finish = events[0] as FinishEvent
	assert.equal(finish.kind, 'finish')
	assert.equal(finish.error?.kind, 'aborted')
	assert.equal(finish.error?.message, 'cancelled by client')
})

// review3 §2.8: a parenthesised subquery still returns rows; it must route to queryStream,
// not execute(), which discards the rows.
test('ora: a parenthesised SELECT or WITH is a row query', async () => {
	assert.equal(isRowQuery('(SELECT 1 FROM dual)'), true)
	assert.equal(isRowQuery('( WITH x AS (SELECT 1 AS a) SELECT a FROM x )'), true)
	assert.equal(isRowQuery('( UPDATE t SET x = 1 )'), false)
	assert.equal(isRowQuery('BEGIN :n := 1; END;'), false)
})

// review3 §2.8: buildQuery runs before getConnection(), so a "param not found" never holds
// a pool slot the way it used to when validation happened after the connection was taken.
test('ora: param not found fails before acquiring a connection', async (t) => {
	let acquired = 0
	const m = t.mock.method(oracledb, 'createPool', () => Promise.resolve({
		getConnection: async () => { acquired += 1; throw new Error('unreachable') },
		close: async () => {},
	}))
	const events: TDbStreamEvent[] = []
	try {
		const adapter = new OraAdapter({ kind: 'ora', host: 'h', port: 1521, service: 's', user: 'u', password: 'p' } as TConnOra)
		await adapter.execStream('SELECT :missing FROM dual', [], (e) => events.push(e))
	} finally {
		m.mock.restore()
	}
	assert.equal(acquired, 0)
	assert.equal(events.length, 1)
	const finish = events[0] as FinishEvent
	assert.equal(finish.kind, 'finish')
	assert.match(finish.error?.message ?? '', /param not found: missing/)
})

// review3 §2.8: a PL/SQL block with DBMS_SQL.RETURN_RESULT returns its result sets in
// res.implicitResults; with resultSet:true each is a ResultSet carrying its own metadata.
// The adapter must emit each as its own schema+rows and close every ResultSet (an open
// ResultSet keeps its cursor alive and the connection never returns to the pool).
test('ora: implicit results are emitted as their own result sets and closed', async (t) => {
	let executeOpts: { resultSet?: boolean } = {}
	// Per-cursor close counters, not a shared total: a shared `closed === 2` would pass two
	// closes on the first cursor and none on the second. Each cursor must close exactly once.
	let closedA = 0
	let closedB = 0
	const fakeConn = {
		break: () => Promise.resolve(),
		close: () => Promise.resolve(),
		queryStream: () => { throw new Error('not a row query') },
		commit: () => Promise.resolve(),
		execute: async (_sql: string, _binds: unknown, opts: { resultSet?: boolean }) => {
			executeOpts = opts
			return {
				rowsAffected: undefined,
				implicitResults: [
					{ metaData: [{ name: 'A', dbTypeName: 'NUMBER' }], getRows: (() => { let n = 0; return async () => (n++ === 0 ? [{ A: 1 }] : []) })(), close: async () => { closedA += 1 } },
					{ metaData: [{ name: 'B', dbTypeName: 'VARCHAR2' }], getRows: (() => { let n = 0; return async () => (n++ === 0 ? [{ B: 'x' }, { B: 'y' }] : []) })(), close: async () => { closedB += 1 } },
				],
			}
		},
	}
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} }))

	const adapter = new OraAdapter({ kind: 'ora', host: '127.0.0.1', port: 1521, service: 'x', user: 'u', password: 'p' } as TConnOra)
	const events: TDbStreamEvent[] = []
	await adapter.execStream('BEGIN NULL; END;', [], (e) => events.push(e))

	assert.equal(executeOpts.resultSet, true, 'resultSet:true is what carries each set\'s metadata')
	const schemas = events.filter((e): e is SchemaEvent => e.kind === 'schema')
	const rows = events.filter((e): e is RowEvent => e.kind === 'row')
	assert.equal(schemas.length, 2)
	assert.equal(schemas[0]!.schema[0]!.name, 'A')
	assert.equal(schemas[1]!.schema[0]!.name, 'B')
	assert.equal(rows.length, 3)
	// Assert the full interleaving, not just filtered counts: a stream that emitted both
	// schemas up front (before the first set's rows) would still pass a schema-count + row-
	// count check. Each set must emit its schema and then its rows, in order, before finish.
	assert.deepEqual(
		events.map((e) => e.kind),
		['schema', 'row', 'schema', 'row', 'row', 'finish'],
		'each set must emit schema then its own rows before the next set, ending in one finish',
	)
	assert.deepEqual(rows.map((e) => e.row), [{ A: 1 }, { B: 'x' }, { B: 'y' }])
	assert.equal(events.filter((e) => e.kind === 'finish').length, 1, 'exactly one finish')
	assert.equal((events.find((e) => e.kind === 'finish') as FinishEvent).error, undefined, 'the finish must carry no error')
	assert.equal(closedA, 1, 'the first implicit cursor must be closed exactly once')
	assert.equal(closedB, 1, 'the second implicit cursor must be closed exactly once')
})

// review finding #26: execStream used to read each implicit ResultSet whole (getRows()
// with no bound) and buffer every set before the first schema/row event. A large set
// could exhaust memory or trip the first-event deadline while rows were already streaming
// in. The adapter now reads each set in bounded chunks and emits rows as they arrive, so
// the first row lands after the first chunk, not after the whole set.
test('ora: implicit rows stream in bounded chunks, not as one whole buffered set', async (t) => {
	const chunks: number[] = []
	let closed = 0
	let secondReadStarted!: () => void
	const secondReadStartedP = new Promise<void>((resolve) => { secondReadStarted = resolve })
	let releaseSecond!: () => void
	const secondReadGate = new Promise<void>((resolve) => { releaseSecond = resolve })
	const fakeConn = {
		break: () => Promise.resolve(),
		close: () => Promise.resolve(),
		queryStream: () => { throw new Error('not a row query') },
		commit: () => Promise.resolve(),
		execute: async () => ({
			rowsAffected: undefined,
			implicitResults: [
				{
					metaData: [{ name: 'A', dbTypeName: 'NUMBER' }],
					getRows: async (numRows: number) => {
						chunks.push(numRows)
						if (chunks.length === 1) return [{ A: 1 }, { A: 2 }]
						if (chunks.length === 2) {
							// Block the second read: the rows of the first chunk must
							// already have been delivered to the consumer before this read
							// is allowed to proceed, which a whole-set buffering
							// implementation would not satisfy.
							secondReadStarted()
							await secondReadGate
							return [{ A: 3 }]
						}
						return []
					},
					close: async () => { closed += 1 },
				},
			],
		}),
	}
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} }))

	const adapter = new OraAdapter({ kind: 'ora', host: '127.0.0.1', port: 1521, service: 'x', user: 'u', password: 'p' } as TConnOra)
	const events: TDbStreamEvent[] = []
	const run = adapter.execStream('BEGIN NULL; END;', [], (e) => events.push(e))
	// Observe the launch immediately: a launch that rejects before the waits below must not
	// surface as an unhandledRejection, but the reason is recorded (not swallowed) so an
	// early rejection surfaces in the check below instead of the barrier timing out.
	let runErr: { error: unknown } | null = null
	run.catch((err: unknown) => { runErr = { error: err } })

	// The entry wait, its checks, and the gate/run settle all live in ONE protected block:
	// if run rejects during the entry race (a failure before the second read starts), the
	// gate must still open and the run must still be awaited, preserving the primary error.
	// The failure is stored as `{ error }` so a rejection whose reason is `undefined` is
	// still recorded.
	let check: { error: unknown } | null = null
	try {
		// Wait (bounded) for the second read to start: by then the first chunk has been read
		// and its rows must already be in the consumer's hands. The run is raced too: if it
		// settles before the second read starts (or rejects outright), that failure surfaces
		// here instead of the barrier timing out with a misleading "not started" error.
		let timer!: ReturnType<typeof setTimeout>
		const deadline = new Promise<false>((resolve) => { timer = setTimeout(() => resolve(false), 1000) })
		let started: boolean
		try {
			started = await Promise.race([secondReadStartedP.then(() => true as const), run.then(() => false as const), deadline])
		} finally {
			clearTimeout(timer)
		}
		if (runErr !== null) throwBoxedError(runErr)
		assert.equal(started, true, 'the second read must start while the first chunk is being streamed')
		const delivered = events.filter((e): e is RowEvent => e.kind === 'row').map((e) => e.row)
		assert.deepEqual(delivered, [{ A: 1 }, { A: 2 }], 'the first chunk rows must be delivered before the second read returns')
	} catch (err) {
		check = { error: err }
	} finally {
		// Open the gate and await the run no matter how the checks end: a failed check must
		// still let the blocked second read proceed and settle, or the background read stays
		// unfinished and holds the event loop while the test restores its mocks. The wait is
		// bounded so a stuck read cannot hang the test; a cleanup failure never masks the
		// primary check error.
		releaseSecond()
		try {
			// withTimeout clears its own timer on both settle and reject, so a rejecting run
			// cannot leak the fallback timer (a bare Promise.race + clearTimeout would skip the
			// clear when run rejects, leaving the timer to hold the event loop).
			await withTimeout(run, 1000, 'the streaming run to settle after the second read is released')
		} catch (cleanupErr) {
			if (check === null) check = { error: cleanupErr }
		}
	}
	if (check !== null) throw check.error // a check failure wins over a cleanup hang

	const rows = events.filter((e): e is RowEvent => e.kind === 'row')
	assert.deepEqual(rows.map((e) => e.row), [{ A: 1 }, { A: 2 }, { A: 3 }])
	assert.ok(chunks.length >= 3, 'the set must be fetched in more than one bounded chunk')
	// Every getRows must be bounded: a positive integer no larger than the adapter's
	// ORA_READ_CHUNK (100). A raw `n > 0` would also accept Infinity or a whole-set fetch.
	assert.ok(chunks.every((n) => Number.isInteger(n) && n > 0 && n <= 100), 'every getRows must be a bounded positive integer, never unbounded')
	assert.equal(closed, 1)
	assert.equal(events[events.length - 1]!.kind, 'finish')
	assert.equal(events.filter((e) => e.kind === 'finish').length, 1, 'exactly one finish')
	assert.equal((events.find((e) => e.kind === 'finish') as FinishEvent).error, undefined, 'the finish must carry no error')
})


// review finding #6: the DML/PL-SQL path used to auto-commit inside execute(), so a read
// that hung or failed after the commit left the caller with a retriable query/timeout
// error while the changes were already durable - a retry applied them twice. The block now
// runs without autoCommit and commits explicitly only after every result set is read.
test('ora: DML commits only after its result sets are read', async (t) => {
	let committed = 0
	const order: string[] = []
	let executeOpts: { autoCommit?: boolean } = {}
	const fakeConn = {
		break: () => Promise.resolve(),
		close: () => Promise.resolve(),
		queryStream: () => { throw new Error('not a row query') },
		execute: async (_sql: string, _binds: unknown, opts: { autoCommit?: boolean }) => {
			executeOpts = opts
			return {
				rowsAffected: undefined,
				implicitResults: [
					{
						metaData: [{ name: 'A', dbTypeName: 'NUMBER' }],
						getRows: (() => {
							let n = 0
							return async () => {
								if (n++ === 0) { order.push('rows'); return [{ A: 1 }] }
								order.push('eof') // the final read that returns [] — commit must follow it
								return []
							}
						})(),
						close: async () => {},
					},
				],
			}
		},
		commit: () => { order.push('commit'); committed += 1; return Promise.resolve() },
	}
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} }))

	const adapter = new OraAdapter({ kind: 'ora', host: 'h', port: 1521, service: 's', user: 'u', password: 'p' } as TConnOra)
	const events: TDbStreamEvent[] = []
	await adapter.execStream('BEGIN NULL; END;', [], (e) => events.push(e))

	assert.equal(executeOpts.autoCommit, false, 'the DML block must run with autoCommit explicitly false, not inherit the driver default')
	assert.deepEqual(order, ['rows', 'eof', 'commit'], 'commit must come only after the final read that returns [], not after the first non-empty portion')
	assert.equal(committed, 1, 'the block must be committed exactly once, after the read')
	const last = events[events.length - 1]!
	assert.equal(last.kind, 'finish')
	assert.equal((last as FinishEvent).error, undefined, 'a clean read+commit must finish without an error')
})

test('ora: a failed result read leaves the block uncommitted (retry-safe)', async (t) => {
	let committed = 0
	let closed = 0
	let dropped = 0
	let closeAttempts = 0
	// The failed cursor's close() is gated so its COMPLETION stays distinguishable from
	// its invocation: the barrier keeps the returned promise pending until released, and
	// cursorClosed increments only on completion. The connection's close() must not run
	// before the cursor's close() COMPLETES - a release over a still-closing cursor would
	// return a session with a dangling cursor to the pool (the old sync-increment mock let
	// a fire-and-forget cursor.close() slip past this check).
	let cursorCloseStarted = false
	let cursorClosed = 0
	let releaseCursorClose!: () => void
	const cursorCloseGate = new Promise<void>((resolve) => { releaseCursorClose = resolve })
	const fakeConn = {
		break: () => Promise.resolve(),
		close: (opts?: { drop?: boolean }) => {
			closeAttempts += 1
			if (opts?.drop) { dropped += 1; return Promise.resolve() }
			if (cursorClosed === 0) return Promise.reject(Object.assign(new Error('NJS-032: connection cannot be released'), { code: 'NJS-032' }))
			closed += 1
			return Promise.resolve()
		},
		queryStream: () => { throw new Error('not a row query') },
		execute: async () => ({
			rowsAffected: undefined,
			implicitResults: [
				{ metaData: [{ name: 'A', dbTypeName: 'NUMBER' }], getRows: async () => { throw new Error('read failed') }, close: () => { cursorCloseStarted = true; return cursorCloseGate.then(() => { cursorClosed += 1 }) } },
			],
		}),
		commit: () => { committed += 1; return Promise.resolve() },
	}
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} }))

	const adapter = new OraAdapter({ kind: 'ora', host: 'h', port: 1521, service: 's', user: 'u', password: 'p' } as TConnOra)
	const events: TDbStreamEvent[] = []
	const run = adapter.execStream('BEGIN NULL; END;', [], (e) => events.push(e))
	// Observe the launch immediately: a launch that rejects before the waits below must not
	// surface as an unhandledRejection, but the reason is recorded (not swallowed) so an
	// early rejection surfaces in the entry wait instead of the test timing out on a cursor
	// close that will never be reached.
	let runErr: { error: unknown } | null = null
	run.catch((err: unknown) => { runErr = { error: err } })

	// The adapter must reach the leftover-cursor close and invoke cursor.close() (gated),
	// but must NOT release the connection before the cursor close COMPLETES.
	// A failed check must still open the cursor-close barrier and await the run (bounded),
	// preserving the original error, so the pending cursor close cannot stay parked past the
	// mock restoration. The entry wait lives inside the protected block: if the cursor close
	// is never reached, the barrier still opens and the launched run is still awaited.
	let check: { error: unknown } | null = null
	try {
		await waitUntil(() => cursorCloseStarted || runErr !== null, 5000, 'the failed cursor close to be reached')
		if (runErr !== null) throwBoxedError(runErr)
		await flushMicrotasks()
		assert.equal(closeAttempts, 0, 'close() must not even be attempted before the cursor close completes')
		assert.equal(cursorClosed, 0, 'the cursor close must still be pending (the barrier is not open)')
	} catch (err) {
		check = { error: err }
	} finally {
		try {
			releaseCursorClose()
			await withTimeout(run, 5000, 'the read to settle and the connection to release')
		} catch (cleanupErr) {
			if (check === null) check = { error: cleanupErr }
		}
	}
	if (check !== null) throw check.error

	assert.equal(committed, 0, 'a failed read must not commit - a retry is safe')
	assert.equal(cursorClosed, 1, 'the failed cursor must be closed exactly once, before the connection is released (the close() mock enforces the order)')
	assert.equal(closed, 1, 'the connection must be released exactly once, rolled back on return to the pool')
	assert.equal(dropped, 0, 'a plain read failure must not drop the session')
	const finish = events[events.length - 1] as FinishEvent
	assert.equal(finish.kind, 'finish')
	assert.equal(finish.error?.kind, 'query', 'the read failure must surface as a retriable query error')
})

test('ora: a cursor close that refuses drops the connection and preserves the read error', async (t) => {
	let committed = 0
	let closed = 0
	let dropped = 0
	const fakeConn = {
		break: () => Promise.resolve(),
		close: (opts?: { drop?: boolean }) => {
			if (opts?.drop) { dropped += 1; return Promise.resolve() }
			closed += 1
			return Promise.resolve()
		},
		queryStream: () => { throw new Error('not a row query') },
		execute: async () => ({
			rowsAffected: undefined,
			implicitResults: [
				{ metaData: [{ name: 'A', dbTypeName: 'NUMBER' }], getRows: async () => { throw new Error('read failed') }, close: () => Promise.reject(new Error('close refused')) },
			],
		}),
		commit: () => { committed += 1; return Promise.resolve() },
	}
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} }))

	const adapter = new OraAdapter({ kind: 'ora', host: 'h', port: 1521, service: 's', user: 'u', password: 'p' } as TConnOra)
	const events: TDbStreamEvent[] = []
	await adapter.execStream('BEGIN NULL; END;', [], (e) => events.push(e))

	assert.equal(committed, 0, 'a failed read must not commit')
	assert.equal(closed, 0, 'a refused cursor close must not return the connection to the pool')
	assert.equal(dropped, 1, 'a refused cursor close must drop the session')
	const finish = events[events.length - 1] as FinishEvent
	assert.equal(finish.kind, 'finish')
	assert.equal(finish.error?.kind, 'query', 'the read failure must surface as a retriable query error')
	assert.equal(finish.error?.message, 'read failed', 'the original read error must be preserved, not masked by the close refusal')
})

test('ora: a failed commit reports a tx error, not a retriable query error', async (t) => {
	const fakeConn = {
		break: () => Promise.resolve(),
		close: () => Promise.resolve(),
		queryStream: () => { throw new Error('not a row query') },
		execute: async () => ({ resultSet: undefined, rowsAffected: 1, implicitResults: undefined, outBinds: undefined }),
		commit: () => Promise.reject(new Error('commit lost the network')),
	}
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} }))

	const adapter = new OraAdapter({ kind: 'ora', host: 'h', port: 1521, service: 's', user: 'u', password: 'p' } as TConnOra)
	const events: TDbStreamEvent[] = []
	await adapter.execStream('UPDATE t SET x = 1', [], (e) => events.push(e))

	const finish = events[events.length - 1] as FinishEvent
	assert.equal(finish.kind, 'finish')
	assert.equal(finish.error?.kind, 'tx', 'a commit failure must be non-retriable (tx), not query')
})


test('ora: an abort from a consumer callback must not commit the block nor break()', async (t) => {
	for (const abortOn of ['row', 'emptySchema', 'cursorSchema', 'rowsAffected'] as const) {
		await t.test(abortOn, async (st) => {
			let committed = 0
			let broken = 0
			const controller = new AbortController()
			const fakeConn = {
				break: () => { broken += 1; return Promise.resolve() },
				close: () => Promise.resolve(),
				queryStream: () => { throw new Error('not a row query') },
				execute: async () => ({
					// rowsAffected as a number makes emitOwn() surface the block's empty schema
					// and count, so the rowsAffected abort point actually fires for this block.
					rowsAffected: 2,
					implicitResults: [
						{ metaData: [{ name: 'A', dbTypeName: 'NUMBER' }], getRows: (() => { let n = 0; return async () => (n++ === 0 ? [{ A: 1 }] : []) })(), close: async () => {} },
					],
				}),
				commit: () => { committed += 1; return Promise.resolve() },
			}
			st.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} }))

			const adapter = new OraAdapter({ kind: 'ora', host: 'h', port: 1521, service: 's', user: 'u', password: 'p' } as TConnOra)
			const events: TDbStreamEvent[] = []
			await adapter.execStream('BEGIN NULL; END;', [], (e) => {
				events.push(e)
				// Finding scan-0009 #60: rowsAffected:2 makes emitOwn surface the block's OWN
				// empty schema before the implicit cursor's non-empty schema, so a bare "abort
				// on the first schema" only ever exercised the block-schema path. The
				// cursor-schema abort — the one a regression could turn into break()/commit —
				// is a distinct case and must be exercised separately.
				if (e.kind === 'schema') {
					if (abortOn === 'emptySchema' && (e as SchemaEvent).schema.length === 0) controller.abort()
					if (abortOn === 'cursorSchema' && (e as SchemaEvent).schema.length > 0) controller.abort()
				} else if (e.kind === abortOn) {
					controller.abort()
				}
			}, controller.signal)

			assert.equal(committed, 0, `an abort from ${abortOn} must not commit the block`)
			assert.equal(broken, 0, `an abort from ${abortOn} must not break() the idle session`)
			const finish = events[events.length - 1] as FinishEvent
			assert.equal(finish.kind, 'finish')
			assert.equal(finish.error?.kind, 'aborted', 'the abort must be reported, not the commit outcome')
		})
	}
})


// scan-0002 #5(b): an external abort that lands while the adapter is inside COMMIT has an
// ambiguous outcome - the server may already have applied the changes. The facade remaps
// it to COMMIT_ABORTED (not a plain ABORTED) so a retry loop keys on the code.
test('ora facade: an abort during COMMIT reports COMMIT_ABORTED', { timeout: 5000 }, async (t) => {
	let signalCommit!: () => void
	const commitSignal = new Promise<void>((resolve) => { signalCommit = resolve })
	let releaseCommit!: () => void
	const commitGate = new Promise<void>((resolve) => { releaseCommit = resolve })
	const fakeConn = {
		break: () => Promise.resolve(),
		close: () => Promise.resolve(),
		queryStream: () => { throw new Error('not a row query') },
		execute: async () => ({ resultSet: undefined, rowsAffected: 1, implicitResults: undefined, outBinds: undefined }),
		commit: () => { signalCommit(); return commitGate },
	}
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} }))
	t.mock.method(DbConnection.prototype as any, '_ensureLiveness', async () => {})

	const db = new DbConnection({ kind: 'ora', host: 'h', port: 1521, service: 's', user: 'u', password: 'p' } as TConnOra)
	const controller = new AbortController()
	const events: TDbStreamEvent[] = []
	const p = db.execStream('UPDATE t SET x = 1', [], (e) => events.push(e), { signal: controller.signal })
	// A rejection handler goes on immediately: a launch that rejects before the waits below
	// must not surface as an unhandledRejection while the test waits for COMMIT to start.
	p.catch(() => {})
	let check: { error: unknown } | null = null
	try {
		// Wait (bounded) for commit() to actually start, signalled by the mock — not a poll
		// that would spin forever if the adapter never reaches COMMIT. The stream is raced
		// too: if it settles (or rejects) before COMMIT starts, that failure surfaces here
		// instead of the barrier timing out.
		let timer!: ReturnType<typeof setTimeout>
		const deadline = new Promise<false>((resolve) => { timer = setTimeout(() => resolve(false), 1000) })
		let started: boolean
		try {
			started = await Promise.race([commitSignal.then(() => true as const), p.then(() => false as const), deadline])
		} finally {
			clearTimeout(timer)
		}
		assert.equal(started, true, 'the adapter must reach COMMIT before the abort fires')
		controller.abort()
		// Finding scan-0009 #61: wait for the terminal finish with an independent deadline
		// BEFORE opening the COMMIT barrier. finishEarly must publish COMMIT_ABORTED while
		// the commit is still gated; a facade that defers the abort report until the commit
		// completes would leave the finish absent here and fail this bounded wait.
		await waitUntil(() => events.some((e) => e.kind === 'finish'), 2000, 'the abort to publish the finish while COMMIT is still gated')
	} catch (err) {
		check = { error: err }
	}
	// Open the COMMIT barrier unconditionally and await the stream separately and bounded,
	// even when the start check above failed: the stream must settle before the mocks are
	// restored, not be abandoned. A cleanup failure must not mask the original check error.
	try {
		releaseCommit()
		let finishTimer!: ReturnType<typeof setTimeout>
		const finishDeadline = new Promise<false>((resolve) => { finishTimer = setTimeout(() => resolve(false), 2000) })
		let settled: boolean
		try {
			settled = await Promise.race([p.then(() => true as const), finishDeadline])
		} finally {
			clearTimeout(finishTimer)
		}
		assert.equal(settled, true, 'the aborted stream must settle once the COMMIT barrier opens')
	} catch (cleanupErr) {
		if (check === null) check = { error: cleanupErr }
	} finally {
		try { await db.close() } catch (closeErr) { if (check === null) check = { error: closeErr } }
	}
	if (check !== null) throw check.error

	// Finding scan-0009 #61: exactly one finish, nothing after it, and only then the code —
	// an extra finish (e.g. one per teardown step, or one deferred past the commit) must not
	// slip through by virtue of the last event happening to carry the right code.
	const finishes = events.filter((e) => e.kind === 'finish')
	assert.equal(finishes.length, 1, 'exactly one finish must be published, not one per teardown step')
	assert.equal(events[events.length - 1]!.kind, 'finish', 'no event may follow the finish')
	const finish = finishes[0] as FinishEvent
	assert.equal(finish.error?.code, 'COMMIT_ABORTED', 'an abort during COMMIT must be ambiguous, not a plain abort')
	assert.equal(finish.error?.kind, 'aborted', 'kind stays aborted for compatibility; the code is what a retry loop keys on')
})

// scan-0002 #5(b): the silence deadline firing while the adapter is inside COMMIT is also
// ambiguous - it becomes a non-retriable COMMIT_TIMEOUT, not a plain idle TIMEOUT.
test('ora facade: a silence deadline during COMMIT reports COMMIT_TIMEOUT', { timeout: 5000 }, async (t) => {
	let committed = false
	let releaseCommit!: () => void
	const commitGate = new Promise<void>((resolve) => { releaseCommit = resolve })
	const fakeConn = {
		break: () => Promise.resolve(),
		close: () => Promise.resolve(),
		queryStream: () => { throw new Error('not a row query') },
		execute: async () => ({ resultSet: undefined, rowsAffected: 1, implicitResults: undefined, outBinds: undefined }),
		commit: () => { committed = true; return commitGate },
	}
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} }))
	t.mock.method(DbConnection.prototype as any, '_ensureLiveness', async () => {})

	const db = new DbConnection({ kind: 'ora', host: 'h', port: 1521, service: 's', user: 'u', password: 'p' } as TConnOra)
	const events: TDbStreamEvent[] = []
	const p = db.execStream('UPDATE t SET x = 1', [], (e) => events.push(e), { idleTimeoutMs: 20 })
	let check: { error: unknown } | null = null
	try {
		// Bound the stream wait on an independent timer: a regression that parks the call on
		// the unopened COMMIT must not deadlock before the cleanup below opens the barrier.
		let timer!: ReturnType<typeof setTimeout>
		const deadline = new Promise<false>((resolve) => { timer = setTimeout(() => resolve(false), 2000) })
		let settled: boolean
		try {
			settled = await Promise.race([p.then(() => true as const), deadline])
		} finally {
			clearTimeout(timer)
		}
		assert.equal(settled, true, 'the stream must settle on the silence deadline, not hang on the unopened COMMIT')
	} catch (err) {
		check = { error: err }
	}
	// Open the barrier and await the stream's completion separately and bounded: the first
	// race above may have lost to the fallback timer, so the stream must still settle here
	// before the mocks are restored. A cleanup failure must not mask the original check error.
	try {
		releaseCommit() // always settle the hung commit so the adapter's run promise resolves
		let settleTimer!: ReturnType<typeof setTimeout>
		const settleDeadline = new Promise<false>((resolve) => { settleTimer = setTimeout(() => resolve(false), 2000) })
		let settled: boolean
		try {
			settled = await Promise.race([p.then(() => true as const), settleDeadline])
		} finally {
			clearTimeout(settleTimer)
		}
		assert.equal(settled, true, 'the stream must settle once the COMMIT barrier opens')
	} catch (cleanupErr) {
		if (check === null) check = { error: cleanupErr }
	} finally {
		try { await db.close() } catch (closeErr) { if (check === null) check = { error: closeErr } }
	}
	if (check !== null) throw check.error

	assert.equal(committed, true, 'the commit must have started before the deadline')
	// Finding scan-0009 #61: exactly one finish, nothing after it, and only then the code —
	// an extra finish (e.g. one per teardown step) must not slip through by virtue of the
	// last event happening to carry the right code.
	const finishes = events.filter((e) => e.kind === 'finish')
	assert.equal(finishes.length, 1, 'exactly one finish must be published, not one per teardown step')
	assert.equal(events[events.length - 1]!.kind, 'finish', 'no event may follow the finish')
	const finish = finishes[0] as FinishEvent
	assert.equal(finish.error?.code, 'COMMIT_TIMEOUT', 'a deadline during COMMIT must be ambiguous')
	assert.equal(finish.error?.kind, 'tx', 'a commit timeout is non-retriable (tx)')
})

// review8 §3: outParams fired after the implicit result sets, so exec() attached them to
// the last implicit set instead of the block's own result, and the block's rowsAffected
// was dropped. The block's own result must be emitted before the sets.
test('ora: outParams come before implicit result sets and keep the block rowsAffected', async (t) => {
	const fakeConn = {
		break: () => Promise.resolve(),
		close: () => Promise.resolve(),
		queryStream: () => { throw new Error('not a row query') },
		commit: () => Promise.resolve(),
		execute: async () => ({
			rowsAffected: 2,
			implicitResults: [
				{ metaData: [{ name: 'A', dbTypeName: 'NUMBER' }], getRows: (() => { let n = 0; return async () => (n++ === 0 ? [{ A: 1 }] : []) })(), close: async () => {} },
			],
			outBinds: { n: 42 },
		}),
	}
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} }))

	const adapter = new OraAdapter({ kind: 'ora', host: '127.0.0.1', port: 1521, service: 'x', user: 'u', password: 'p' } as TConnOra)
	const events: TDbStreamEvent[] = []
	await adapter.execStream('BEGIN UPDATE t SET x = 1; :n := 42; RETURN_RESULT; END;', [{ name: 'n', direction: 'out', type: 'NUMBER' }], (e) => events.push(e))

	const outParamsEvent = events.find((e): e is { kind: 'outParams'; params: Record<string, unknown> } => e.kind === 'outParams')
	const rowsAffectedEvent = events.find((e): e is { kind: 'rowsAffected'; count: number } => e.kind === 'rowsAffected')
	const emptySchemaIdx = events.findIndex((e) => e.kind === 'schema' && e.schema.length === 0)
	const implicitSchemaIdx = events.findIndex((e) => e.kind === 'schema' && e.schema.length > 0)
	assert.ok(outParamsEvent, 'outParams must be emitted')
	assert.deepEqual(outParamsEvent.params, { n: 42 }, 'the out param value must surface as-is')
	assert.ok(rowsAffectedEvent, 'rowsAffected must be emitted')
	assert.equal(rowsAffectedEvent.count, 2, 'the block rowsAffected value must be kept, not dropped')
	assert.ok(emptySchemaIdx >= 0, 'the block empty schema must be emitted')
	assert.ok(implicitSchemaIdx >= 0, 'the implicit schema must be emitted')
	assert.ok(emptySchemaIdx < events.indexOf(outParamsEvent), 'the block empty schema must precede outParams')
	assert.ok(emptySchemaIdx < events.indexOf(rowsAffectedEvent), 'the block empty schema must precede rowsAffected')
	assert.ok(implicitSchemaIdx > events.indexOf(outParamsEvent), 'outParams must precede the implicit set')
	assert.ok(implicitSchemaIdx > events.indexOf(rowsAffectedEvent), 'rowsAffected must precede the implicit set')
	assert.equal(events.filter((e) => e.kind === 'rowsAffected').length, 1, 'the block rowsAffected is kept, not dropped')
	assert.equal(events.filter((e) => e.kind === 'schema' && e.schema.length === 0).length, 1, 'one empty-schema block result')
	const finishes = events.filter((e): e is FinishEvent => e.kind === 'finish')
	assert.equal(finishes.length, 1, 'exactly one finish')
	assert.equal(finishes[0]!.error, undefined, 'the finish must carry no error')
})

// review3 §2.8: live - a PL/SQL block that returns several implicit result sets must
// surface each as its own result, with its own schema, instead of silently dropping them.
test('ora: DBMS_SQL.RETURN_RESULT surfaces every implicit result set', { skip }, async () => {
	const db = new DbConnection(conn!)
	try {
		const r = await db.exec(
			"DECLARE c1 SYS_REFCURSOR; c2 SYS_REFCURSOR; BEGIN OPEN c1 FOR SELECT 1 AS a, 'x' AS b FROM dual; DBMS_SQL.RETURN_RESULT(c1); OPEN c2 FOR SELECT 2 AS c FROM dual; DBMS_SQL.RETURN_RESULT(c2); END;",
			[],
		)
		assert.equal(r.ok, true, r.ok ? '' : r.error.message)
		if (!r.ok) return
		assert.equal(r.result.length, 2)
		assert.equal(r.result[0]!.rows.length, 1)
		assert.equal(r.result[1]!.rows.length, 1)
		assert.deepEqual(Object.values(r.result[0]!.rows[0] as Record<string, unknown>), [1, 'x'])
		assert.deepEqual(Object.values(r.result[1]!.rows[0] as Record<string, unknown>), [2])
		assert.equal(r.result[0]!.schema.length, 2)
		assert.equal(r.result[1]!.schema.length, 1)
	} finally {
		await db.close()
	}
})

// review3 2.8 + TDbTxResult: the transaction exec surfaces Oracle implicit results as
// TDbTxResult.implicitResults, and closes every ResultSet it reads.
test('ora: execTxDynamic exec returns implicit results and closes ResultSets', async (t) => {
	let closed = 0
	const fakeConn = {
		break: () => Promise.resolve(),
		close: () => Promise.resolve(),
		rollback: () => Promise.resolve(),
		commit: () => Promise.resolve(),
		execute: async () => ({
			resultSet: undefined,
			rowsAffected: undefined,
			implicitResults: [
				{ metaData: [{ name: 'A', dbTypeName: 'NUMBER' }], getRows: (() => { let n = 0; return async () => (n++ === 0 ? [{ A: 7 }] : []) })(), close: async () => { closed += 1 } },
			],
		}),
	}
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} }))

	const adapter = new OraAdapter({ kind: 'ora', host: 'h', port: 1521, service: 's', user: 'u', password: 'p' } as TConnOra)
	let got: TDbTxResult | undefined
	const r = await adapter.execTxDynamic(async (exec) => {
		got = await exec('BEGIN NULL; END;', [])
	})

	assert.equal(r.ok, true, r.ok ? '' : r.error.message)
	assert.ok(got)
	assert.equal(got!.implicitResults!.length, 1)
	assert.equal(got!.implicitResults![0]!.schema[0]!.name, 'A')
	assert.deepEqual(got!.implicitResults![0]!.rows, [{ A: 7 }])
	assert.equal(closed, 1, 'the implicit ResultSet must be closed')
})

// resultSet:true (needed for implicit results) moves a SELECT's rows onto res.resultSet;
// the transaction exec must still return them in `rows` and close the ResultSet.
test('ora: execTxDynamic exec reads a SELECT from res.resultSet', async (t) => {
	let closed = 0
	const fakeConn = {
		break: () => Promise.resolve(),
		close: () => Promise.resolve(),
		rollback: () => Promise.resolve(),
		commit: () => Promise.resolve(),
		execute: async () => ({
			resultSet: { metaData: [{ name: 'V', dbTypeName: 'VARCHAR2' }], getRows: (() => { let n = 0; return async () => (n++ === 0 ? [{ V: 'world' }] : []) })(), close: async () => { closed += 1 } },
			rowsAffected: undefined,
			implicitResults: undefined,
		}),
	}
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} }))

	const adapter = new OraAdapter({ kind: 'ora', host: 'h', port: 1521, service: 's', user: 'u', password: 'p' } as TConnOra)
	let got: TDbTxResult | undefined
	const r = await adapter.execTxDynamic(async (exec) => {
		got = await exec('SELECT :v AS v FROM dual', [{ name: 'v', value: 'world' }])
	})

	assert.equal(r.ok, true, r.ok ? '' : r.error.message)
	assert.ok(got)
	assert.deepEqual(got!.rows, [{ V: 'world' }])
	assert.equal(got!.implicitResults, undefined)
	assert.equal(closed, 1, 'the SELECT ResultSet must be closed')
})

// review3 2.8 + TDbTxResult: live - a PL/SQL block inside a transaction returns its
// implicit result sets on TDbTxResult.implicitResults.
test('ora: execTxDynamic surfaces PL/SQL implicit results', { skip }, async () => {
	const db = new DbConnection(conn!)
	try {
		const r = await db.execTxDynamic(async (exec) => {
			const res = await exec(
				"DECLARE c1 SYS_REFCURSOR; c2 SYS_REFCURSOR; BEGIN OPEN c1 FOR SELECT 1 AS a, 'x' AS b FROM dual; DBMS_SQL.RETURN_RESULT(c1); OPEN c2 FOR SELECT 2 AS c FROM dual; DBMS_SQL.RETURN_RESULT(c2); END;",
				[],
			)
			assert.equal(res.implicitResults!.length, 2)
			assert.deepEqual(Object.values(res.implicitResults![0]!.rows[0] as Record<string, unknown>), [1, 'x'])
			assert.deepEqual(Object.values(res.implicitResults![1]!.rows[0] as Record<string, unknown>), [2])
		})
		assert.equal(r.ok, true, r.ok ? '' : r.error.message)
	} finally {
		await db.close()
	}
})

// review12 §2.1: on the DML/PL-SQL path a mid-fetch abort used to return from the
// execute handler before closing res.resultSet, leaking the unread cursor (a SELECT
// misrouted to execute() leaves its rows on res.resultSet). The abort branch must still
// close it, exactly like the normal path does.
test('ora: an abort while fetching the misjudged-SELECT resultSet still closes it', async (t) => {
	let resultSetClosed = 0
	let resolveRows: ((rows: unknown[]) => void) | undefined
	let getRowsStarted = false
	const fakeConn = {
		break: () => Promise.resolve(),
		close: () => Promise.resolve(),
		queryStream: () => { throw new Error('not a row query') },
		commit: () => Promise.resolve(),
		execute: async () => ({
			resultSet: {
				metaData: [{ name: 'A', dbTypeName: 'NUMBER' }],
				// The entry is signalled from the mock itself, not inferred from a tick count:
				// only once getRows() actually runs is resolveRows assigned and safe to call.
				getRows: () => new Promise<unknown[]>((resolve) => { getRowsStarted = true; resolveRows = resolve }),
				close: async () => { resultSetClosed += 1 },
			},
			rowsAffected: undefined,
			implicitResults: undefined,
			outBinds: undefined,
		}),
	}
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} }))

	const adapter = new OraAdapter({ kind: 'ora', host: 'h', port: 1521, service: 's', user: 'u', password: 'p' } as TConnOra)
	const controller = new AbortController()
	const events: TDbStreamEvent[] = []
	const run = adapter.execStream('UPDATE t SET x = 1', [], (e) => events.push(e), controller.signal)
	// Observe the launch immediately: a launch that rejects before the waits below must not
	// surface as an unhandledRejection, but the reason is recorded (not swallowed) so an
	// early rejection surfaces in the entry wait instead of the test timing out on a getRows
	// that will never be reached.
	let runErr: { error: unknown } | null = null
	run.catch((err: unknown) => { runErr = { error: err } })

	// A failed wait or check must still release the pending getRows and await the run
	// (bounded), so the blocked fetch cannot park while node:test restores its mocks. The
	// entry wait lives inside the protected block; the original error is preserved.
	let check: { error: unknown } | null = null
	try {
		await waitUntil(() => getRowsStarted || runErr !== null, 5000, 'the misjudged-SELECT resultSet fetch to reach getRows')
		if (runErr !== null) throwBoxedError(runErr)
		controller.abort(new Error('cancelled')) // done = true, finish(aborted)
	} catch (err) {
		check = { error: err }
	} finally {
		try {
			resolveRows?.([]) // getRows completes -> the aborted branch closes resultSet
			await withTimeout(run, 5000, 'the aborted stream to settle')
			await new Promise((resolve) => setImmediate(resolve)) // flush the execute handler's close
		} catch (cleanupErr) {
			if (check === null) check = { error: cleanupErr }
		}
	}
	if (check !== null) throw check.error

	assert.equal(resultSetClosed, 1, 'the unread resultSet must be closed on the abort path')
	const finish = events.find((e): e is FinishEvent => e.kind === 'finish')
	assert.ok(finish, 'the abort must publish a terminal finish')
	assert.equal(finish?.error?.kind, 'aborted', 'the finish must be an abort, not a read error')
})

// review12 §2.1 (follow-up): the test above blocks on getRows() while execute() has
// already resolved. An abort that lands while execute() ITSELF is still in flight must
// also close the cursor that arrives after the terminal finish, without emitting another
// event - the post-finish finally is what closes it, so nothing may be delivered after
// 'finish'.
test('ora: an abort while execute() is in flight still closes a late-arriving resultSet', async (t) => {
	let resultSetClosed = 0
	let resolveExecute!: (res: unknown) => void
	const fakeConn = {
		break: () => Promise.resolve(),
		close: () => Promise.resolve(),
		queryStream: () => { throw new Error('not a row query') },
		commit: () => Promise.resolve(),
		execute: () => new Promise((resolve) => { resolveExecute = resolve }),
	}
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} }))

	const adapter = new OraAdapter({ kind: 'ora', host: 'h', port: 1521, service: 's', user: 'u', password: 'p' } as TConnOra)
	const controller = new AbortController()
	const events: TDbStreamEvent[] = []
	const run = adapter.execStream('UPDATE t SET x = 1', [], (e) => events.push(e), controller.signal)
	// Observe the launch immediately: an early rejection before execute() starts must not
	// surface as an unhandledRejection; the entry check surfaces it instead of a missing-finish
	// assertion (or a TypeError from an unassigned resolveExecute) masking the real cause.
	let runErr: { error: unknown } | null = null
	run.catch((err: unknown) => { runErr = { error: err } })

	await new Promise((resolve) => setImmediate(resolve)) // execute() started, still in flight
	controller.abort(new Error('cancelled'))              // done = true, finish(aborted)
	await new Promise((resolve) => setImmediate(resolve)) // flush the finish event

	// Snapshot BEFORE the late resultSet arrives: nothing may be emitted after the terminal
	// finish. A failed check must still settle the in-flight execute() and await the run
	// (bounded), preserving the original error, so the post-finish close cannot stay parked.
	const eventsBefore = events.slice()
	let check: { error: unknown } | null = null
	try {
		if (runErr !== null) throwBoxedError(runErr)
		const finish = events.find((e): e is FinishEvent => e.kind === 'finish')
		assert.ok(finish, 'the abort must publish a terminal finish')
		assert.equal(finish.error?.kind, 'aborted', 'the finish must be kind aborted')
		assert.equal(events.filter((e) => e.kind === 'finish').length, 1, 'exactly one finish')
	} catch (err) {
		check = { error: err }
	} finally {
		try {
			resolveExecute?.({
				resultSet: { metaData: [{ name: 'A', dbTypeName: 'NUMBER' }], getRows: async () => [{ A: 1 }], close: async () => { resultSetClosed += 1 } },
				rowsAffected: undefined,
				implicitResults: undefined,
				outBinds: undefined,
			})
			await withTimeout(run, 5000, 'the late-arriving resultSet to be closed by the post-finish finally')
		} catch (cleanupErr) {
			if (check === null) check = { error: cleanupErr }
		}
	}
	if (check !== null) throw check.error
	await new Promise((resolve) => setImmediate(resolve)) // flush the post-finish finally

	assert.equal(resultSetClosed, 1, 'the late-arriving resultSet must be closed by the post-finish finally')
	assert.deepEqual(events, eventsBefore, 'no event may be emitted after the terminal finish')
})

// review12 §2.2: DbConnection contains a finish-callback throw, but a direct IDbAdapter
// consumer has no outer layer - the adapter's own finish() must swallow it so resolve()
// still runs (otherwise execStream hangs forever).
test('ora: a throw from the finish callback on a direct adapter still resolves', { timeout: 2000 }, async (t) => {
	const fakeConn = {
		break: () => Promise.resolve(),
		close: () => Promise.resolve(),
		queryStream: () => { throw new Error('not a row query') },
		commit: () => Promise.resolve(),
		execute: async () => ({ resultSet: undefined, rowsAffected: 1, implicitResults: undefined, outBinds: undefined }),
	}
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} }))

	const adapter = new OraAdapter({ kind: 'ora', host: 'h', port: 1521, service: 's', user: 'u', password: 'p' } as TConnOra)
	let finishes = 0
	await adapter.execStream('UPDATE t SET x = 1', [], (event) => {
		if (event.kind === 'finish') { finishes += 1; throw new Error('finish boom') }
	})
	// Reaching here is the assertion: the throw must not reject execStream nor skip the
	// adapter's resolve() (which would hang the call forever).
	assert.equal(finishes, 1, 'the finish callback must run exactly once; its throw must not hang the adapter')
})

// review14 2.2: each bounded wait for a pre-close settle (the stream 'close', then
// close() itself) arms a 1s fallback timer that must be cleared once its race is over,
// otherwise it holds the event loop and delays short-lived scripts/tests by ~1s.
// review finding #21: the old check (≥1 armed / all cleared) passed even if ONE of the
// two close-waits lost its own deadline. Hold the connection close() so the second
// close-wait's timer stays observable in the armed-but-not-cleared state, and assert
// exactly two timers — one per phase — each armed and cleared by identity.
test('ora: execStream arms and clears a close-wait fallback timer on each phase', async (t) => {
	const stream = new EventEmitter()
	// Hold the connection close() so the second close-wait (around close()) stays pending
	// and its fallback timer is observable in the armed-but-not-cleared state; the stream
	// 'close' settles the first close-wait (around streamClosed) on its own.
	let releaseConnClose!: () => void
	const connCloseGate = new Promise<void>((resolve) => { releaseConnClose = resolve })
	let connCloseStarted = false
	const fakeConn = {
		break: () => Promise.resolve(),
		close: () => { connCloseStarted = true; return connCloseGate },
		queryStream: () => {
			// Fire the stream events on the next tick, after the adapter has attached
			// its listeners synchronously right below queryStream().
			setImmediate(() => {
				stream.emit('metadata', [])
				stream.emit('data', { A: 1 })
				stream.emit('close')
			})
			return stream
		},
		execute: () => { throw new Error('must not be reached') },
	}
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} }))

	// Track the exact handles, not just counts: a wrong clear would still increment the
	// counter, but only clearing every armed handle (by identity) proves no fallback timer
	// is left to hold the event loop.
	const armed: unknown[] = []
	const cleared: unknown[] = []
	// Save the real timers before the mocks replace them: the fallback timers below never
	// fire their handlers (the mock only records the handle), so waiting on them would
	// hang; the bounded waits here run on the REAL timer, cleared with the REAL clearTimeout
	// so the mocked `cleared` log keeps seeing only the adapter's own fallback handles.
	const realSetTimeout = globalThis.setTimeout
	const realClearTimeout = globalThis.clearTimeout
	t.mock.method(globalThis, 'setTimeout', (fn: () => void) => { const handle = { fn }; armed.push(handle); return handle })
	t.mock.method(globalThis, 'clearTimeout', (handle?: unknown) => { cleared.push(handle) })

	const adapter = new OraAdapter({ kind: 'ora', host: 'h', port: 1521, service: 's', user: 'u', password: 'p' } as TConnOra)
	const run = adapter.execStream('SELECT 1 FROM dual', [], () => {})
	// Observe the launch immediately: a launch that rejects before the waits below must not
	// surface as an unhandledRejection, but the reason is recorded (not swallowed) so an
	// early rejection surfaces in the entry wait instead of the test timing out on a gated
	// close() that will never be reached.
	let runErr: { error: unknown } | null = null
	run.catch((err: unknown) => { runErr = { error: err } })

	// A failed check must still open the gated connection close() and await the stream on
	// the REAL timer (setTimeout is mocked, so a mocked-timer wait would never fire and hang
	// the test past the mock restoration), preserving the original error. The entry wait
	// lives inside the protected block: if the adapter never reaches the connection close(),
	// the barrier still opens and the launched stream is still awaited.
	let check: { error: unknown } | null = null
	try {
		// Wait (bounded, on the REAL timer — setTimeout is mocked) for the adapter to reach the
		// gated connection close(). A flag stops the poll after it settles, so a failed wait
		// cannot leak a self-rescheduling timer.
		await new Promise<void>((resolve, reject) => {
			let finished = false
			const deadline = realSetTimeout(() => { if (finished) return; finished = true; reject(new Error('timed out waiting for the connection close() to be reached')) }, 5000)
			const poll = (): void => {
				if (finished) return
				if (runErr !== null) { finished = true; realClearTimeout(deadline); reject(runErr.error); return }
				if (connCloseStarted) { finished = true; realClearTimeout(deadline); resolve(); return }
				realSetTimeout(poll, 1)
			}
			poll()
		})
		assert.equal(armed.length, 2, 'exactly two close-wait fallback timers must be armed, one per boundedWait (stream close, connection close)')
		assert.equal(cleared.length, 1, 'the stream-close timer must already be cleared once the stream closed')
	} catch (err) {
		check = { error: err }
	} finally {
		try {
			releaseConnClose()
			await new Promise<void>((resolve, reject) => {
				let finished = false
				const deadline = realSetTimeout(() => { if (finished) return; finished = true; reject(new Error('timed out waiting for the stream to settle')) }, 5000)
				run.then(
					() => { if (finished) return; finished = true; realClearTimeout(deadline); resolve() },
					(err: unknown) => { if (finished) return; finished = true; realClearTimeout(deadline); reject(err) },
				)
			})
		} catch (cleanupErr) {
			if (check === null) check = { error: cleanupErr }
		}
	}
	if (check !== null) throw check.error

	assert.equal(armed.length, 2, 'no extra timers may be armed after the connection close settles')
	assert.equal(cleared.length, 2, 'each close-wait timer must be cleared exactly once')
	for (const handle of armed) assert.ok(cleared.includes(handle), 'every armed timer must be cleared, not a substitute')
})

// review15 2.2: an abort that lands between statements (or while the callback does
// non-DB work) has nothing in flight to interrupt. break() on an idle connection
// leaves the session cancelled so its next statement answers ORA-01013; the teardown
// must skip break() and just release the connection.
test('ora: an abort between statements releases without break() on an idle connection', async (t) => {
	let broken = 0
	let closed = 0
	const executedSql: string[] = []
	const fakeConn = {
		break: () => { broken += 1; return Promise.resolve() },
		close: () => { closed += 1; return Promise.resolve() },
		rollback: () => Promise.resolve(),
		commit: () => Promise.resolve(),
		execute: async (sql: string) => { executedSql.push(sql); return { resultSet: undefined, rowsAffected: 0, implicitResults: undefined, outBinds: undefined } },
	}
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} }))

	const adapter = new OraAdapter({ kind: 'ora', host: '127.0.0.1', port: 1521, service: 'x', user: 'u', password: 'p' } as TConnOra)
	const controller = new AbortController()
	const r = await adapter.execTxDynamic(async (exec) => {
		await exec('SELECT 1 FROM dual', [])  // completes; the connection is now idle
		controller.abort(new Error('cancel')) // abort while idle, between statements
		await exec('SELECT 2 FROM dual', [])  // rejects: the signal is already aborted
	}, undefined, controller.signal)

	assert.equal(r.ok, false)
	if (!r.ok) assert.equal(r.error.kind, 'aborted')
	assert.equal(broken, 0, 'break() must not poison an idle connection')
	assert.deepEqual(executedSql, ['SELECT 1 FROM dual'], 'the second SELECT must never reach the driver after the abort')
	assert.equal(closed, 1)
})

// review15 2.3: on the DML/PL-SQL path an abort during readImplicitResults (getRows in
// flight) used to close() the connection before the fetch settled, answering NJS-032 and
// dropping it out of the pool. The finally must wait for the fetch (bounded) so the
// connection returns to the pool instead of being dropped.
test('ora: an abort while fetching implicit rows waits for the fetch before close()', async (t) => {
	let getRowsSettled = false
	let resolveRows!: (rows: unknown[]) => void
	let closed = 0
	let dropped = 0
	let closeAttempts = 0
	const fakeConn = {
		break: () => Promise.resolve(),
		close: (opts?: { drop?: boolean }) => {
			closeAttempts += 1
			if (opts?.drop) { dropped += 1; return Promise.resolve() }
			if (!getRowsSettled) return Promise.reject(Object.assign(new Error('NJS-032: connection cannot be released'), { code: 'NJS-032' }))
			closed += 1
			return Promise.resolve()
		},
		queryStream: () => { throw new Error('not a row query') },
		commit: () => Promise.resolve(),
		execute: async () => ({
			resultSet: undefined,
			rowsAffected: 0,
			implicitResults: [
				{ metaData: [{ name: 'A', dbTypeName: 'NUMBER' }], getRows: () => new Promise<unknown[]>((resolve) => { resolveRows = () => { getRowsSettled = true; resolve([]) } }), close: async () => {} },
			],
			outBinds: undefined,
		}),
	}
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} }))

	const adapter = new OraAdapter({ kind: 'ora', host: 'h', port: 1521, service: 's', user: 'u', password: 'p' } as TConnOra)
	const controller = new AbortController()
	const events: string[] = []
	const run = adapter.execStream('UPDATE t SET x = 1', [], (e) => events.push(e.kind), controller.signal)
	// Observe the launch immediately: an early rejection before getRows() starts must not
	// surface as an unhandledRejection; the entry check surfaces it instead of a TypeError
	// from an unassigned resolveRows masking the real cause.
	let runErr: { error: unknown } | null = null
	run.catch((err: unknown) => { runErr = { error: err } })

	await new Promise((resolve) => setImmediate(resolve)) // execute() ran, readImplicitResults blocked on getRows
	controller.abort(new Error('cancelled'))              // done = true, finish(aborted)
	await new Promise((resolve) => setImmediate(resolve)) // finally reached the dmlDone wait

	// Before the fetch settles, close() must not have run (it would NJS-032 and drop). A
	// failed check must still settle the fetch and await the run, preserving the original
	// error, so the dmlDone wait cannot stay blocked past the mock restoration.
	let check: { error: unknown } | null = null
	try {
		if (runErr !== null) throwBoxedError(runErr)
		assert.equal(closeAttempts, 0, 'close() must not even be attempted before the fetch settles')
		assert.equal(closed, 0)
		assert.equal(dropped, 0)
	} catch (err) {
		check = { error: err }
	} finally {
		try {
			resolveRows?.([]) // the fetch settles; close() may now run
			await withTimeout(run, 5000, 'cancelled execStream to settle')
		} catch (cleanupErr) {
			if (check === null) check = { error: cleanupErr }
		}
	}
	if (check !== null) throw check.error
	await new Promise((resolve) => setImmediate(resolve)) // flush

	assert.equal(closed, 1, 'close must return the connection to the pool, not drop it')
	assert.equal(dropped, 0)
	assert.equal(events[events.length - 1], 'finish')
})

// review16 2.3: the tx close() path used to wait only for break() to land, not for the
// interrupted execute() itself to settle, so close() could race the still-running
// statement into NJS-032 and drop the connection out of the pool. release() must wait for
// the in-flight execute (bounded) before close(), the same race execStream guards via
// dmlDone.
test('ora: execTxDynamic close() waits for the in-flight execute before releasing (no NJS-032 drop)', async (t) => {
	// The barrier resolvers are optional: if the failure lands before break() or execute()
	// is ever invoked, the missing resolver must not prevent the other barrier from opening
	// during cleanup, so release() cannot stay parked on one of them past mock restoration.
	let breakResolve: (() => void) | undefined
	let executeReject: ((err: Error) => void) | undefined
	let executeSettled = false
	let closed = 0
	let dropped = 0
	let closeAttempts = 0
	const fakeConn = {
		break: () => new Promise<void>((resolve) => { breakResolve = resolve }),
		close: (opts?: { drop?: boolean }) => {
			closeAttempts += 1
			if (opts?.drop) { dropped += 1; return Promise.resolve() }
			// close() while the execute is still in flight answers NJS-032; the fix must
			// have waited for the execute to settle, so only the OLD code hits this path.
			if (!executeSettled) return Promise.reject(Object.assign(new Error('NJS-032: connection cannot be released'), { code: 'NJS-032' }))
			closed += 1
			return Promise.resolve()
		},
		execute: () => new Promise((_, reject) => { executeReject = (err) => { executeSettled = true; reject(err) } }),
		rollback: () => Promise.resolve(),
		commit: () => Promise.resolve(),
	}
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} }))

	const adapter = new OraAdapter({ kind: 'ora', host: '127.0.0.1', port: 1521, service: 'x', user: 'u', password: 'p' } as TConnOra)
	const p = adapter.execTxDynamic(async (exec) => {
		await exec('SELECT 1 FROM dual', [])
	}, 50)
	// Bound the result wait and keep every check inside one try: a failure at any point must
	// still open the break() barrier and settle the interrupted execute, then wait out the
	// teardown (bounded), preserving the original error, so the parked execute cannot stay
	// in flight past the mock restoration.
	let r!: Awaited<typeof p>
	let check: { error: unknown } | null = null
	try {
		r = await withTimeout(p, 5000, 'the transaction to settle on its deadline')
		assert.equal(r.ok, false)
		if (!r.ok) assert.equal(r.error.kind, 'timeout')

		await new Promise((resolve) => setImmediate(resolve)) // teardown ran, release() awaiting interrupt
		breakResolve?.()                                      // break() lands; the statement is still running
		await new Promise((resolve) => setImmediate(resolve))

		// On the OLD code release() would already have called close() here (NJS-032 -> drop);
		// the fix must still be waiting for the execute, so nothing is closed/dropped yet.
		assert.equal(closeAttempts, 0, 'close() must not even be attempted while the execute is in flight')
		assert.equal(closed, 0)
		assert.equal(dropped, 0)
	} catch (err) {
		check = { error: err }
	} finally {
		try {
			// Open both barriers independently: break() lets release() get past the interrupt
			// wait, then rejecting execute() settles the statement so release() can close. The
			// optional call means a barrier never reached (no resolver assigned) cannot block
			// the other from opening.
			breakResolve?.()
			executeReject?.(Object.assign(new Error('ORA-01013: user requested cancel of current operation'), { errorNum: 1013 }))
			await waitUntil(() => closeAttempts === 1, 5000, 'close() to be attempted once the execute settles')
		} catch (cleanupErr) {
			if (check === null) check = { error: cleanupErr }
		}
	}
	if (check !== null) throw check.error
	await new Promise((resolve) => setImmediate(resolve)) // release() proceeds once the execute settles

	assert.equal(closed, 1, 'close must return the connection to the pool, not drop it')
	assert.equal(dropped, 0)
})

// review16 2.4: the in-flight flag used to be a boolean reset by the first statement to
// settle, so with two overlapping statements an abort after the first settled saw the
// connection as idle and skipped break(), leaving the second statement running and the
// session cancelled for its next statement (ORA-01013). A counter keeps break() armed as
// long as ANY statement is still in flight.
test('ora: an abort still breaks() while a later statement is in flight (counter, not boolean)', async (t) => {
	let broken = 0
	const deferred: Array<{ resolve: (v: unknown) => void; reject: (e: Error) => void }> = []
	const fakeConn = {
		break: () => { broken += 1; return Promise.resolve() },
		close: () => Promise.resolve(),
		rollback: () => Promise.resolve(),
		commit: () => Promise.resolve(),
		execute: () => new Promise((resolve, reject) => { deferred.push({ resolve, reject }) }),
	}
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} }))

	const adapter = new OraAdapter({ kind: 'ora', host: '127.0.0.1', port: 1521, service: 'x', user: 'u', password: 'p' } as TConnOra)
	const controller = new AbortController()
	const r = await adapter.execTxDynamic(async (exec) => {
		const p1 = exec('SELECT 1 FROM dual', []) // deferred[0]
		const p2 = exec('SELECT 2 FROM dual', []) // deferred[1] — both in flight
		deferred[0]!.resolve({ resultSet: undefined, rowsAffected: 0, implicitResults: undefined, outBinds: undefined })
		await p1                                 // first settles; the second is still running
		controller.abort(new Error('cancel'))    // abort while p2 is still in flight
		deferred[1]!.reject(Object.assign(new Error('ORA-01013: user requested cancel of current operation'), { errorNum: 1013 }))
		await p2                                 // rejects (the break ended the statement)
	}, undefined, controller.signal)

	assert.equal(r.ok, false)
	if (!r.ok) assert.equal(r.error.kind, 'aborted')
	assert.equal(broken, 1, 'break() must still interrupt the second, still-running statement')
})

// review17 2.3 + scan-0007 #29: a callback that fire-and-forgets an exec() leaves a
// statement in flight when it returns. close() must not race it into NJS-032 (the Set
// makes close() wait for ALL of them), and the tx must not COMMIT over a statement the
// caller never observed — it fails with UNFINISHED_EXEC and rolls back instead.
test('ora: a fire-and-forget exec is forbidden — UNFINISHED_EXEC, no commit (Set)', async (t) => {
	const deferred: Array<{ resolve: (v: unknown) => void; reject: (e: Error) => void }> = []
	let pending = 0 // execute() calls not yet settled
	let closed = 0
	let dropped = 0
	let closeAttempts = 0
	let commitCalls = 0
	let rollbackCalls = 0
	const journal: string[] = [] // teardown order: abandoned exec settle -> rollback -> close
	const fakeConn = {
		break: () => Promise.resolve(),
		close: (opts?: { drop?: boolean }) => {
			closeAttempts += 1
			if (opts?.drop) { dropped += 1; return Promise.resolve() }
			// close() while ANY execute is still in flight answers NJS-032; the fix must
			// have waited for both, so only the OLD code (single latest-slot) hits this.
			if (pending > 0) return Promise.reject(Object.assign(new Error('NJS-032: connection cannot be released'), { code: 'NJS-032' }))
			journal.push('close')
			closed += 1
			return Promise.resolve()
		},
		rollback: () => { journal.push('rollback'); rollbackCalls += 1; return Promise.resolve() },
		commit: () => { commitCalls += 1; return Promise.resolve() },
		execute: () => {
			pending += 1
			return new Promise((resolve, reject) => {
				deferred.push({
					resolve: (v) => { pending -= 1; resolve(v) },
					reject: (e) => { pending -= 1; reject(e) },
				})
			})
		},
	}
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} }))

	const adapter = new OraAdapter({ kind: 'ora', host: '127.0.0.1', port: 1521, service: 'x', user: 'u', password: 'p' } as TConnOra)
	const run = adapter.execTxDynamic(async (exec) => {
		const p1 = exec('SELECT 1 FROM dual', []) // deferred[0] — fire-and-forget, stays in flight
		const p2 = exec('SELECT 2 FROM dual', []) // deferred[1] — awaited
		deferred[1]!.resolve({ resultSet: undefined, rowsAffected: 0, implicitResults: undefined, outBinds: undefined })
		await p2 // the latest settles; the earlier one is still running
	})
	// Observe the launch immediately: a rejection before the callback runs must not surface
	// as an unhandledRejection, and must fail the entry check instead of a TypeError from an
	// unreached deferred slot masking the real cause.
	let runErr: { error: unknown } | null = null
	run.catch((err: unknown) => { runErr = { error: err } })

	await new Promise((resolve) => setImmediate(resolve)) // cb returned; finally is waiting on the Set
	// close() must not have run yet: the earlier exec is still in flight (pending === 1). A
	// failed check must still settle the abandoned exec and await the run (bounded), so the
	// allSettled wait cannot stay blocked past the mock restoration.
	let r!: Awaited<typeof run>
	let check: { error: unknown } | null = null
	try {
		if (runErr !== null) throwBoxedError(runErr)
		assert.equal(closeAttempts, 0, 'close() must not even be attempted while an exec is still in flight')
		assert.equal(closed, 0)
		assert.equal(dropped, 0)
	} catch (err) {
		check = { error: err }
	} finally {
		try {
			// The abandoned exec settles here: the tx's allSettled wait unblocks, then it rolls
			// back, then the finally returns the connection. Record each step in one journal so
			// the order is asserted, not just the final counters.
			journal.push('execute')
			deferred[0]?.resolve({ resultSet: undefined, rowsAffected: 0, implicitResults: undefined, outBinds: undefined })
			r = await withTimeout(run, 5000, 'execTxDynamic to settle after the abandoned exec resolves')
		} catch (cleanupErr) {
			if (check === null) check = { error: cleanupErr }
		}
	}
	if (check !== null) throw check.error
	await new Promise((resolve) => setImmediate(resolve))

	// The abandoned exec was awaited (allSettled) and the tx rolled back rather than
	// committed: UNFINISHED_EXEC, and the connection returns to the pool unharmed.
	assert.deepEqual(journal, ['execute', 'rollback', 'close'], 'the abandoned exec must settle, then rollback, then close')
	assert.equal(r.ok, false)
	if (!r.ok) assert.equal(r.error.code, 'UNFINISHED_EXEC')
	assert.equal(commitCalls, 0, 'a fire-and-forget exec must not COMMIT over an unobserved statement')
	assert.equal(rollbackCalls, 1, 'the abandoned exec must be rolled back exactly once')
	assert.equal(closed, 1, 'close must return the connection to the pool, not drop it')
	assert.equal(dropped, 0)
})

// review18 2.2: COMMIT was counted in operationsInFlight (so an abort interrupted it with
// break()) but its promise was NOT in inFlightExecs, so release() waited only for break()
// and then close() raced a commit that had not yet reacted to break() into NJS-032 — the
// connection was dropped (recreated) instead of returned to the pool. The commit promise
// must join the Set so close() waits for it to settle.
test('ora: execTxDynamic close() waits for an aborted commit before releasing (no NJS-032 drop)', async (t) => {
	let commitPending = false
	let commitResolve: (() => void) | undefined
	let breakResolve: (() => void) | undefined
	let closed = 0
	let dropped = 0
	let closeAttempts = 0
	const fakeConn = {
		break: () => new Promise<void>((resolve) => { breakResolve = resolve }),
		close: (opts?: { drop?: boolean }) => {
			closeAttempts += 1
			if (opts?.drop) { dropped += 1; return Promise.resolve() }
			// close() while the commit is still in flight answers NJS-032; the fix must
			// have waited for the commit to settle, so only the OLD code (commit outside
			// the Set) hits this and drops the slot.
			if (commitPending) return Promise.reject(Object.assign(new Error('NJS-032: connection cannot be released'), { code: 'NJS-032' }))
			closed += 1
			return Promise.resolve()
		},
		rollback: () => Promise.resolve(),
		commit: () => {
			commitPending = true
			return new Promise<void>((resolve) => { commitResolve = () => { commitPending = false; resolve() } })
		},
		execute: () => { throw new Error('unexpected execute()') },
	}
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} }))

	const adapter = new OraAdapter({ kind: 'ora', host: '127.0.0.1', port: 1521, service: 'x', user: 'u', password: 'p' } as TConnOra)
	const controller = new AbortController()
	const p = adapter.execTxDynamic(async () => { /* straight to COMMIT */ }, undefined, controller.signal)
	// Observe the launch immediately: a rejection before commit() starts must not surface as
	// an unhandledRejection during the poll below; the entry check surfaces it instead of a
	// generic "commit not in flight" assertion masking the real cause.
	let pErr: { error: unknown } | null = null
	p.catch((err: unknown) => { pErr = { error: err } })

	// Wait until commit() is in flight, then abort: teardown calls break() (the commit is
	// in flight) and release() must wait for the commit to settle before close().
	for (let i = 0; i < 100 && !commitPending; i++) {
		await new Promise((resolve) => setImmediate(resolve))
	}

	// Any check failure below must still settle the in-flight commit and await p, or the
	// pending commit() keeps release() blocked while node:test restores its mocks. The
	// failure is stored as `{ error }` so a rejection whose reason is `undefined` is still
	// recorded as a failure (an `undefined` sentinel would conflate "no error" with
	// "rejected undefined").
	let check: { error: unknown } | null = null
	try {
		if (pErr !== null) throwBoxedError(pErr)
		assert.ok(commitPending, 'the commit must be in flight')

		controller.abort(new Error('cancel'))
		breakResolve?.() // let release() get past the break() await and reach the commit wait

		for (let i = 0; i < 100; i++) {
			await new Promise((resolve) => setImmediate(resolve))
		}
		// close() must not have run yet: the commit is still in flight and must be awaited.
		assert.equal(closeAttempts, 0, 'close() must not even be attempted while the commit is in flight')
		assert.equal(closed, 0)
		assert.equal(dropped, 0)
	} catch (err) {
		check = { error: err }
	} finally {
		// Always settle the in-flight commit so release() may proceed to a clean close() —
		// but the resolver is optional: if COMMIT never started (commitPending stayed false),
		// commitResolve was never assigned and calling it would throw a TypeError over the
		// original check failure above.
		commitResolve?.()
	}
	let timer!: ReturnType<typeof setTimeout>
	const deadline = new Promise<never>((_, reject) => { timer = setTimeout(() => reject(new Error('execTxDynamic never settled after the commit was released')), 5000) })
	let r: Awaited<typeof p>
	try {
		r = await Promise.race([p, deadline])
	} catch (err) {
		clearTimeout(timer)
		if (check !== null) throw check.error // a check failure wins over a cleanup hang
		throw err
	}
	clearTimeout(timer)
	await new Promise((resolve) => setImmediate(resolve))

	if (check !== null) throw check.error
	assert.equal(r.ok, false)
	if (!r.ok) assert.equal(r.error.kind, 'aborted')
	assert.equal(closed, 1, 'close must return the connection to the pool, not drop it')
	assert.equal(dropped, 0)
})

// review18 2.2 (companion): when the aborted COMMIT later REJECTS (the break reached the
// server and the connection was lost before it could answer), the outcome is unknowable, so
// the session must be dropped — a single close({drop:true}), never a graceful return to the
// pool over a possibly-committed session. The resolve-only test above covers the acknowledged
// path; this covers the lost-connection path.
test('ora: execTxDynamic drops the session when the aborted COMMIT later rejects', async (t) => {
	let commitPending = false
	let commitReject: ((err: Error) => void) | undefined
	let breakResolve: (() => void) | undefined
	let closed = 0
	let dropped = 0
	let closeAttempts = 0
	const fakeConn = {
		break: () => new Promise<void>((resolve) => { breakResolve = resolve }),
		close: (opts?: { drop?: boolean }) => {
			closeAttempts += 1
			if (opts?.drop) { dropped += 1; return Promise.resolve() }
			closed += 1
			return Promise.resolve()
		},
		rollback: () => Promise.resolve(),
		commit: () => {
			commitPending = true
			return new Promise<void>((_, reject) => { commitReject = (err) => { commitPending = false; reject(err) } })
		},
		execute: () => { throw new Error('unexpected execute()') },
	}
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} }))

	const adapter = new OraAdapter({ kind: 'ora', host: '127.0.0.1', port: 1521, service: 'x', user: 'u', password: 'p' } as TConnOra)
	const controller = new AbortController()
	const p = adapter.execTxDynamic(async () => { /* straight to COMMIT */ }, undefined, controller.signal)
	// Observe the launch immediately: a rejection before commit() starts must not surface as
	// an unhandledRejection during the poll below; the entry check surfaces it instead of a
	// generic "commit not in flight" assertion masking the real cause.
	let pErr: { error: unknown } | null = null
	p.catch((err: unknown) => { pErr = { error: err } })

	for (let i = 0; i < 100 && !commitPending; i++) {
		await new Promise((resolve) => setImmediate(resolve))
	}

	// Any check failure must still settle the in-flight commit and await p, preserving the
	// original error, so the pending commit() cannot keep release() blocked past the mock
	// restoration.
	let check: { error: unknown } | null = null
	try {
		if (pErr !== null) throwBoxedError(pErr)
		assert.ok(commitPending, 'the commit must be in flight')

		controller.abort(new Error('cancel'))
		breakResolve?.() // let release() get past the break() await and park on the commit settle

		for (let i = 0; i < 100; i++) {
			await new Promise((resolve) => setImmediate(resolve))
		}
		// Before the commit rejects, release() must still be parked on the pending commit:
		// close() may not even have been attempted, let alone have dropped the session.
		assert.equal(closeAttempts, 0, 'close() must not even be attempted before the aborted COMMIT rejects')
	} catch (err) {
		check = { error: err }
	} finally {
		// Always settle the in-flight commit so release() may proceed; the rejecter is
		// optional (commit may never have started), matching the resolve-only companion. The
		// commit then rejects with a transport failure (no errorNum): the commit catch must
		// mark the session dropped, and release() — already waiting on the commit — must
		// re-check the flag and drop instead of pooling the session.
		commitReject?.(new Error('ORA-03135: connection lost contact'))
	}

	let r: Awaited<typeof p>
	try {
		r = await withTimeout(p, 5000, 'execTxDynamic to settle after the aborted COMMIT rejected')
	} catch (err) {
		if (check !== null) throw check.error
		throw err
	}
	await new Promise((resolve) => setImmediate(resolve))

	if (check !== null) throw check.error
	assert.equal(r.ok, false)
	if (!r.ok) assert.equal(r.error.code, 'COMMIT_ABORTED')
	if (!r.ok) assert.equal(r.error.kind, 'aborted')
	assert.equal(closed, 0, 'a rejected aborted COMMIT must not return the session to the pool')
	assert.equal(dropped, 1, 'the session must be dropped exactly once')
	assert.equal(closeAttempts, 1, 'exactly one close() call, and it must be the drop')
})

// review22 finding #14: materializeLob must call getData()/on()/destroy() on the Lob ITSELF
// (a real Lob is keyed on `this`, so a detached call throws and the descriptor leaks) and
// await the descriptor close before the connection returns to the pool. The mock Lob below
// throws on a detached call, so a regression fails the read and never destroys the descriptor.
test('ora: a Lob is read and its descriptor destroyed on the Lob itself (finding #14)', async (t) => {
	let destroyCalls = 0
	let closeListener: (() => void) | undefined
	const lob = {
		payload: 'payload',
		getData(this: unknown): Promise<string> {
			if (this !== lob) throw new Error('getData invoked without the Lob receiver')
			return Promise.resolve((this as { payload: string }).payload)
		},
		on(this: unknown, event: string, listener: () => void): unknown {
			if (this !== lob) throw new Error('on invoked without the Lob receiver')
			if (event === 'close') closeListener = listener
			return this
		},
		destroy(this: unknown): unknown {
			if (this !== lob) throw new Error('destroy invoked without the Lob receiver')
			destroyCalls += 1
			closeListener?.()
			return this
		},
	}
	const stream = new EventEmitter()
	Object.assign(stream, {
		pause: () => {},
		resume: () => {},
		destroy: () => { stream.emit('close') },
	})
	const fakeConn = {
		break: () => Promise.resolve(),
		close: () => Promise.resolve(),
		queryStream: () => {
			setImmediate(() => {
				stream.emit('metadata', [])
				stream.emit('data', { LOB: lob })
				stream.emit('end')
			})
			return stream
		},
		execute: () => { throw new Error('must not be reached') },
	}
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} }))
	const adapter = new OraAdapter({ kind: 'ora', host: '127.0.0.1', port: 1521, service: 'x', user: 'u', password: 'p' } as TConnOra)
	const events: TDbStreamEvent[] = []
	await withTimeout(adapter.execStream('SELECT lob FROM dual', [], (ev) => events.push(ev)), 5000, 'execStream')
	assert.equal(destroyCalls, 1, 'Lob.destroy() must be called exactly once on the Lob itself')
	const row = events.find((e): e is RowEvent => e.kind === 'row')
	assert.ok(row, 'the row must be delivered')
	assert.equal((row.row as Record<string, unknown>).LOB, 'payload', 'the Lob data must be materialized')
	assert.ok(events.some((e): e is FinishEvent => e.kind === 'finish'), 'the finish event must be delivered')
})

// review22 finding #15: :foo and :"FOO" are the SAME Oracle bind (the driver folds an unquoted
// name to upper case, and :"FOO" matches that folded name), while :"foo" stays a distinct bind.
// A single param must therefore serve both, under one key.
test('ora: :foo and :"FOO" resolve to one bind; :"foo" stays distinct (finding #15)', () => {
	const same = buildQuery('SELECT :foo AS a, :"FOO" AS b FROM dual', [{ name: 'foo', value: 1 }])
	assert.deepEqual({ ...same.binds }, { foo: 1 }, ':foo and :"FOO" must share a single bind')
	const sameUpper = buildQuery('SELECT :foo AS a, :"FOO" AS b FROM dual', [{ name: 'FOO', value: 1 }])
	assert.deepEqual({ ...sameUpper.binds }, { foo: 1 }, 'the folded name must also serve the pair')
	const distinct = buildQuery('SELECT :foo AS a, :"foo" AS b FROM dual', [{ name: 'FOO', value: 1 }, { name: 'foo', value: 2 }])
	assert.deepEqual({ ...distinct.binds }, { foo: 1, '"foo"': 2 }, ':foo and :"foo" must remain separate binds')
	assert.throws(
		() => buildQuery('SELECT :foo AS a, :"FOO" AS b FROM dual', [{ name: 'foo', value: 1 }, { name: 'FOO', value: 2 }]),
		/duplicate param/,
		'two params that fold to the same variable must be rejected, not silently overwritten',
	)
})

// review22 finding #16: a Lob read (getData) is its own round-trip, so stream.destroy() does not
// interrupt it; an abort must break() the active read. Without the activeRead tracking the abort
// path never breaks on a row-query stream.
test('ora: an abort during an active Lob read breaks the read (finding #16)', async (t) => {
	let breakCalls = 0
	let getDataStarted = false
	const hangingLob = {
		getData(this: unknown): Promise<string> {
			if (this !== hangingLob) throw new Error('getData invoked without the Lob receiver')
			getDataStarted = true
			return new Promise<string>(() => {}) // never settles: the read stays in flight
		},
	}
	const stream = new EventEmitter()
	Object.assign(stream, {
		pause: () => {},
		resume: () => {},
		destroy: () => { setImmediate(() => stream.emit('close')) },
	})
	const fakeConn = {
		break: () => { breakCalls += 1; return Promise.resolve() },
		close: () => Promise.resolve(),
		queryStream: () => {
			setImmediate(() => {
				stream.emit('metadata', [])
				stream.emit('data', { LOB: hangingLob })
			})
			return stream
		},
		execute: () => { throw new Error('must not be reached') },
	}
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} }))
	const adapter = new OraAdapter({ kind: 'ora', host: '127.0.0.1', port: 1521, service: 'x', user: 'u', password: 'p' } as TConnOra)
	const controller = new AbortController()
	const events: TDbStreamEvent[] = []
	const run = adapter.execStream('SELECT lob FROM dual', [], (ev) => events.push(ev), controller.signal)
	await waitUntil(() => getDataStarted, 5000, 'the Lob read to start')
	controller.abort(new Error('cancel'))
	await withTimeout(run, 10000, 'execStream')
	assert.equal(breakCalls, 1, 'an abort during an active Lob read must break() the read')
	const finish = events.find((e): e is FinishEvent => e.kind === 'finish')
	assert.equal(finish?.error?.kind, 'aborted', 'the finish must report the abort')
})

// review22 finding #17: the abort teardown and the stuck-exec timeout path must join ONE shared
// interrupt+release operation: break() is issued at most once, and the session is dropped (never
// gracefully returned to the pool) exactly once, even when both paths fire on the same stuck exec.
test('ora: a stuck exec abandoned by teardown and timeout breaks and drops exactly once (finding #17)', async (t) => {
	let breakCalls = 0
	let dropped = 0
	let closed = 0
	let executeStarted = false
	const fakeConn = {
		break: () => { breakCalls += 1; return Promise.resolve() },
		close: (opts?: { drop?: boolean }) => {
			if (opts?.drop) { dropped += 1; return Promise.resolve() }
			closed += 1
			return Promise.resolve()
		},
		rollback: () => Promise.resolve(),
		commit: () => Promise.resolve(),
		execute: () => { executeStarted = true; return new Promise(() => {}) },
	}
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} }))
	const adapter = new OraAdapter({ kind: 'ora', host: '127.0.0.1', port: 1521, service: 'x', user: 'u', password: 'p' } as TConnOra)
	const controller = new AbortController()
	const p = adapter.execTxDynamic(async (exec) => {
		exec('SELECT 1 FROM dual', []).catch(() => {}) // fire-and-forget: hangs forever
		throw new Error('boom') // triggers the in-flight wait -> timeout -> abandonBusyExec
	}, undefined, controller.signal)
	await waitUntil(() => executeStarted, 5000, 'the execute() to start')
	controller.abort(new Error('cancel')) // also fires the teardown -> break + release
	const r = await withTimeout(p, 10000, 'execTxDynamic to settle')
	assert.equal(r.ok, false)
	// withTxTimeout settles the call on the external abort; the body's shared
	// interrupt+drop cleanup then runs in the background, so wait for it to land before
	// asserting the drop counters.
	await waitUntil(() => dropped === 1, 5000, 'the background drop to land')
	assert.equal(breakCalls, 1, 'break() must be issued exactly once (shared interrupt)')
	assert.equal(dropped, 1, 'the stuck session must be dropped exactly once')
	assert.equal(closed, 0, 'a stuck session must never be returned to the pool')
})

// review22 finding #18: an abort that lands while execute() is in flight must NOT read rows/Lobs
// (the connection is already handed to the teardown; reading would race the release). The late
// resultSet is closed and the exec rejects with the abort, without ever calling getRows().
test('ora: an abort landing during execute() closes the late resultSet without reading rows (finding #18)', async (t) => {
	let getRowsCalls = 0
	let resultSetClosed = 0
	let executeStarted = false
	let resolveExecute!: (res: unknown) => void
	const fakeConn = {
		break: () => Promise.resolve(),
		close: () => Promise.resolve(),
		rollback: () => Promise.resolve(),
		commit: () => Promise.resolve(),
		execute: () => { executeStarted = true; return new Promise((resolve) => { resolveExecute = resolve }) },
	}
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} }))
	const adapter = new OraAdapter({ kind: 'ora', host: '127.0.0.1', port: 1521, service: 'x', user: 'u', password: 'p' } as TConnOra)
	const controller = new AbortController()
	const p = adapter.execTxDynamic(async (exec) => {
		await exec('SELECT 1 FROM dual', [])
	}, undefined, controller.signal)
	await waitUntil(() => executeStarted, 5000, 'the execute() to start')
	controller.abort(new Error('cancel'))
	await new Promise((resolve) => setImmediate(resolve)) // let the teardown run
	resolveExecute({
		resultSet: {
			metaData: [{ name: 'A', dbTypeName: 'NUMBER' }],
			getRows: async () => { getRowsCalls += 1; return [{ A: 1 }] },
			close: async () => { resultSetClosed += 1 },
		},
		rowsAffected: undefined,
		implicitResults: undefined,
		outBinds: undefined,
	})
	const r = await withTimeout(p, 5000, 'execTxDynamic to settle')
	assert.equal(r.ok, false)
	assert.equal(getRowsCalls, 0, 'no row read may start on the aborted path')
	assert.equal(resultSetClosed, 1, 'the late-arriving resultSet must be closed')
})

// review22 finding #19: a rollback with no deadline can hang, and a rejected rollback leaves the
// session in an unknown state. The rollback wait is bounded; on timeout the hung rollback is
// interrupted with break() and the session dropped (never gracefully closed, which would race the
// still-running rollback into NJS-032).
test('ora: a rollback that hangs is abandoned with break() and dropped, not closed (finding #19)', async (t) => {
	let breakCalls = 0
	let dropped = 0
	let closed = 0
	let rollbackStarted = false
	const fakeConn = {
		break: () => { breakCalls += 1; return Promise.resolve() },
		close: (opts?: { drop?: boolean }) => {
			if (opts?.drop) { dropped += 1; return Promise.resolve() }
			closed += 1
			return Promise.resolve()
		},
		rollback: () => { rollbackStarted = true; return new Promise<void>(() => {}) },
		commit: () => Promise.resolve(),
		execute: async () => ({ resultSet: undefined, rowsAffected: 0, implicitResults: undefined, outBinds: undefined }),
	}
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} }))
	const adapter = new OraAdapter({ kind: 'ora', host: '127.0.0.1', port: 1521, service: 'x', user: 'u', password: 'p' } as TConnOra)
	const p = adapter.execTxDynamic(async (exec) => {
		await exec('SELECT 1 FROM dual', [])
		throw new Error('boom')
	})
	await waitUntil(() => rollbackStarted, 5000, 'the rollback to start')
	const r = await withTimeout(p, 10000, 'execTxDynamic to abandon the hung rollback')
	assert.equal(r.ok, false)
	assert.equal(breakCalls, 1, 'the hung rollback must be interrupted with break() exactly once')
	assert.equal(dropped, 1, 'the session must be dropped exactly once')
	assert.equal(closed, 0, 'a session with a hung rollback must never be returned to the pool')
})

// review22 finding #20: the transaction callback runs on the caller's schedule and may never
// settle. Awaiting it through awaitWithSignal lets an external abort reject the wait so the
// cleanup still runs, instead of hanging the transaction forever.
test('ora: a transaction callback that never settles is aborted via the signal (finding #20)', async (t) => {
	let closed = 0
	const fakeConn = {
		break: () => Promise.resolve(),
		close: () => { closed += 1; return Promise.resolve() },
		rollback: () => Promise.resolve(),
		commit: () => Promise.resolve(),
		execute: () => { throw new Error('must not be reached') },
	}
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} }))
	const adapter = new OraAdapter({ kind: 'ora', host: '127.0.0.1', port: 1521, service: 'x', user: 'u', password: 'p' } as TConnOra)
	const controller = new AbortController()
	const p = adapter.execTxDynamic(async () => {
		await new Promise<never>(() => {}) // never settles
	}, undefined, controller.signal)
	await new Promise((resolve) => setTimeout(resolve, 10)) // let the callback start
	controller.abort(new Error('cancel'))
	const r = await withTimeout(p, 5000, 'execTxDynamic to abort')
	assert.equal(r.ok, false)
	if (!r.ok) assert.equal(r.error.kind, 'aborted', 'the hang must surface as an abort, not a timeout')
	if (!r.ok) assert.equal(r.error.code, 'ABORTED')
})

// --- scan-20261205-0011 regression tests (#12–#18) ---

// A minimal oracledb Lob stand-in: getData() reads the payload, on() registers the
// 'error'/'close' listeners closeLob() uses, and destroy() performs the teardown. Tests
// override destroy() to throw or emit 'error'/'close' to model the driver's async Duplex
// teardown.
type FakeLob = {
	getData: () => Promise<string | Buffer>
	on: (event: string, listener: (arg?: unknown) => void) => void
	destroy: () => void
	emitError: (e: unknown) => void
	emitClose: () => void
}

function fakeLob(opts?: { getData?: () => Promise<string | Buffer> }): FakeLob {
	const listeners: Record<string, ((arg?: unknown) => void)[]> = {}
	const emit = (event: string, arg?: unknown): void => { for (const l of listeners[event] ?? []) l(arg) }
	return {
		getData: opts?.getData ?? (async () => 'lob-data'),
		on: (event, listener) => { (listeners[event] ??= []).push(listener) },
		destroy: () => { emit('close') },
		emitError: (e) => emit('error', e),
		emitClose: () => emit('close'),
	}
}

// scan #12: closeLob() treated a close as successful even when destroy() threw or emitted
// 'error', so a session with an un-released Lob descriptor returned to the pool. The teardown
// failure must surface (drop the session) and, when the read also failed, the read error must
// stay the surfaced failure instead of being replaced by the teardown error.
test('ora: a Lob teardown that throws surfaces instead of pooling the leaked descriptor (finding #12)', async () => {
	const lob = fakeLob()
	lob.destroy = () => { throw new Error('teardown failed') }
	await assert.rejects(materializeLob(lob), /teardown failed/, 'a throwing destroy() must reject materializeLob, not resolve as a clean close')
})

test('ora: a Lob teardown error event surfaces instead of pooling (finding #12)', async () => {
	const lob = fakeLob()
	lob.destroy = () => { lob.emitError(new Error('teardown error event')) }
	await assert.rejects(materializeLob(lob), /teardown error event/, 'an error event during close must reject materializeLob')
})

test('ora: when a Lob read and teardown both fail, the read error is surfaced (finding #12)', async () => {
	const lob = fakeLob({ getData: async () => { throw new Error('read failed') } })
	lob.destroy = () => { throw new Error('teardown failed') }
	await assert.rejects(materializeLob(lob), /read failed/, 'the original read error must win, not the teardown error')
})

// scan #13: Promise.all() used to stop materialization at the first failure, leaving the other
// Lobs mid-read/destroy while the caller closed the cursor or released the connection. Every
// Lob is now read AND destroyed before the first error is rethrown.
test('ora: every Lob in a row is read and destroyed even when one read fails (finding #13)', async () => {
	const calls: string[] = []
	const lob = (name: string, failRead?: boolean): FakeLob => {
		const l = fakeLob({
			getData: async () => {
				calls.push(`read:${name}`)
				if (failRead) throw new Error(`read ${name} failed`)
				return `data-${name}`
			},
		})
		l.destroy = () => { calls.push(`destroy:${name}`); l.emitClose() }
		return l
	}
	const row = { first: lob('first', true), second: lob('second') }
	await assert.rejects(materializeRow(row), /read first failed/)
	assert.deepEqual(calls, ['read:first', 'destroy:first', 'read:second', 'destroy:second'], 'the second Lob must still be read and destroyed after the first read fails')
})

test('ora: every row is materialized even when an earlier row fails (finding #13)', async () => {
	const calls: string[] = []
	const lob = (name: string, failRead?: boolean): FakeLob => {
		const l = fakeLob({
			getData: async () => {
				calls.push(`read:${name}`)
				if (failRead) throw new Error(`read ${name} failed`)
				return `data-${name}`
			},
		})
		l.destroy = () => { calls.push(`destroy:${name}`); l.emitClose() }
		return l
	}
	const rows = [{ v: lob('a', true) }, { v: lob('b') }]
	await assert.rejects(materializeRows(rows), /read a failed/)
	assert.deepEqual(calls, ['read:a', 'destroy:a', 'read:b', 'destroy:b'], 'the second row must still be materialized after the first fails')
})

// scan #14: OUT materialization handled only a single Lob, but DML `RETURNING ... INTO`
// returns values in arrays even for one row. Array elements are now materialized
// element-wise, preserving shape and order.
test('ora: a DML RETURNING INTO array is materialized element-wise, preserving shape and order (finding #14)', async () => {
	const lobA = fakeLob({ getData: async () => 'aaa' })
	const lobB = fakeLob({ getData: async () => 'bbb' })
	const single = fakeLob({ getData: async () => 'ccc' })
	const out = await materializeLobs({ ids: [lobA, 42, lobB], single })
	assert.deepEqual(out, { ids: ['aaa', 42, 'bbb'], single: 'ccc' }, 'array elements must be materialized in order and non-Lob elements kept')
})

// scan #15: in a compound trigger the initial FOR introduces the event list and sits BEFORE
// `ON ... REFERENCING`, so it must not stop the REFERENCING search; otherwise a renamed
// correlation in the body is mistaken for a bind parameter.
test('ora: a compound trigger FOR event list does not hide the REFERENCING rename (finding #15)', () => {
	const header = 'CREATE OR REPLACE TRIGGER trg FOR INSERT OR UPDATE ON employees REFERENCING NEW AS n OLD AS o COMPOUND TRIGGER'
	assert.deepEqual(
		oracleReferencingNames(header),
		{ quoted: [], unquoted: ['N', 'O'] },
		'the FOR event list must not stop the REFERENCING search',
	)
	const sql = 'CREATE OR REPLACE TRIGGER trg FOR INSERT OR UPDATE ON employees REFERENCING NEW AS n OLD AS o COMPOUND TRIGGER BEFORE EACH ROW IS BEGIN :n.x := :o.x; END;'
	const q = buildQuery(sql, [])
	assert.deepEqual({ ...q.binds }, {}, ':n/:o must be renamed correlations, not binds')
})

// scan #16: activeRead stayed set while the row handler ran, so a synchronous abort from the
// handler called break() on a read that had already finished and needlessly dropped the
// connection. The active-read marker is now cleared BEFORE the row handler runs.
test('ora: a synchronous abort from the row handler does not break() or drop a finished read (finding #16)', async (t) => {
	let breakCalls = 0
	let dropped = 0
	let closed = 0
	const stream = new EventEmitter()
	Object.assign(stream, {
		pause: () => {},
		resume: () => {},
		destroy: () => { setImmediate(() => stream.emit('close')) },
	})
	const fakeConn = {
		break: () => { breakCalls += 1; return Promise.resolve() },
		close: (opts?: { drop?: boolean }) => {
			if (opts?.drop) { dropped += 1; return Promise.resolve() }
			closed += 1
			return Promise.resolve()
		},
		queryStream: () => {
			setImmediate(() => {
				stream.emit('metadata', [])
				stream.emit('data', { A: 1 })
				stream.emit('end')
			})
			return stream
		},
		execute: () => { throw new Error('must not be reached') },
	}
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} }))
	const adapter = new OraAdapter({ kind: 'ora', host: '127.0.0.1', port: 1521, service: 'x', user: 'u', password: 'p' } as TConnOra)
	const controller = new AbortController()
	const events: TDbStreamEvent[] = []
	await withTimeout(
		adapter.execStream('SELECT 1 AS A FROM dual', [], (ev) => {
			events.push(ev)
			if (ev.kind === 'row') controller.abort(new Error('cancel')) // synchronous abort from the row handler
		}, controller.signal),
		5000,
		'execStream',
	)
	assert.equal(breakCalls, 0, 'a finished read must not be break()ed by a synchronous row-handler abort')
	assert.equal(dropped, 0, 'the session must not be dropped')
	assert.equal(closed, 1, 'the session must return to the pool')
	assert.equal(events.some((e) => e.kind === 'row'), true, 'the row must still be delivered')
})

// scan #17: teardown and the stuck-exec abandon each used to run a separate release(), so
// close() could exhaust its budget and try to close a still-busy connection, and a driver
// refusal of close({drop:true}) was swallowed with no retry. Both paths now funnel into one
// idempotent release with a shared deadline, and a drop refused because the connection is
// still busy is retried after the late exec settles.
test('ora: a drop refused while the exec is busy is retried after the exec settles (finding #17)', async (t) => {
	let breakCalls = 0
	let dropCalls = 0
	let closedCalls = 0
	let executeStarted = false
	let rejectExecute!: (e: unknown) => void
	const fakeConn = {
		break: () => { breakCalls += 1; return Promise.resolve() },
		close: (opts?: { drop?: boolean }) => {
			if (!opts?.drop) { closedCalls += 1; return Promise.resolve() }
			dropCalls += 1
			return dropCalls === 1 ? Promise.reject(new Error('NJS-041: connection is busy')) : Promise.resolve()
		},
		rollback: () => Promise.resolve(),
		commit: () => Promise.resolve(),
		execute: () => { executeStarted = true; return new Promise((_, reject) => { rejectExecute = reject }) },
	}
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} }))
	const adapter = new OraAdapter({ kind: 'ora', host: '127.0.0.1', port: 1521, service: 'x', user: 'u', password: 'p' } as TConnOra)
	const p = adapter.execTxDynamic(async (exec) => {
		exec('SELECT 1 FROM dual', []).catch(() => {}) // fire-and-forget: hangs until rejected
		throw new Error('boom')
	})
	await waitUntil(() => executeStarted, 5000, 'the execute() to start')
	await waitUntil(() => dropCalls === 1, 8000, 'the first (refused) drop to land')
	rejectExecute(new Error('ORA-01013')) // the late exec settles as if break() interrupted it
	await waitUntil(() => dropCalls >= 2, 5000, 'the retry drop to land after the exec settles')
	const r = await withTimeout(p, 10000, 'execTxDynamic to settle')
	assert.equal(r.ok, false)
	assert.equal(breakCalls, 1, 'break() must be issued exactly once')
	assert.equal(dropCalls, 2, 'the refused drop must be retried once the exec settles')
	assert.equal(closedCalls, 0, 'a dropped session must never be gracefully closed')
})

// scan #18: the abort signal was checked after execute() but not between implicit result set
// reads nor before OUT materialization, so a torn-down connection could start new cursor
// reads. After an abort, remaining sets must be closed WITHOUT reading them.
test('ora: an abort between implicit result sets closes the remaining sets without reading them (finding #18)', async (t) => {
	let rs1GetRowsCalls = 0
	let rs2GetRowsCalls = 0
	let rs2Closed = 0
	let resolveRs1!: (rows: Record<string, unknown>[]) => void
	const rs1 = {
		metaData: [{ name: 'A', dbTypeName: 'NUMBER' }],
		getRows: () => { rs1GetRowsCalls += 1; return new Promise<Record<string, unknown>[]>((resolve) => { resolveRs1 = resolve }) },
		close: async () => {},
	}
	const rs2 = {
		metaData: [{ name: 'B', dbTypeName: 'NUMBER' }],
		getRows: async () => { rs2GetRowsCalls += 1; return [{ B: 2 }] },
		close: async () => { rs2Closed += 1 },
	}
	const fakeConn = {
		break: () => Promise.resolve(),
		close: () => Promise.resolve(),
		rollback: () => Promise.resolve(),
		commit: () => Promise.resolve(),
		execute: () => Promise.resolve({ resultSet: undefined, rows: undefined, rowsAffected: 0, implicitResults: [rs1, rs2], outBinds: undefined }),
	}
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} }))
	const adapter = new OraAdapter({ kind: 'ora', host: '127.0.0.1', port: 1521, service: 'x', user: 'u', password: 'p' } as TConnOra)
	const controller = new AbortController()
	const p = adapter.execTxDynamic(async (exec) => {
		await exec('BEGIN RETURN_RESULT; END;', [])
	}, undefined, controller.signal)
	await waitUntil(() => rs1GetRowsCalls === 1, 5000, 'the first implicit set read to start')
	controller.abort(new Error('cancel'))
	resolveRs1([{ A: 1 }]) // the first read settles after the abort
	const r = await withTimeout(p, 10000, 'execTxDynamic to settle')
	assert.equal(r.ok, false)
	assert.equal(rs2GetRowsCalls, 0, 'the second set must not be read after the abort')
	// The abort now destroys the fetched Lob descriptors before surfacing, so the remaining
	// sets are closed a few microtasks after the transaction settles (still before the
	// connection returns to the pool via release()'s in-flight wait).
	await waitUntil(() => rs2Closed === 1, 5000, 'the second set to be closed (cleaned up)')
})

// scan #18: the abort must also be checked right after getRows() so an already-fetched row is
// not materialized (no Lob round-trips) once the connection is being torn down.
test('ora: an abort during resultSet getRows skips row materialization and closes the cursor (finding #18)', async (t) => {
	let lobReads = 0
	let getRowsCalled = false
	let cursorClosed = 0
	let resolveGetRows!: (rows: Record<string, unknown>[]) => void
	const rs = {
		metaData: [{ name: 'A', dbTypeName: 'CLOB' }],
		getRows: () => { getRowsCalled = true; return new Promise<Record<string, unknown>[]>((resolve) => { resolveGetRows = resolve }) },
		close: async () => { cursorClosed += 1 },
	}
	const lob = fakeLob({ getData: async () => { lobReads += 1; return 'x' } })
	const fakeConn = {
		break: () => Promise.resolve(),
		close: () => Promise.resolve(),
		rollback: () => Promise.resolve(),
		commit: () => Promise.resolve(),
		execute: () => Promise.resolve({ resultSet: rs, rows: undefined, rowsAffected: undefined, implicitResults: undefined, outBinds: undefined }),
	}
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} }))
	const adapter = new OraAdapter({ kind: 'ora', host: '127.0.0.1', port: 1521, service: 'x', user: 'u', password: 'p' } as TConnOra)
	const controller = new AbortController()
	const p = adapter.execTxDynamic(async (exec) => {
		await exec('SELECT A FROM t', [])
	}, undefined, controller.signal)
	await waitUntil(() => getRowsCalled, 5000, 'getRows() to be called')
	controller.abort(new Error('cancel'))
	resolveGetRows([{ A: lob }]) // the fetch settles after the abort
	const r = await withTimeout(p, 10000, 'execTxDynamic to settle')
	assert.equal(r.ok, false)
	assert.equal(lobReads, 0, 'the fetched Lob must not be read after the abort')
	// The abort now destroys the fetched Lob descriptor before surfacing, so the cursor is
	// closed a few microtasks after the transaction settles (still before the connection
	// returns to the pool via release()'s in-flight wait).
	await waitUntil(() => cursorClosed === 1, 5000, 'the cursor to be closed')
})

// --- scan-20261205-0012 regression tests (#14–#18) ---

// scan-0012 #14 (re-flag of scan-0011 #18, now INSIDE the materialization loop): the abort was
// checked BETWEEN stages (between rows / between Lobs) but not before each getData(), so a
// signal fired while reading the FIRST Lob still launched getData() for every remaining Lob
// after a single break(). The signal is now threaded through every materialize function and
// checked before each getData(); on abort the remaining Lob descriptors are destroyed WITHOUT
// reading them.
test('ora: an abort during the first Lob read destroys the remaining Lobs without reading them (scan-0012 #14)', async () => {
	const calls: string[] = []
	const controller = new AbortController()
	const lob = (name: string): FakeLob => {
		const l = fakeLob({
			getData: async () => {
				calls.push(`read:${name}`)
				controller.abort(new Error('cancel')) // fires DURING the first read
				return `data-${name}`
			},
		})
		l.destroy = () => { calls.push(`destroy:${name}`); l.emitClose() }
		return l
	}
	const row = { a: lob('a'), b: lob('b'), c: lob('c') }
	let code: unknown
	try {
		await materializeRow(row, controller.signal)
	} catch (err) {
		code = (err as { code?: unknown }).code
	}
	assert.equal(code, 'ABORTED', 'the row materialization must reject with the abort instead of continuing to read')
	assert.deepEqual(calls, ['read:a', 'destroy:a', 'destroy:b', 'destroy:c'], 'after the abort, every remaining Lob must be destroyed WITHOUT getData()')
})

// scan-0012 #15 (second half): separate entries remain for genuinely distinct quoted names -
// :"foo" is a different variable from the folded unquoted :foo, so it must still bind
// separately, not be swallowed by the unquoted-name dedup.
test('ora: a quoted name distinct from the folded spelling still binds separately (scan-0012 #15)', () => {
	const q = buildQuery('SELECT :foo AS a, :"foo" AS b FROM dual', [
		{ name: 'foo', value: 1 },
		{ name: 'FOO', value: 2 },
	])
	assert.deepEqual({ ...q.binds }, { foo: 2, '"foo"': 1 }, ':foo and :"foo" are distinct variables and each keeps its own bind')
})

// scan-0012 #16: if a leftover cursor's close() did not finish before the shared deadline, the
// adapter dropped the connection AT ONCE over the still-running close. When the driver refused
// that drop as busy, the error was swallowed and the pool slot leaked even after the cursor
// close settled. The pending close promise is now kept and the drop retried after it settles.
test('ora: a drop refused while a leftover cursor close is in flight is retried after it settles (scan-0012 #16)', async (t) => {
	let dropCalls = 0
	let resolveCursorClose!: () => void
	const cursor = {
		metaData: [{ name: 'A', dbTypeName: 'NUMBER' }],
		getRows: async () => [{ A: 1 }],
		close: () => new Promise<void>((resolve) => { resolveCursorClose = resolve }),
	}
	const fakeConn = {
		break: () => Promise.resolve(),
		close: (opts?: { drop?: boolean }) => {
			if (!opts?.drop) return Promise.resolve()
			dropCalls += 1
			if (dropCalls === 1) {
				resolveCursorClose() // the driver finishes the pending cursor close now
				return Promise.reject(new Error('NJS-041: connection is busy'))
			}
			return Promise.resolve()
		},
		execute: () => Promise.resolve({ resultSet: undefined, rows: undefined, rowsAffected: 0, implicitResults: [cursor], outBinds: undefined }),
		queryStream: () => { throw new Error('not a row query') },
		rollback: () => Promise.resolve(),
		commit: () => Promise.resolve(),
	}
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} }))
	const adapter = new OraAdapter({ kind: 'ora', host: '127.0.0.1', port: 1521, service: 'x', user: 'u', password: 'p' } as TConnOra)
	const controller = new AbortController()
	// The DML/PL-SQL path surfaces the block's own empty schema first; aborting there leaves the
	// implicit cursor open, so the outer finally must clean it up (close + drop).
	const p = adapter.execStream('BEGIN RETURN_RESULT; END;', [], (event) => {
		if (event.kind === 'schema') controller.abort(new Error('cancel'))
	}, controller.signal)
	await p
	await waitUntil(() => dropCalls >= 2, 5000, 'the refused drop to be retried after the cursor close settles')
	assert.equal(dropCalls, 2, 'the refused drop must be retried once the pending cursor close settles')
})

// scan-0012 #17 (re-flag of scan-0011 #17, now on the ROLLBACK path): rollback() removed its
// mirror from inFlightExecs on exit even while the driver rollback was still running, so a drop
// refused as busy after the rollback's own deadline had no snapshot of the operation that
// actually blocked it, and no retry. The retry is now tied to the actual rejection of the close
// promise, and the blocking operations are snapshotted until they settle.
test('ora: a drop refused after a rollback timeout is retried once the rollback settles (scan-0012 #17)', async (t) => {
	let breakCalls = 0
	let dropCalls = 0
	let closedCalls = 0
	let rejectRollback!: (e: unknown) => void
	const fakeConn = {
		break: () => { breakCalls += 1; return Promise.resolve() },
		close: (opts?: { drop?: boolean }) => {
			if (!opts?.drop) { closedCalls += 1; return Promise.resolve() }
			dropCalls += 1
			if (dropCalls === 1) {
				rejectRollback(new Error('ORA-01013')) // the interrupted rollback settles now
				return Promise.reject(new Error('NJS-041: connection is busy'))
			}
			return Promise.resolve()
		},
		rollback: () => new Promise((_, reject) => { rejectRollback = reject }),
		commit: () => Promise.resolve(),
		execute: () => Promise.resolve({ resultSet: undefined, rows: [], rowsAffected: undefined, implicitResults: undefined, outBinds: undefined }),
	}
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} }))
	const adapter = new OraAdapter({ kind: 'ora', host: '127.0.0.1', port: 1521, service: 'x', user: 'u', password: 'p' } as TConnOra)
	const p = adapter.execTxDynamic(async (exec) => {
		await exec('SELECT 1 FROM dual', [])
		throw new Error('boom')
	})
	const r = await withTimeout(p, 10000, 'execTxDynamic to settle')
	assert.equal(r.ok, false)
	await waitUntil(() => dropCalls >= 2, 5000, 'the refused drop to be retried after the rollback settles')
	assert.equal(breakCalls, 1, 'break() must be issued exactly once')
	assert.equal(dropCalls, 2, 'the refused drop must be retried once the rollback settles')
	assert.equal(closedCalls, 0, 'a dropped session must never be gracefully closed')
})

// scan-0012 #18: exec() handed the caller the raw driver promise (including cursor and Lob
// reads), so once the transaction aborted the outer call could already report an error while the
// exec() promise handed to the callback stayed unresolved forever. exec() now returns a promise
// that rejects on abort (the raw promise is still tracked for release and late rejection).
test('ora: the transaction exec() promise rejects on abort even when its driver promise is stuck (scan-0012 #18)', async (t) => {
	let execOutcome: 'pending' | 'resolved' | 'rejected' = 'pending'
	let executeStarted = false
	const controller = new AbortController()
	const fakeConn = {
		break: () => Promise.resolve(),
		close: (opts?: { drop?: boolean }) => Promise.resolve(),
		rollback: () => Promise.resolve(),
		commit: () => Promise.resolve(),
		execute: () => { executeStarted = true; return new Promise(() => {}) },
	}
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} }))
	const adapter = new OraAdapter({ kind: 'ora', host: '127.0.0.1', port: 1521, service: 'x', user: 'u', password: 'p' } as TConnOra)
	const p = adapter.execTxDynamic(async (exec) => {
		const e = exec('SELECT 1 FROM dual', [])
		e.then(() => { execOutcome = 'resolved' }, () => { execOutcome = 'rejected' })
		return e // the transaction awaits the exec promise
	}, undefined, controller.signal)
	await waitUntil(() => executeStarted, 5000, 'the execute() to start')
	controller.abort(new Error('cancel'))
	await waitUntil(() => execOutcome === 'rejected', 5000, 'the exec() promise to reject on abort')
	const r = await withTimeout(p, 10000, 'execTxDynamic to settle')
	assert.equal(r.ok, false)
	if (!r.ok) assert.equal(r.error.kind, 'aborted')
})

// --- scan-20261205-0013 regression tests (#14–#18) ---

// scan-0013 #15: the ALTER SESSION filter accepted ANY ALTER SESSION, but
// ALTER SESSION ENABLE|DISABLE RESUMABLE implicitly commit the transaction and must be
// rejected before execute() like COMMIT/ROLLBACK/DDL. ALTER SESSION forms that do not
// commit (SET ..., or ENABLE <anything but RESUMABLE>) stay allowed.
test('ora: ALTER SESSION ENABLE|DISABLE RESUMABLE is a terminating statement (scan-0013 #15)', () => {
	assert.equal(txTerminatingKeyword('ALTER SESSION ENABLE RESUMABLE'), 'ALTER SESSION', 'ENABLE RESUMABLE implicitly commits')
	assert.equal(txTerminatingKeyword('ALTER SESSION DISABLE RESUMABLE'), 'ALTER SESSION', 'DISABLE RESUMABLE implicitly commits')
	assert.equal(txTerminatingKeyword('alter /* x */ session enable resumable'), 'ALTER SESSION', 'the filter is case/comment tolerant like the rest of the scanner')
	assert.equal(txTerminatingKeyword('ALTER SESSION SET NLS_LANGUAGE = AMERICAN'), undefined, 'ALTER SESSION SET does not commit')
	assert.equal(txTerminatingKeyword('ALTER SESSION SET sql_trace = true'), undefined, 'ALTER SESSION SET stays allowed')
	assert.equal(txTerminatingKeyword('ALTER SESSION ENABLE COMMIT IN PROCEDURE'), undefined, 'ENABLE COMMIT IN PROCEDURE does not implicitly commit')
	assert.equal(txTerminatingKeyword('ALTER SESSION ENABLE PARALLEL DML'), undefined, 'ENABLE PARALLEL DML does not implicitly commit')
	assert.equal(txTerminatingKeyword('ALTER SYSTEM FLUSH SHARED_POOL'), undefined, 'ALTER SYSTEM stays allowed')
})

// scan-0013 #16: connectTimeout was passed as a top-level createPool property, which
// oracledb ignores, so a stuck physical connect was unbounded. It must ride on the Oracle
// Net connect string as `?connect_timeout=<seconds>` (Easy Connect Plus), not as a pool
// property.
test('ora: connectTimeout is encoded as connect_timeout on the connect string (scan-0013 #16)', async (t) => {
	let poolCreated = false
	let poolParams: Record<string, unknown> = {}
	const fakeConn = {
		break: () => Promise.resolve(),
		close: () => Promise.resolve(),
		queryStream: () => { throw new Error('not a row query') },
		commit: () => Promise.resolve(),
		execute: async () => ({ resultSet: undefined, rowsAffected: 0, implicitResults: undefined, outBinds: undefined }),
	}
	t.mock.method(oracledb, 'createPool', (params: Record<string, unknown>) => {
		poolCreated = true
		poolParams = params
		return Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} })
	})
	const adapter = new OraAdapter({ kind: 'ora', host: '127.0.0.1', port: 1521, service: 'x', user: 'u', password: 'p', connectTimeout: 5000 } as TConnOra)
	await withTimeout(adapter.execStream('UPDATE t SET x = 1', [], () => {}), 5000, 'execStream to build the pool')
	assert.ok(poolCreated, 'createPool must have been called')
	assert.equal(poolParams.connectTimeout, undefined, 'connectTimeout must not be a top-level pool property (oracledb ignores it)')
	assert.equal(poolParams.connectString, '127.0.0.1:1521/x?connect_timeout=5', 'connectTimeout must be encoded as connect_timeout (seconds) on the connect string')
})

// scan-0013 #14 (re-flag of scan-0012 #14, now on the OUT/INOUT and stream-fetch paths):
// an abort left the OUT/INOUT Lobs execute() had already returned (DML and transaction
// paths) and the Lobs in a fetched-but-unprocessed row batch (stream path) without a
// teardown, and materializeLob() swallowed a failed close on the abort path so a session
// with a leaked descriptor could still return to the pool. The fixes destroy those Lobs
// without getData() and mark (never swallow) a failed teardown so the session is dropped.

// The DML path: an abort while execute() is in flight must still release the OUT Lob that
// arrives with the late execute() result — destroyed WITHOUT reading.
test('ora: an OUT Lob arriving after an abort is destroyed without reading (scan-0013 #14)', async (t) => {
	let readCalls = 0
	let destroyCalls = 0
	let resolveExecute!: (res: unknown) => void
	const controller = new AbortController()
	const lob = fakeLob({ getData: async () => { readCalls += 1; return 'lob-data' } })
	lob.destroy = () => { destroyCalls += 1; lob.emitClose() }
	const fakeConn = {
		break: () => Promise.resolve(),
		close: () => Promise.resolve(),
		queryStream: () => { throw new Error('not a row query') },
		commit: () => Promise.resolve(),
		execute: () => new Promise((resolve) => { resolveExecute = resolve }),
	}
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} }))
	const adapter = new OraAdapter({ kind: 'ora', host: 'h', port: 1521, service: 's', user: 'u', password: 'p' } as TConnOra)
	const run = adapter.execStream('UPDATE t SET x = 1', [], () => {}, controller.signal)
	run.catch(() => {})
	await new Promise((resolve) => setImmediate(resolve)) // execute() started, still in flight
	controller.abort(new Error('cancelled'))
	await new Promise((resolve) => setImmediate(resolve)) // flush the abort handler + finish
	resolveExecute({ resultSet: undefined, rowsAffected: 1, implicitResults: undefined, outBinds: { LOB: lob } })
	await withTimeout(run, 5000, 'execStream to settle after the late OUT Lob is released')
	await new Promise((resolve) => setImmediate(resolve))
	assert.equal(readCalls, 0, 'the late OUT Lob must not be read after the abort')
	assert.equal(destroyCalls, 1, 'the late OUT Lob descriptor must be destroyed, not leaked')
})

// The stream path (implicit result sets): a fetched row batch with more than one row must
// release the Lobs of every not-yet-processed row when an abort fires during the first.
test('ora: Lobs in a fetched-but-unprocessed row batch are destroyed on abort (scan-0013 #14)', async (t) => {
	const calls: string[] = []
	const controller = new AbortController()
	const lob = (name: string): FakeLob => {
		const l = fakeLob({ getData: async () => { calls.push(`read:${name}`); return `data-${name}` } })
		l.destroy = () => { calls.push(`destroy:${name}`); l.emitClose() }
		return l
	}
	const cursor = {
		metaData: [{ name: 'A', dbTypeName: 'NUMBER' }],
		getRows: async () => [{ a: lob('row0') }, { b: lob('row1') }],
		close: () => Promise.resolve(),
	}
	const fakeConn = {
		break: () => Promise.resolve(),
		close: () => Promise.resolve(),
		queryStream: () => { throw new Error('not a row query') },
		commit: () => Promise.resolve(),
		execute: async () => ({ resultSet: undefined, rows: undefined, rowsAffected: undefined, implicitResults: [cursor], outBinds: undefined }),
	}
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} }))
	const adapter = new OraAdapter({ kind: 'ora', host: 'h', port: 1521, service: 's', user: 'u', password: 'p' } as TConnOra)
	await withTimeout(adapter.execStream('BEGIN RETURN_RESULT; END;', [], (event) => {
		if (event.kind === 'row') controller.abort(new Error('cancel'))
	}, controller.signal), 5000, 'execStream to settle')
	assert.ok(calls.includes('read:row0'), 'the first row is materialized')
	assert.ok(calls.includes('destroy:row0'), 'the first row Lob is destroyed after the read')
	assert.ok(calls.includes('destroy:row1'), 'the unprocessed row Lob must be destroyed on abort')
	assert.ok(!calls.includes('read:row1'), 'the unprocessed row Lob must not be read after the abort')
})

// The transaction path: a failed OUT Lob teardown on the aborted path must drop the session,
// not pool it with a leaked descriptor.
test('ora: a failed OUT Lob teardown on the aborted transaction path drops the session (scan-0013 #14)', async (t) => {
	let readCalls = 0
	let destroyCalls = 0
	let dropCalls = 0
	let closedCalls = 0
	let executeStarted = false
	let resolveExecute!: (res: unknown) => void
	const controller = new AbortController()
	const lob = fakeLob({ getData: async () => { readCalls += 1; return 'lob-data' } })
	lob.destroy = () => { destroyCalls += 1; throw new Error('teardown failed') }
	const fakeConn = {
		break: () => Promise.resolve(),
		close: (opts?: { drop?: boolean }) => {
			if (opts?.drop) { dropCalls += 1; return Promise.resolve() }
			closedCalls += 1
			return Promise.resolve()
		},
		rollback: () => Promise.resolve(),
		commit: () => Promise.resolve(),
		execute: () => {
			executeStarted = true
			return new Promise((resolve) => { resolveExecute = resolve })
		},
	}
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} }))
	const adapter = new OraAdapter({ kind: 'ora', host: 'h', port: 1521, service: 's', user: 'u', password: 'p' } as TConnOra)
	const p = adapter.execTxDynamic(async (exec) => {
		await exec('SELECT 1 FROM dual', [])
	}, undefined, controller.signal)
	await waitUntil(() => executeStarted, 5000, 'the execute() to start')
	controller.abort(new Error('cancel'))
	await new Promise((resolve) => setImmediate(resolve))
	resolveExecute({ resultSet: undefined, rowsAffected: 0, implicitResults: undefined, outBinds: { LOB: lob } })
	const r = await withTimeout(p, 10000, 'execTxDynamic to settle')
	assert.equal(r.ok, false)
	await waitUntil(() => dropCalls === 1, 5000, 'the session to be dropped')
	assert.equal(destroyCalls, 1, 'the OUT Lob teardown must be attempted')
	assert.equal(readCalls, 0, 'the OUT Lob must not be read after the abort')
	assert.equal(dropCalls, 1, 'the failed teardown must drop the session, not pool it')
	assert.equal(closedCalls, 0, 'a session with a leaked descriptor must not be pooled')
})

// scan-0013 #17: a bounded wait that timed out (here: a stuck DML handler) used to issue a
// single close({drop:true}) and swallow a refusal, so a busy connection was never dropped.
// The drop must retry keyed off the ACTUAL rejection of the close promise, after the blocking
// operation settles.
test('ora: a refused drop after a DML timeout is retried once the DML settles (scan-0013 #17)', async (t) => {
	let breakCalls = 0
	let dropCalls = 0
	let closedCalls = 0
	let rejectExecute!: (e: unknown) => void
	const controller = new AbortController()
	const fakeConn = {
		break: () => { breakCalls += 1; return Promise.resolve() },
		close: (opts?: { drop?: boolean }) => {
			if (!opts?.drop) { closedCalls += 1; return Promise.resolve() }
			dropCalls += 1
			if (dropCalls === 1) {
				// The interrupted DML settles the moment the drop is refused (the driver's
				// break() only now rejects the statement), then the drop is refused as busy.
				rejectExecute(new Error('ORA-01013: user requested cancel'))
				return Promise.reject(new Error('NJS-041: connection is busy'))
			}
			return Promise.resolve()
		},
		queryStream: () => { throw new Error('not a row query') },
		commit: () => Promise.resolve(),
		execute: () => new Promise((_, reject) => { rejectExecute = reject }),
	}
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} }))
	const adapter = new OraAdapter({ kind: 'ora', host: 'h', port: 1521, service: 's', user: 'u', password: 'p' } as TConnOra)
	const run = adapter.execStream('UPDATE t SET x = 1', [], () => {}, controller.signal)
	run.catch(() => {})
	await new Promise((resolve) => setImmediate(resolve)) // execute() started, still in flight (stuck DML)
	controller.abort(new Error('cancel'))
	await withTimeout(run, 10000, 'execStream to settle after the DML timeout drop + retry')
	await waitUntil(() => dropCalls >= 2, 5000, 'the refused drop to be retried after the DML settles')
	assert.equal(breakCalls, 1, 'the abort must break() the in-flight statement')
	assert.equal(dropCalls, 2, 'the refused drop must be retried once the DML settled')
	assert.equal(closedCalls, 0, 'a timed-out DML session must be dropped, not closed')
})

// scan-0013 #18 (re-flag of scan-0012 #16): the drop retry must key off the ACTUAL rejection
// of the close promise, not a boundedWait timeout, so a drop that refuses LATE (after any
// bounded wait would have returned) still gets its retry in the background without delaying
// execStream()'s release.
test('ora: a closeFailed drop that refuses late still retries after the cursor close settles (scan-0013 #18)', async (t) => {
	let dropCalls = 0
	let resolveCursorClose!: () => void
	let rejectDrop!: (e: unknown) => void
	const cursor = {
		metaData: [{ name: 'A', dbTypeName: 'NUMBER' }],
		getRows: async () => [{ A: 1 }],
		close: () => new Promise<void>((resolve) => { resolveCursorClose = resolve }),
	}
	const fakeConn = {
		break: () => Promise.resolve(),
		close: (opts?: { drop?: boolean }) => {
			if (!opts?.drop) return Promise.resolve()
			dropCalls += 1
			if (dropCalls === 1) {
				// The driver refuses the drop LATER (its refusal is not yet delivered): the
				// retry must still fire, keyed off the actual rejection, not a boundedWait.
				return new Promise((_, reject) => { rejectDrop = reject })
			}
			return Promise.resolve()
		},
		queryStream: () => { throw new Error('not a row query') },
		execute: () => Promise.resolve({ resultSet: undefined, rows: undefined, rowsAffected: 0, implicitResults: [cursor], outBinds: undefined }),
		commit: () => Promise.resolve(),
	}
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} }))
	const adapter = new OraAdapter({ kind: 'ora', host: 'h', port: 1521, service: 's', user: 'u', password: 'p' } as TConnOra)
	const controller = new AbortController()
	await withTimeout(adapter.execStream('BEGIN RETURN_RESULT; END;', [], (event) => {
		if (event.kind === 'schema') controller.abort(new Error('cancel'))
	}, controller.signal), 10000, 'execStream to settle (the drop refusal is still pending)')
	// The first drop is still pending; deliver the late refusal now and the retry must fire.
	resolveCursorClose()
	rejectDrop(new Error('NJS-041: connection is busy'))
	await waitUntil(() => dropCalls >= 2, 5000, 'the late-refused drop to be retried')
	assert.equal(dropCalls, 2, 'a late refusal must still get a retry after the cursor close settles')
})

// scan-0028 #1/#4: destroyLobs releases every Lob reachable through rows/out-binds WITHOUT
// reading (getData() is its own round-trip and must not run on a failing/dead call) and reports
// a failed teardown so the caller can drop the session.
test('ora: destroyLobs destroys nested Lobs without reading (scan-0028)', async () => {
	const reads: string[] = []
	const destroys: string[] = []
	const lob = (name: string): FakeLob => {
		const l = fakeLob({ getData: async () => { reads.push(name); return `data-${name}` } })
		l.destroy = () => { destroys.push(name); l.emitClose() }
		return l
	}
	const failed = await destroyLobs([{ a: lob('a'), n: 7 }, { b: [lob('b'), lob('c')] }])
	assert.equal(failed, false, 'a successful teardown reports no cleanup failure')
	assert.deepEqual(reads, [], 'destroyLobs must never call getData()')
	assert.deepEqual(destroys, ['a', 'b', 'c'], 'every reachable Lob must be destroyed exactly once')
})

test('ora: destroyLobs reports a cleanup failure when a destroy throws (scan-0028)', async () => {
	const lob = fakeLob()
	lob.destroy = () => { throw new Error('teardown boom') }
	const failed = await destroyLobs({ x: lob })
	assert.equal(failed, true, 'a throwing destroy() must be reported as a cleanup failure')
})

// scan-0030 #1: a Buffer/typed-array value (a RAW column) cannot contain a Lob, so destroyLobs
// must skip it instead of walking every byte index with an await each, and must still release a
// Lob found alongside it.
test('ora: destroyLobs skips Buffers/typed arrays but still destroys a Lob alongside (scan-0030 #1)', async () => {
	const destroys: string[] = []
	const lob = fakeLob()
	lob.destroy = () => { destroys.push('lob'); lob.emitClose() }
	const failed = await destroyLobs({ raw: Buffer.alloc(1024), lob })
	assert.equal(failed, false, 'a Buffer value is not a Lob and must not fail the teardown')
	assert.deepEqual(destroys, ['lob'], 'a Lob alongside a Buffer must still be destroyed')
})

// scan-0028 #1: a genuine Lob read failure in one streamed row must destroy the remaining
// fetched rows' descriptors instead of leaking them into the pooled session (the read error
// path is not an abort, so the destroy must not go through materializeRows' abort signal).
test('ora: a Lob read failure in one streamed row destroys the remaining fetched rows (scan-0028 #1)', async (t) => {
	let remainingDestroyed = 0
	const failingLob = fakeLob({ getData: async () => { throw new Error('read boom') } })
	const goodLob = fakeLob({ getData: async () => 'data' })
	goodLob.destroy = () => { remainingDestroyed += 1; goodLob.emitClose() }
	const cursor = {
		metaData: [{ name: 'A', dbTypeName: 'CLOB' }],
		getRows: async (): Promise<unknown[]> => [{ A: failingLob }, { A: goodLob }],
		close: async (): Promise<void> => {},
	}
	const fakeConn = {
		break: () => Promise.resolve(),
		close: () => Promise.resolve(),
		queryStream: () => { throw new Error('not a row query') },
		execute: () => Promise.resolve({ resultSet: undefined, rows: undefined, rowsAffected: 0, implicitResults: [cursor], outBinds: undefined }),
		commit: () => Promise.resolve(),
	}
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} }))
	const adapter = new OraAdapter({ kind: 'ora', host: 'h', port: 1521, service: 's', user: 'u', password: 'p' } as TConnOra)
	const events: { kind: string; error?: { kind?: string; message?: string } }[] = []
	await withTimeout(adapter.execStream('BEGIN RETURN_RESULT; END;', [], (e) => events.push(e)), 5000, 'execStream to settle')
	assert.equal(remainingDestroyed, 1, 'the remaining fetched row Lob must be destroyed exactly once')
	const fin = events.find((e) => e.kind === 'finish')
	assert.ok(fin, 'a finish event must be published')
	assert.equal(fin.error?.kind, 'query')
	assert.equal(fin.error?.message, 'read boom', 'the original read error must surface')
})

// scan-0028 #4: an implicit read failure must not leak the OUT/INOUT Lobs the block already
// returned: they are destroyed without reading before the read error surfaces.
test('ora: an implicit read failure destroys the returned OUT/INOUT Lobs (scan-0028 #4)', async (t) => {
	let outDestroyed = 0
	const outLob = fakeLob({ getData: async () => 'out-data' })
	outLob.destroy = () => { outDestroyed += 1; outLob.emitClose() }
	const cursor = {
		metaData: [{ name: 'A', dbTypeName: 'NUMBER' }],
		getRows: async (): Promise<unknown[]> => { throw new Error('implicit read boom') },
		close: async (): Promise<void> => {},
	}
	const fakeConn = {
		break: () => Promise.resolve(),
		close: () => Promise.resolve(),
		rollback: () => Promise.resolve(),
		commit: () => Promise.resolve(),
		execute: () => Promise.resolve({ resultSet: undefined, rows: undefined, rowsAffected: 0, implicitResults: [cursor], outBinds: { o: outLob } }),
	}
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} }))
	const adapter = new OraAdapter({ kind: 'ora', host: 'h', port: 1521, service: 's', user: 'u', password: 'p' } as TConnOra)
	const r = await withTimeout(adapter.execTxDynamic(async (exec) => { await exec('BEGIN NULL; END;', []) }), 5000, 'execTxDynamic to settle')
	assert.equal(r.ok, false)
	assert.equal(outDestroyed, 1, 'the returned OUT Lob must be destroyed exactly once')
	if (!r.ok) assert.match(r.error.message, /implicit read boom/, 'the original implicit read error must surface')
})

// scan-0030 #2: an abort that lands while the LAST implicit cursor is being closed must still
// release the OUT/INOUT Lobs (destroyed without reading) before the abort surfaces, otherwise
// they leak into the pooled session.
test('ora: an abort during the last implicit close releases the OUT Lobs (scan-0030 #2)', async (t) => {
	let cursorReadStarted = false
	let outReads = 0
	let outDestroyed = 0
	let resolveClose!: () => void
	const outLob = fakeLob({ getData: async () => { outReads += 1; return 'out-data' } })
	outLob.destroy = () => { outDestroyed += 1; outLob.emitClose() }
	const cursor = {
		metaData: [{ name: 'A', dbTypeName: 'NUMBER' }],
		getRows: async (): Promise<unknown[]> => { cursorReadStarted = true; return [{ A: 1 }] },
		close: () => new Promise<void>((resolve) => { resolveClose = resolve }),
	}
	const fakeConn = {
		break: () => Promise.resolve(),
		close: () => Promise.resolve(),
		rollback: () => Promise.resolve(),
		commit: () => Promise.resolve(),
		execute: () => Promise.resolve({ resultSet: undefined, rows: undefined, rowsAffected: 0, implicitResults: [cursor], outBinds: { o: outLob } }),
	}
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} }))
	const adapter = new OraAdapter({ kind: 'ora', host: '127.0.0.1', port: 1521, service: 'x', user: 'u', password: 'p' } as TConnOra)
	const controller = new AbortController()
	const p = adapter.execTxDynamic(async (exec) => {
		await exec('BEGIN RETURN_RESULT; END;', [])
	}, undefined, controller.signal)
	await waitUntil(() => cursorReadStarted, 5000, 'the implicit cursor read to start')
	controller.abort(new Error('cancel')) // the abort lands while the last cursor close is pending
	resolveClose() // the close then completes successfully
	const r = await withTimeout(p, 10000, 'execTxDynamic to settle')
	assert.equal(r.ok, false)
	assert.equal(outReads, 0, 'the OUT Lob must not be read (getData) on the abort path')
	await waitUntil(() => outDestroyed === 1, 5000, 'the OUT Lob to be destroyed before the abort surfaces')
})

// scan-0028 #3: a graceful close() that times out the bounded wait and is refused LATER must
// still drop the slot (keyed off the actual rejection), so a busy connection refused after the
// bounded wait does not leak into the pool.
test('ora: a graceful close that times out and later rejects drops the slot (scan-0028 #3)', async (t) => {
	let dropCalls = 0
	let gracefulCloses = 0
	let rejectGraceful!: (e: unknown) => void
	const fakeConn = {
		break: () => Promise.resolve(),
		close: (opts?: { drop?: boolean }) => {
			if (!opts?.drop) {
				gracefulCloses += 1
				// The graceful close hangs (times out the bounded wait) and is refused LATER.
				return new Promise((_, reject) => { rejectGraceful = reject })
			}
			dropCalls += 1
			return Promise.resolve()
		},
		queryStream: () => { throw new Error('not a row query') },
		execute: () => Promise.resolve({ resultSet: undefined, rows: undefined, rowsAffected: 1, implicitResults: undefined, outBinds: undefined }),
		commit: () => Promise.resolve(),
	}
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} }))
	const adapter = new OraAdapter({ kind: 'ora', host: 'h', port: 1521, service: 's', user: 'u', password: 'p' } as TConnOra)
	await withTimeout(adapter.execStream('UPDATE t SET x = 1', [], () => {}), 10000, 'execStream to settle (graceful close still pending)')
	assert.equal(gracefulCloses, 1, 'the graceful close must be attempted once')
	// boundedWait returned false after ORA_CLOSE_WAIT_FALLBACK_MS; deliver the late refusal.
	rejectGraceful(new Error('NJS-032: connection is busy'))
	await waitUntil(() => dropCalls === 1, 5000, 'the late-refused graceful close to drop the slot')
	assert.equal(dropCalls, 1, 'a late refusal of the graceful close must still drop the slot')
})
