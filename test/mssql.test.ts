import { test } from 'node:test'
import assert from 'node:assert/strict'
import { EventEmitter } from 'node:events'
import sql from 'mssql'
import { DbConnection } from '../src/index'
import { toSchema, duplicateColumnName, mssqlType, mssqlInput, MssqlAdapter, buildPoolConfig } from '../src/db/adapters/mssql'
import type { TConnMssql } from '../src/db/connection'
import { loadConnections, reachable, runDbSuite, connHost, connPort } from './helpers'

const conns = await loadConnections()
const conn = conns?.mssql ?? null
const skip = conn
	? ((await reachable(connHost(conn), connPort(conn))) ? false : 'mssql: host unreachable')
	: 'mssql: .connect.json missing'

runDbSuite('mssql', conn, 'SELECT :v AS v', (table) => ({
	create: `CREATE TABLE ${table} (id INT, name VARCHAR(20))`,
	insert: `INSERT INTO ${table} (id, name) VALUES (1, 'a')`,
	update: `UPDATE ${table} SET name = 'x' WHERE id = 1`,
	del: `DELETE FROM ${table} WHERE id = 1`,
	drop: `DROP TABLE ${table}`,
}), skip)

// Races a promise against a hard deadline and clears the timer once settled, so a stream
// (or any awaited step) that never finishes fails the test instead of hanging the suite,
// and leaves no timer behind after a successful race.
async function within(p: Promise<unknown>, ms: number, what: string): Promise<void> {
	let timer: ReturnType<typeof setTimeout> | undefined
	const deadline = new Promise<never>((_, reject) => {
		timer = setTimeout(() => reject(new Error(`${what} did not settle within ${ms}ms`)), ms)
	})
	try {
		await Promise.race([p, deadline])
	} finally {
		clearTimeout(timer)
	}
}

// A colon inside a string literal is text, not a parameter. ':v' inside the literal
// must stay verbatim (not rewritten to @v) while the separate :v outside is bound, so
// the query comes back with the literal intact and only the outer placeholder replaced.
// '12:30' would not catch a scanner that only rewrites :name with a letter-led name (:30
// is not a valid placeholder), so the literal itself carries a real placeholder name.
test('mssql: colon inside a string literal stays literal', { skip }, async (t) => {
	const db = new DbConnection(conn!)
	t.after(async () => { await db.close() })
	const r = await db.exec("SELECT 'keep :v literal' AS t, :v AS v", [{ name: 'v', value: 'hello' }])
	assert.equal(r.ok, true, r.ok ? '' : r.error.message)
	if (!r.ok) return
	const row = r.result[0]!.rows[0] as Record<string, unknown>
	assert.equal(row.t, 'keep :v literal')
	assert.equal(row.v, 'hello')
})

// review2 §3: mssql's recordset column carries the type constructor (sql.Int, ...),
// whose .name is the type name. The old code called c.type(), which builds a
// declaration object ({ type }) with no .name, so every column reported kind 'unknown'.
// Regression test against the real shape, no live database needed.
test('mssql: toSchema reads the type name from the constructor, not c.type()', () => {
	const Int = Object.defineProperty(function () { /* sql.Int constructor */ }, 'name', { value: 'Int' })
	const schema = toSchema({ id: { name: 'id', type: Int, length: 4, scale: undefined, precision: 10 } })
	assert.equal(schema[0]!.kind, 'Int')
	assert.equal(schema[0]!.name, 'id')
	assert.equal(schema[0]!.precision, 10)
})

// arrayRowMode hands metadata positionally (an array); the object and array forms
// must produce the same schema so the switch does not change column decoding.
test('mssql: toSchema accepts positional (arrayRowMode) metadata', () => {
	const Int = Object.defineProperty(function () { /* sql.Int constructor */ }, 'name', { value: 'Int' })
	const byObject = toSchema({ id: { name: 'id', type: Int, length: 4, scale: undefined, precision: 10 } })
	const byArray = toSchema([{ name: 'id', type: Int, length: 4, scale: undefined, precision: 10 }])
	assert.deepEqual(byArray, byObject)
	assert.equal(byArray[0]!.kind, 'Int')
	assert.equal(byArray[0]!.name, 'id')
})

// The object row contract cannot represent two columns sharing an alias, so the
// positional metadata is what lets the adapter reject the collision up front.
test('mssql: duplicateColumnName flags repeated aliases only from positional metadata', () => {
	assert.equal(duplicateColumnName([{ name: 'a' }, { name: 'b' }, { name: 'a' }]), 'a')
	assert.equal(duplicateColumnName([{ name: 'a' }, { name: 'b' }, { name: 'c' }]), undefined)
	// object-mode metadata has already collapsed the duplicate and cannot reveal it
	assert.equal(duplicateColumnName({ a: { name: 'a' }, b: { name: 'b' } }), undefined)
})

// execStream sets arrayRowMode (and stream) on the driver request so positional (array)
// metadata and rows can be decoded by column name and duplicate aliases stay visible; the
// positional row must come back as an object keyed by the metadata's names.
test('mssql: execStream sets arrayRowMode and decodes the positional row', async () => {
	class FakeRequest extends EventEmitter {
		stream = false
		arrayRowMode = false
		input(): void {}
		batch(): void {
			setImmediate(() => {
				this.emit('recordset', [
					{ name: 'id', type: sql.Int, length: 4, scale: undefined, precision: 10 },
					{ name: 'name', type: sql.NVarChar, length: 20, scale: undefined, precision: undefined },
				])
				this.emit('row', [1, 'a'])
				this.emit('done', { rowsAffected: [1] })
			})
		}
	}
	const req = new FakeRequest()
	const pool = { request: () => req }
	const adapter = new MssqlAdapter({ kind: 'mssql', server: 'x', auth: { kind: 'mssql', user: 'u', password: 'p' } })
	;(adapter as unknown as { _pool: unknown })._pool = { connect: async () => pool }
	const events: { kind: string; row?: unknown; error?: { message?: string } }[] = []
	await within(adapter.execStream('SELECT 1 AS id, 2 AS name', [], (e) => events.push(e)), 5_000, 'execStream to settle after done')

	assert.equal(req.arrayRowMode, true, 'execStream must set arrayRowMode on the request')
	assert.equal(req.stream, true, 'execStream must set stream on the request')
	const rows = events.filter((e) => e.kind === 'row')
	assert.equal(rows.length, 1, 'exactly one row is emitted')
	assert.deepEqual(rows[0]!.row, { id: 1, name: 'a' }, 'the positional row is decoded to an object keyed by column name')
	assert.deepEqual(events.map((e) => e.kind), ['schema', 'row', 'finish'], 'the journal is schema, row, finish')
	assert.equal(events[2]!.error, undefined, 'finish event must not have an error')
})

// With positional metadata the adapter can see two result columns sharing an alias and
// must reject the statement up front: one erroring finish, no schema and no row. No row
// is emitted here, so the duplicate must be caught from the recordset metadata alone - a
// row-driven check would pass even with a lazy implementation that only notices the clash
// on the first row.
test('mssql: execStream rejects duplicate aliases from positional metadata without a row', async () => {
	class FakeRequest extends EventEmitter {
		stream = false
		arrayRowMode = false
		input(): void {}
		cancel(): void {}
		batch(): void {
			setImmediate(() => {
				this.emit('recordset', [
					{ name: 'a', type: sql.Int, length: 4, scale: undefined, precision: 10 },
					{ name: 'a', type: sql.Int, length: 4, scale: undefined, precision: 10 },
				])
				this.emit('done', { rowsAffected: [1] })
			})
		}
	}
	const req = new FakeRequest()
	const pool = { request: () => req }
	const adapter = new MssqlAdapter({ kind: 'mssql', server: 'x', auth: { kind: 'mssql', user: 'u', password: 'p' } })
	;(adapter as unknown as { _pool: unknown })._pool = { connect: async () => pool }
	const events: { kind: string; row?: unknown; error?: { message?: string } }[] = []
	await within(adapter.execStream('SELECT 1 AS a, 2 AS a', [], (e) => events.push(e)), 5_000, 'execStream to settle after the duplicate-alias done')

	assert.equal(events.filter((e) => e.kind === 'row').length, 0, 'no row must be emitted for a duplicate alias')
	assert.equal(events.filter((e) => e.kind === 'schema').length, 0, 'no schema must be emitted for a duplicate alias')
	const finishes = events.filter((e) => e.kind === 'finish')
	assert.equal(finishes.length, 1, 'exactly one finish is emitted')
	assert.match(finishes[0]!.error?.message ?? '', /duplicate column name "a"/, 'the error names the duplicate alias')
})

// scan-0014 #7: onTopLevelDone must restore the driver's own `_setCurrentRequest` after the
// first capture and remove the tedious listeners it attached once the request completes.
// Without the restore a reused Request stacks a second wrapper on the next query (a second
// set of listeners double the rowsAffected count); without the removal the stale listeners
// accumulate and re-fire the callback for a subsequent query.
test('mssql: execStream restores _setCurrentRequest and drops tedious listeners after completion', async () => {
	class FakeRequest extends EventEmitter {
		stream = false
		arrayRowMode = false
		tedious!: EventEmitter
		_setCurrentRequest(_req: unknown): void {
			// the driver's own hook — a no-op in this fake
		}
		input(): void {}
		batch(): void {
			this.tedious = new EventEmitter()
			this._setCurrentRequest(this.tedious)
			setImmediate(() => {
				this.tedious.emit('done', 5)
				this.tedious.emit('requestCompleted')
				this.emit('done', { rowsAffected: [5] })
			})
		}
	}
	const req = new FakeRequest()
	const orig = req._setCurrentRequest
	const pool = { request: () => req }
	const adapter = new MssqlAdapter({ kind: 'mssql', server: 'x', auth: { kind: 'mssql', user: 'u', password: 'p' } })
	;(adapter as unknown as { _pool: unknown })._pool = { connect: async () => pool }
	const events: { kind: string; count?: number }[] = []
	await within(adapter.execStream('UPDATE t SET x = 1', [], (e) => events.push(e)), 5_000, 'execStream to settle after done')

	assert.equal(req._setCurrentRequest, orig, '_setCurrentRequest must be restored to the driver method')
	assert.equal(req.tedious.listenerCount('done'), 0, 'the tedious done listener must be removed after requestCompleted')
	assert.equal(req.tedious.listenerCount('doneInProc'), 0, 'doneInProc must be removed')
	assert.equal(req.tedious.listenerCount('doneProc'), 0, 'doneProc must be removed')
	assert.equal(req.tedious.listenerCount('requestCompleted'), 0, 'requestCompleted must be removed')
	const ra = events.filter((e) => e.kind === 'rowsAffected')
	assert.equal(ra.length, 1, 'exactly one rowsAffected is emitted (no duplicate from stale listeners)')
	assert.equal(ra[0]!.count, 5)
})

// scan-20261206-0004 #8: in the query() path the adapter saves the last doneInProc count and
// publishes it on the doneProc that closes the OUTER call (more === false). A nested
// procedure's own doneProc (more === true) must NOT flush: flushing on every doneProc would
// push the same inner count to the journal more than once (and, in a transaction, add it to
// rowsAffected more than once).
test('mssql: execStream query() flushes the saved count once, only on the outer doneProc (more=false)', async () => {
	class FakeRequest extends EventEmitter {
		stream = false
		arrayRowMode = false
		tedious!: EventEmitter
		_setCurrentRequest(_req: unknown): void {}
		input(): void {}
		query(): void {
			this.tedious = new EventEmitter()
			this._setCurrentRequest(this.tedious)
			setImmediate(() => {
				this.tedious.emit('doneInProc', 5)
				this.tedious.emit('doneProc', undefined, true)
				this.tedious.emit('doneProc', undefined, false)
				this.tedious.emit('requestCompleted')
				this.emit('done', { rowsAffected: [5] })
			})
		}
	}
	const req = new FakeRequest()
	const pool = { request: () => req }
	const adapter = new MssqlAdapter({ kind: 'mssql', server: 'x', auth: { kind: 'mssql', user: 'u', password: 'p' } })
	;(adapter as unknown as { _pool: unknown })._pool = { connect: async () => pool }
	const events: { kind: string; count?: number }[] = []
	await within(adapter.execStream('UPDATE t SET x = :v', [{ name: 'v', value: 1 }], (e) => events.push(e)), 5_000, 'execStream to settle after the outer doneProc')

	const ra = events.filter((e) => e.kind === 'rowsAffected')
	assert.equal(ra.length, 1, 'the saved count is flushed exactly once, on the outer doneProc only')
	assert.equal(ra[0]!.count, 5)
})

// scan-20261206-0004 #8: a NOCOUNT-suppressed statement emits doneInProc with no count; the
// saved counter from a nested statement must be CLEARED, not leaked as the suppressed
// statement's own. Otherwise the outer doneProc would flush the nested statement's count.
test('mssql: execStream query() clears the saved count on a NOCOUNT doneInProc (no spurious rowsAffected)', async () => {
	class FakeRequest extends EventEmitter {
		stream = false
		arrayRowMode = false
		tedious!: EventEmitter
		_setCurrentRequest(_req: unknown): void {}
		input(): void {}
		query(): void {
			this.tedious = new EventEmitter()
			this._setCurrentRequest(this.tedious)
			setImmediate(() => {
				this.tedious.emit('doneInProc', 7)
				this.tedious.emit('doneInProc')
				this.tedious.emit('doneProc', undefined, false)
				this.tedious.emit('requestCompleted')
				this.emit('done', { rowsAffected: [] })
			})
		}
	}
	const req = new FakeRequest()
	const pool = { request: () => req }
	const adapter = new MssqlAdapter({ kind: 'mssql', server: 'x', auth: { kind: 'mssql', user: 'u', password: 'p' } })
	;(adapter as unknown as { _pool: unknown })._pool = { connect: async () => pool }
	const events: { kind: string; count?: number }[] = []
	await within(adapter.execStream('UPDATE t SET x = :v', [{ name: 'v', value: 1 }], (e) => events.push(e)), 5_000, 'execStream to settle after the NOCOUNT outer doneProc')

	assert.equal(events.filter((e) => e.kind === 'rowsAffected').length, 0, 'a NOCOUNT statement must not publish a nested statement count')
})

// scan-20261206-0006 #7: a parameterised EXEC of a stored procedure also runs through the
// query() (sp_executesql) path, so it passes the old "single statement" check. But the
// procedure's own statements stream back as doneInProc, and the LAST numeric one may belong
// to a statement INSIDE the procedure, not the EXEC call itself — the `more` flag decides
// only WHEN to flush the saved count, not WHOSE it is. Publishing it would report the
// procedure's internal UPDATE as the outer call's rowsAffected. The fallback must therefore
// apply only to a recognised single DML statement and never publish a count for EXEC.
test('mssql: execStream query() does not publish a stored procedure internal count for EXEC', async () => {
	class FakeRequest extends EventEmitter {
		stream = false
		arrayRowMode = false
		tedious!: EventEmitter
		_setCurrentRequest(_req: unknown): void {}
		input(): void {}
		query(): void {
			this.tedious = new EventEmitter()
			this._setCurrentRequest(this.tedious)
			setImmediate(() => {
				this.tedious.emit('doneInProc', 3)                    // the procedure's internal UPDATE
				this.tedious.emit('doneProc', undefined, true)        // the procedure returned
				this.tedious.emit('doneProc', undefined, false)       // the outer EXEC call completed
				this.tedious.emit('requestCompleted')
				this.emit('done', { rowsAffected: [] })
			})
		}
	}
	const req = new FakeRequest()
	const pool = { request: () => req }
	const adapter = new MssqlAdapter({ kind: 'mssql', server: 'x', auth: { kind: 'mssql', user: 'u', password: 'p' } })
	;(adapter as unknown as { _pool: unknown })._pool = { connect: async () => pool }
	const events: { kind: string; count?: number; error?: unknown }[] = []
	await within(adapter.execStream('EXEC dbo.proc @id = :id', [{ name: 'id', value: 1 }], (e) => events.push(e)), 5_000, 'execStream to settle after the EXEC doneProc')

	assert.equal(events.filter((e) => e.kind === 'rowsAffected').length, 0, 'the procedure internal count must not be published as the outer call rowsAffected')
	const finishes = events.filter((e) => e.kind === 'finish')
	assert.equal(finishes.length, 1, 'exactly one finish ends the call')
	assert.equal(finishes[0]!.error, undefined, 'the finish must not report an error')
})

// scan-20261206-0007 #7: a parameterised DML whose statement begins with a WITH clause
// (`WITH c AS (…) UPDATE c SET …`) read the CTE list's first word as the statement's keyword,
// so the old isSingleDmlStatement returned false and the query() fallback never published the
// UPDATE's own rowsAffected. The main DML keyword must be read AFTER the CTE list.
test('mssql: execStream query() publishes rowsAffected for a CTE-wrapped DML', async () => {
	class FakeRequest extends EventEmitter {
		stream = false
		arrayRowMode = false
		tedious!: EventEmitter
		_setCurrentRequest(_req: unknown): void {}
		input(): void {}
		query(): void {
			this.tedious = new EventEmitter()
			this._setCurrentRequest(this.tedious)
			setImmediate(() => {
				this.tedious.emit('doneInProc', 5)
				this.tedious.emit('doneProc', undefined, false)
				this.tedious.emit('requestCompleted')
				this.emit('done', { rowsAffected: [5] })
			})
		}
	}
	const req = new FakeRequest()
	const pool = { request: () => req }
	const adapter = new MssqlAdapter({ kind: 'mssql', server: 'x', auth: { kind: 'mssql', user: 'u', password: 'p' } })
	;(adapter as unknown as { _pool: unknown })._pool = { connect: async () => pool }
	const events: { kind: string; count?: number }[] = []
	await within(adapter.execStream('WITH c AS (SELECT :id AS id) UPDATE c SET value = :v', [{ name: 'id', value: 1 }, { name: 'v', value: 2 }], (e) => events.push(e)), 5_000, 'execStream to settle after the CTE DML doneProc')

	const ra = events.filter((e) => e.kind === 'rowsAffected')
	assert.equal(ra.length, 1, 'the CTE-wrapped UPDATE must publish its own rowsAffected')
	assert.equal(ra[0]!.count, 5)
})

// The same WITH handling must NOT make a CTE-wrapped SELECT a single DML: a SELECT's
// rowsAffected equals its returned-row count (handled by the recordset), not a DML change
// count, so no fallback count may be flushed for it (WITH is not a DML keyword).
test('mssql: execStream query() does not publish a DML count for a CTE-wrapped SELECT', async () => {
	class FakeRequest extends EventEmitter {
		stream = false
		arrayRowMode = false
		tedious!: EventEmitter
		_setCurrentRequest(_req: unknown): void {}
		input(): void {}
		query(): void {
			this.tedious = new EventEmitter()
			this._setCurrentRequest(this.tedious)
			setImmediate(() => {
				this.tedious.emit('doneInProc', 1)
				this.tedious.emit('doneProc', undefined, false)
				this.tedious.emit('requestCompleted')
				this.emit('done', { rowsAffected: [1] })
			})
		}
	}
	const req = new FakeRequest()
	const pool = { request: () => req }
	const adapter = new MssqlAdapter({ kind: 'mssql', server: 'x', auth: { kind: 'mssql', user: 'u', password: 'p' } })
	;(adapter as unknown as { _pool: unknown })._pool = { connect: async () => pool }
	const events: { kind: string; count?: number }[] = []
	await within(adapter.execStream('WITH c AS (SELECT :id AS id) SELECT * FROM c', [{ name: 'id', value: 1 }], (e) => events.push(e)), 5_000, 'execStream to settle after the CTE SELECT doneProc')

	assert.equal(events.filter((e) => e.kind === 'rowsAffected').length, 0, 'a CTE-wrapped SELECT must not publish a DML rowsAffected')
})

// scan-20261206-0019 #1: a `--` line comment inside the CTE list (between `AS` and the
// subquery, or right after `WITH`) is copied through maskBlockComments verbatim — only block
// comments are masked — so skipNoise must skip it, or the CTE list is misread and the
// parameterised DML is not recognised as a single DML, losing its rowsAffected.
test('mssql: a -- comment inside the CTE list does not break single-DML detection', async () => {
	class FakeRequest extends EventEmitter {
		stream = false
		arrayRowMode = false
		tedious!: EventEmitter
		_setCurrentRequest(_req: unknown): void {}
		input(): void {}
		query(): void {
			this.tedious = new EventEmitter()
			this._setCurrentRequest(this.tedious)
			setImmediate(() => {
				this.tedious.emit('doneInProc', 4)
				this.tedious.emit('doneProc', undefined, false)
				this.tedious.emit('requestCompleted')
				this.emit('done', { rowsAffected: [4] })
			})
		}
	}
	const req = new FakeRequest()
	const pool = { request: () => req }
	const adapter = new MssqlAdapter({ kind: 'mssql', server: 'x', auth: { kind: 'mssql', user: 'u', password: 'p' } })
	;(adapter as unknown as { _pool: unknown })._pool = { connect: async () => pool }
	const events: { kind: string; count?: number }[] = []
	await within(adapter.execStream('WITH c AS -- keep this CTE\n(SELECT :id AS id) UPDATE c SET value = :v', [{ name: 'id', value: 1 }, { name: 'v', value: 2 }], (e) => events.push(e)), 5_000, 'execStream to settle after the commented CTE DML doneProc')

	const ra = events.filter((e) => e.kind === 'rowsAffected')
	assert.equal(ra.length, 1, 'the commented CTE-wrapped UPDATE must publish its own rowsAffected')
	assert.equal(ra[0]!.count, 4)
})

// scan-0014 #4: the recordset/row handlers must check `done` before touching the tracker, so
// a late event after the request has settled cannot flip the SELECT/DML boundary for the next
// reuse or append a spurious schema/row to the journal (the schema/row emit was already
// `done`-guarded; this locks the tracker ordering against a regression that moves the check
// back after the tracker update).
test('mssql: a late recordset/row after done emits nothing extra', async () => {
	class FakeRequest extends EventEmitter {
		stream = false
		arrayRowMode = false
		input(): void {}
		batch(): void {
			setImmediate(() => {
				this.emit('recordset', [{ name: 'id', type: sql.Int, length: 4, scale: undefined, precision: 10 }])
				this.emit('row', [1])
				this.emit('done', { rowsAffected: [1] })
				// Late events after the request has settled.
				this.emit('recordset', [{ name: 'late', type: sql.Int, length: 4, scale: undefined, precision: 10 }])
				this.emit('row', [99])
			})
		}
	}
	const req = new FakeRequest()
	const pool = { request: () => req }
	const adapter = new MssqlAdapter({ kind: 'mssql', server: 'x', auth: { kind: 'mssql', user: 'u', password: 'p' } })
	;(adapter as unknown as { _pool: unknown })._pool = { connect: async () => pool }
	const events: { kind: string }[] = []
	await within(adapter.execStream('SELECT 1 AS id', [], (e) => events.push(e)), 5_000, 'execStream to settle after done')

	assert.equal(events.filter((e) => e.kind === 'schema').length, 1, 'only the real recordset emits a schema')
	assert.equal(events.filter((e) => e.kind === 'row').length, 1, 'only the real row emits a row')
	assert.equal(events.filter((e) => e.kind === 'finish').length, 1, 'exactly one finish')
	assert.deepEqual(events.map((e) => e.kind), ['schema', 'row', 'finish'], 'the late events must not append to the journal')
})

// review2 §3 (group A): TDbParam.type forces a driver-native type instead of letting
// mssql infer it from the JS value (a Date becomes DateTime, losing sub-second precision;
// a long string becomes NVarChar). No live database needed.
test('mssql: mssqlType resolves a type name to its factory', () => {
	assert.equal(mssqlType('DateTime2').name, 'DateTime2')
	assert.equal(mssqlType('NVarChar').name, 'NVarChar')
})

test('mssql: mssqlType throws on an unknown type name', () => {
	assert.throws(() => mssqlType('NoSuchType'), /unknown param type: NoSuchType/)
})

test('mssql: a typed param passes the type as the second input argument', (t) => {
	const calls: [string, unknown, unknown][] = []
	const request = new sql.Request()
	t.mock.method(request, 'input', (name: string, a?: unknown, b?: unknown): void => { calls.push([name, a, b]) })
	mssqlInput(request, { name: 'ts', value: new Date(), type: 'DateTime2' })
	mssqlInput(request, { name: 's', value: 'hello' })
	assert.equal(calls.length, 2)
	assert.equal(calls[0]![0], 'ts')
	assert.equal((calls[0]![1] as { name: string }).name, 'DateTime2')
	assert.ok(calls[0]![2] instanceof Date)
	assert.equal(calls[1]![0], 's')
	assert.equal(calls[1]![1], 'hello')
	assert.equal(calls[1]![2], undefined)
})

// review2 §3 (group A): out/inout binds are Oracle-only; the other adapters reject the
// direction rather than silently binding an undefined value and inserting NULL.
test('mssql: an out param is rejected', () => {
	const request = new sql.Request()
	assert.throws(
		() => mssqlInput(request, { name: 'x', value: 1, type: 'Int', direction: 'out' }),
		/mssql: out parameters are not supported/,
	)
})

// review29 #11: buildPoolConfig sets `port` only when the caller gave one. mssql parses
// server='host\instance' into options.instanceName and tedious throws 'Port and instanceName
// are mutually exclusive' when a port is present, so a defaulted 1433 would break named
// instances. Leaving the key off lets the driver apply its own 1433 default. No live DB.
test('mssql: buildPoolConfig omits port unless it is given (named instance)', () => {
	const auth = { kind: 'mssql', user: 'u', password: 'p' } as const
	const named = buildPoolConfig({ kind: 'mssql', server: 'host\\inst', auth } as TConnMssql)
	assert.equal(named.server, 'host\\inst')
	assert.ok(!('port' in named), 'no port key when p.port is undefined')
	const withPort = buildPoolConfig({ kind: 'mssql', server: 'host', port: 18201, auth } as TConnMssql)
	assert.equal(withPort.port, 18201)
})

// review29 #12: force-release must exclude the connection from re-issuance BEFORE handing
// the borrow back. Tearing the socket only after release() would let a waiting borrower
// receive the live session still carrying the unfinished transaction. Without a socket the
// connection itself is closed instead of the borrow being released unconditionally.
test('mssql: force-release tears the socket down before releasing the borrow', async () => {
	const origPool = sql.ConnectionPool
	const origTx = sql.Transaction
	const order: string[] = []
	const conn = { socket: { destroy: () => { order.push('destroy') } } }
	class FakePool {
		constructor(_c: unknown) { /* type the mock from the real constructor */ }
		on() { /* swallow the pool-level error re-emit */ }
		connect() { return Promise.resolve(this) }
		acquire(_r: unknown, cb: (err: unknown, c?: unknown) => void) { cb(null, conn) }
		release(c: unknown) { assert.equal(c, conn); order.push('release') }
		close() { return Promise.resolve() }
		request() { return new EventEmitter() as never }
	}
	class FakeTx {
		_acquiredConnection = conn
		begin() { return Promise.resolve(this) }
		rollback() { return Promise.resolve() }
		commit() { return Promise.resolve() }
		request() { return new EventEmitter() as never }
	}
	try {
		;(sql as unknown as { ConnectionPool: typeof sql.ConnectionPool }).ConnectionPool = FakePool as unknown as typeof sql.ConnectionPool
		;(sql as unknown as { Transaction: typeof sql.Transaction }).Transaction = FakeTx as unknown as typeof sql.Transaction
		const adapter = new MssqlAdapter({ kind: 'mssql', server: 'x', auth: { kind: 'mssql', user: 'u', password: 'p' } })
		const ac = new AbortController()
		let started!: () => void
		const startedP = new Promise<void>((r) => { started = r })
		const run = adapter.execTxDynamic(async () => { started(); await new Promise<never>(() => {}) }, undefined, ac.signal)
		await startedP
		ac.abort()
		await within(run, 5_000, 'execTxDynamic to settle after the abort')
		assert.deepEqual(order, ['destroy', 'release'], 'destroy the socket before releasing the borrow')
	} finally {
		;(sql as unknown as { ConnectionPool: typeof sql.ConnectionPool }).ConnectionPool = origPool
		;(sql as unknown as { Transaction: typeof sql.Transaction }).Transaction = origTx
	}
})

test('mssql: force-release closes the connection itself when there is no socket', async () => {
	const origPool = sql.ConnectionPool
	const origTx = sql.Transaction
	const order: string[] = []
	const conn = { close: () => { order.push('close') } }
	class FakePool {
		constructor(_c: unknown) {}
		on() {}
		connect() { return Promise.resolve(this) }
		acquire(_r: unknown, cb: (err: unknown, c?: unknown) => void) { cb(null, conn) }
		release(c: unknown) { assert.equal(c, conn); order.push('release') }
		close() { return Promise.resolve() }
		request() { return new EventEmitter() as never }
	}
	class FakeTx {
		_acquiredConnection = conn
		begin() { return Promise.resolve(this) }
		rollback() { return Promise.resolve() }
		commit() { return Promise.resolve() }
		request() { return new EventEmitter() as never }
	}
	try {
		;(sql as unknown as { ConnectionPool: typeof sql.ConnectionPool }).ConnectionPool = FakePool as unknown as typeof sql.ConnectionPool
		;(sql as unknown as { Transaction: typeof sql.Transaction }).Transaction = FakeTx as unknown as typeof sql.Transaction
		const adapter = new MssqlAdapter({ kind: 'mssql', server: 'x', auth: { kind: 'mssql', user: 'u', password: 'p' } })
		const ac = new AbortController()
		let started!: () => void
		const startedP = new Promise<void>((r) => { started = r })
		const run = adapter.execTxDynamic(async () => { started(); await new Promise<never>(() => {}) }, undefined, ac.signal)
		await startedP
		ac.abort()
		await within(run, 5_000, 'execTxDynamic to settle after the abort')
		assert.deepEqual(order, ['close', 'release'], 'close the connection before releasing the borrow')
	} finally {
		;(sql as unknown as { ConnectionPool: typeof sql.ConnectionPool }).ConnectionPool = origPool
		;(sql as unknown as { Transaction: typeof sql.Transaction }).Transaction = origTx
	}
})

// review29 #13: when a callback throws while an exec() is still streaming, the catch waits
// for the in-flight requests to settle before rolling back. If the watchdog forces the
// teardown during that wait, the torn-down error must surface (not the callback's own) - the
// same re-check the fire-and-forget branch already does.
test('mssql: a watchdog teardown during the settle wait wins over the callback error', async (t) => {
	const origPool = sql.ConnectionPool
	const origTx = sql.Transaction
	const origReq = sql.Request
	let watchdog: (() => void) | undefined
	t.mock.method(globalThis, 'setTimeout', (fn: () => void, _delay = 0) => {
		watchdog = fn
		return { unref() {} } as unknown as ReturnType<typeof setTimeout>
	})
	t.mock.method(globalThis, 'clearTimeout', () => {})
	class FakeRequest extends EventEmitter {
		stream = false
		arrayRowMode = false
		input(): void {}
		batch(): Promise<void> { return Promise.resolve() } // never emits done: the statement hangs
	}
	class FakePool {
		constructor(_c: unknown) {}
		on() {}
		connect() { return Promise.resolve(this) }
		acquire(_r: unknown, cb: (err: unknown, c?: unknown) => void) { cb(null, undefined) }
		release() {}
		close() { return Promise.resolve() }
		request() { return new FakeRequest() }
	}
	class FakeTx {
		begin() { return Promise.resolve(this) }
		rollback() { return Promise.resolve() }
		commit() { return Promise.resolve() }
		request() { return new FakeRequest() }
	}
	try {
		;(sql as unknown as { ConnectionPool: typeof sql.ConnectionPool }).ConnectionPool = FakePool as unknown as typeof sql.ConnectionPool
		;(sql as unknown as { Transaction: typeof sql.Transaction }).Transaction = FakeTx as unknown as typeof sql.Transaction
		;(sql as unknown as { Request: typeof sql.Request }).Request = FakeRequest as unknown as typeof sql.Request
		const adapter = new MssqlAdapter({ kind: 'mssql', server: 'x', auth: { kind: 'mssql', user: 'u', password: 'p' } })
		const run = adapter.execTxDynamic(async (exec) => {
			void exec('SELECT 1 AS x', []) // fire-and-forget: hangs until the watchdog fires
			throw new Error('callback boom')
		})
		// Let the callback throw reach the catch and suspend it in the allSettled wait.
		for (let i = 0; i < 10 && watchdog === undefined; i++) await new Promise<void>((r) => setImmediate(r))
		assert.ok(watchdog, 'the exec watchdog must be armed')
		// Flush the microtasks that carry the throw into the catch's allSettled.
		await new Promise<void>((r) => setImmediate(r))
		await new Promise<void>((r) => setImmediate(r))
		watchdog!() // fire while the catch is suspended in allSettled
		const res = await run
		assert.equal(res.ok, false)
		if (res.ok) return
		assert.equal(res.error.kind, 'query')
		assert.match(res.error.message ?? '', /no activity from the driver/)
		assert.doesNotMatch(res.error.message ?? '', /callback boom/)
	} finally {
		;(sql as unknown as { ConnectionPool: typeof sql.ConnectionPool }).ConnectionPool = origPool
		;(sql as unknown as { Transaction: typeof sql.Transaction }).Transaction = origTx
		;(sql as unknown as { Request: typeof sql.Request }).Request = origReq
	}
})

// review2 4.4: pool() must keep one ConnectionPool across calls, and a failed connect()
// must not strand it - the next call reconnects on the same pool. mssql's ConnectionPool
// serializes concurrent connect() calls on an internal stack, so there is no create race
// here (unlike the ora pool). This pins the adapter's own behaviour: one pool, and
// connect() is tried again after a rejection.
test('mssql: a failed connect reconnects on the same pool (public execStream)', async () => {
	const orig = sql.ConnectionPool
	let created = 0
	let connects = 0
	// The configs the adapter hands to each ConnectionPool constructor: the mock must
	// receive the caller's connection config, or it would pass while a real pool silently
	// fell back to defaults.
	const poolConfigs: Array<ConstructorParameters<typeof sql.ConnectionPool>[0]> = []
	class FakeRequest extends EventEmitter {
		stream = false
		input(): void {}
		batch(): void {
			setImmediate(() => { this.emit('done', { rowsAffected: [] }) })
		}
	}
	class FakePool {
		// Type the mock's constructor from the real driver (ConstructorParameters<typeof
		// sql.ConnectionPool>) so a change in mssql's constructor signature fails here at
		// compile time instead of hiding behind the substitution cast below.
		constructor(...args: ConstructorParameters<typeof sql.ConnectionPool>) {
			created += 1
			poolConfigs.push(args[0])
		}
		on() { /* swallow the pool-level error re-emit */ }
		connect() {
			connects += 1
			return connects === 1 ? Promise.reject(new Error('login failed')) : Promise.resolve(this)
		}
		request() { return new FakeRequest() }
		close() { return Promise.resolve() }
	}
	try {
		// The substitution cast is confined to this single boundary line (and the matching
		// restore below): everything else is typed against the real driver's constructor.
		;(sql as unknown as { ConnectionPool: typeof sql.ConnectionPool }).ConnectionPool = FakePool as unknown as typeof sql.ConnectionPool
		const adapter = new MssqlAdapter({ kind: 'mssql', server: 'x', auth: { kind: 'mssql', user: 'u', password: 'p' } })
		const first: { kind: string; error?: { message?: string } }[] = []
		await within(adapter.execStream('SELECT 1 AS x', [], (e) => first.push(e)), 5_000, 'execStream to settle after the failed connect')
		assert.equal(first.length, 1, 'a failed connect ends with exactly one finish')
		assert.equal(first[0]!.kind, 'finish')
		assert.match(first[0]!.error?.message ?? '', /login failed/)

		// The second call must reuse the same pool (created stays 1) and reconnect on it.
		const second: { kind: string; error?: { message?: string } }[] = []
		await within(adapter.execStream('SELECT 1 AS x', [], (e) => second.push(e)), 5_000, 'execStream to settle after the retried connect')
		assert.equal(second[second.length - 1]!.kind, 'finish')
		assert.equal(second[second.length - 1]!.error, undefined, 'the retried connect succeeds')

		assert.equal(created, 1, 'one ConnectionPool across both calls')
		assert.equal(connects, 2, 'connect() is tried again after the rejection')

		// The pool must be built from the caller's config object, not from defaults: a mock
		// that ignored its constructor argument would pass while a real pool dropped the
		// server the caller asked for.
		assert.equal(poolConfigs.length, 1, 'the pool is constructed exactly once')
		const cfg = poolConfigs[0]
		if (typeof cfg !== 'object' || cfg === null) {
			assert.fail('the pool must be built from a config object, not a connection string')
		}
		assert.equal(cfg.server, 'x', 'the pool is built from the connection config')
	} finally {
		;(sql as unknown as { ConnectionPool: typeof sql.ConnectionPool }).ConnectionPool = orig
	}
})

// review3 §2.5: rowsAffected is one entry per statement. The old code read only [0] and
// only when no recordset had been seen, so INSERT; UPDATE reported a single count and
// SELECT; UPDATE dropped the DML count entirely. Each DML statement must be its own result.
test('mssql: a multi-statement DML batch reports one result per statement', async () => {
	class FakeRequest extends EventEmitter {
		stream = false
		input(): void {}
		// The adapter hooks _setCurrentRequest to read TOP-LEVEL `done` counts from the
		// tedious request; the fake must hand one through so the hook attaches.
		_setCurrentRequest(_req: unknown): void {}
		batch(): void {
			const tedious = new EventEmitter()
			this._setCurrentRequest(tedious)
			setImmediate(() => {
				tedious.emit('done', 5)
				tedious.emit('done', 7)
				this.emit('done', { rowsAffected: [5, 7] })
			})
		}
	}
	const req = new FakeRequest()
	const pool = { request: () => req }
	const adapter = new MssqlAdapter({ kind: 'mssql', server: 'x', auth: { kind: 'mssql', user: 'u', password: 'p' } })
	;(adapter as unknown as { _pool: unknown })._pool = { connect: async () => pool }
	const events: { kind: string; count?: number; error?: { message?: string } }[] = []
	await within(adapter.execStream('INSERT INTO a VALUES (1); UPDATE b SET x = 2', [], (e) => events.push(e)), 5_000, 'execStream to settle after the DML batch done')
	// Each DML statement must be its own result, in statement order. Separate per-kind
	// counts cannot prove that: a journal of schema → schema → rowsAffected(5) →
	// rowsAffected(7) → finish (both DML counts bunched after the schemas) would pass
	// them. Compare the whole ordered journal so the interleaving is pinned, not just
	// the counts and the schema total.
	assert.deepEqual(
		events.map((e) => (e.kind === 'rowsAffected' ? `rowsAffected(${e.count})` : e.kind)),
		['schema', 'rowsAffected(5)', 'schema', 'rowsAffected(7)', 'finish'],
		'each DML statement emits its own schema then its rowsAffected, in order',
	)
	const finishes = events.filter((e) => e.kind === 'finish')
	assert.equal(finishes.length, 1, 'exactly one finish must end the batch')
	assert.equal(finishes[0]!.error, undefined, 'the finish must not report an error')
	assert.equal(events[events.length - 1]!.kind, 'finish', 'the finish must be the final event in the journal')
})

// scan-0015 #8 (regression): the old adapter submitted parameterless SQL via query()
// (sp_executesql), where tedious emits NO top-level `done` — a multi-statement batch
// arrives as a stream of doneInProc (trigger and statement alike, `more` always true) and
// a single trailing doneProc. The adapter could only remember the LAST doneInProc, so two
// UPDATEs affecting 2 and 3 rows reported 3 (the first count was lost). The fake models
// BOTH driver shapes — batch() (execSqlBatch, one top-level `done` per statement, the path
// the adapter now takes) and query() (the conflated doneInProc stream) — so the test fails
// on the old submission and passes on the new one.
test('mssql: a parameterless multi-statement DML batch reports every count, not the last', async () => {
	class FakeRequest extends EventEmitter {
		stream = false
		input(): void {}
		_setCurrentRequest(_req: unknown): void {}
		batch(): void {
			const tedious = new EventEmitter()
			this._setCurrentRequest(tedious)
			setImmediate(() => {
				tedious.emit('done', 2) // first UPDATE: affected 2
				tedious.emit('done', 3) // second UPDATE: affected 3
				this.emit('done', { rowsAffected: [2, 3] })
			})
		}
		query(): void {
			// The pre-fix sp_executesql stream: both statements conflated into doneInProc.
			const tedious = new EventEmitter()
			this._setCurrentRequest(tedious)
			setImmediate(() => {
				tedious.emit('doneInProc', 2)
				tedious.emit('doneInProc', 3)
				tedious.emit('doneProc')
				this.emit('done', { rowsAffected: [3] })
			})
		}
	}
	const req = new FakeRequest()
	const pool = { request: () => req }
	const adapter = new MssqlAdapter({ kind: 'mssql', server: 'x', auth: { kind: 'mssql', user: 'u', password: 'p' } })
	;(adapter as unknown as { _pool: unknown })._pool = { connect: async () => pool }
	const events: { kind: string; count?: number; error?: { message?: string } }[] = []
	await within(adapter.execStream('UPDATE a SET x = 1; UPDATE b SET y = 2', [], (e) => events.push(e)), 5_000, 'execStream to settle after the two-UPDATE batch done')
	const affected = events.filter((e) => e.kind === 'rowsAffected').map((e) => e.count)
	assert.deepEqual(affected, [2, 3], 'both UPDATE counts are reported, in statement order')
	const finishes = events.filter((e) => e.kind === 'finish')
	assert.equal(finishes.length, 1, 'exactly one finish must end the batch')
	assert.equal(finishes[0]!.error, undefined, 'the finish must not report an error')
})

// review3 §2.5 (mixed batch): a SELECT entry in rowsAffected is its returned-row count
// (number), not undefined; the row events already emitted it, so only the trailing UPDATE
// count becomes a separate DML result.
test('mssql: a mixed SELECT; UPDATE batch keeps the DML result', async () => {
	class FakeRequest extends EventEmitter {
		stream = false
		input(): void {}
		_setCurrentRequest(_req: unknown): void {}
		batch(): void {
			const tedious = new EventEmitter()
			this._setCurrentRequest(tedious)
			setImmediate(() => {
				this.emit('recordset', [{ name: 'v', type: sql.Int, length: 4, scale: undefined, precision: 10 }])
				this.emit('row', [1])
				tedious.emit('done', 1) // SELECT: returned 1 row
				tedious.emit('done', 3) // UPDATE: affected 3
				this.emit('done', { rowsAffected: [1, 3] })
			})
		}
	}
	const req = new FakeRequest()
	const pool = { request: () => req }
	const adapter = new MssqlAdapter({ kind: 'mssql', server: 'x', auth: { kind: 'mssql', user: 'u', password: 'p' } })
	;(adapter as unknown as { _pool: unknown })._pool = { connect: async () => pool }
	const events: { kind: string; count?: number; error?: { message?: string } }[] = []
	await within(adapter.execStream('SELECT v FROM t; UPDATE b SET x = 2', [], (e) => events.push(e)), 5_000, 'execStream to settle after the mixed SELECT; UPDATE done')
	const affected = events.filter((e) => e.kind === 'rowsAffected').map((e) => e.count)
	assert.deepEqual(affected, [3])
	const finishes = events.filter((e) => e.kind === 'finish')
	assert.equal(finishes.length, 1, 'exactly one finish must end the batch')
	assert.equal(finishes[0]!.error, undefined, 'the finish must not report an error')
	assert.equal(events[events.length - 1]!.kind, 'finish', 'the finish must be the final event in the journal')
})

// review5 §2.3: under SET NOCOUNT ON a SELECT emits no rowsaffected, so a following
// DML's count arrives while inSelect is still open. It must surface as a DML result,
// not be eaten as the SELECT's own (suppressed) row count.
test('mssql: a NOCOUNT-suppressed SELECT does not eat the following DML count', async () => {
	class FakeRequest extends EventEmitter {
		stream = false
		input(): void {}
		_setCurrentRequest(_req: unknown): void {}
		batch(): void {
			const tedious = new EventEmitter()
			this._setCurrentRequest(tedious)
			setImmediate(() => {
				this.emit('recordset', [{ name: 'v', type: sql.Int, length: 4, scale: undefined, precision: 10 }])
				this.emit('row', [1])
				// SELECT's count suppressed by SET NOCOUNT ON — only the UPDATE emits one
				tedious.emit('done', 3)
				this.emit('done', { rowsAffected: [3] })
			})
		}
	}
	const req = new FakeRequest()
	const pool = { request: () => req }
	const adapter = new MssqlAdapter({ kind: 'mssql', server: 'x', auth: { kind: 'mssql', user: 'u', password: 'p' } })
	;(adapter as unknown as { _pool: unknown })._pool = { connect: async () => pool }
	const events: { kind: string; count?: number; error?: { message?: string } }[] = []
	await within(adapter.execStream('SET NOCOUNT ON; SELECT v FROM t; SET NOCOUNT OFF; UPDATE b SET x = 2', [], (e) => events.push(e)), 5_000, 'execStream to settle after the NOCOUNT-suppressed SELECT done')
	const affected = events.filter((e) => e.kind === 'rowsAffected').map((e) => e.count)
	assert.deepEqual(affected, [3])
	const finishes = events.filter((e) => e.kind === 'finish')
	assert.equal(finishes.length, 1, 'exactly one finish must end the batch')
	assert.equal(finishes[0]!.error, undefined, 'the finish must not report an error')
	assert.equal(events[events.length - 1]!.kind, 'finish', 'the finish must be the final event in the journal')
})

// review5 §2.3 (equal counts): the NOCOUNT test above only proves the DML surfaces when
// the SELECT's returned-row count (1) differs from the UPDATE's count (3). The hard case
// is when they collide: a NOCOUNT-suppressed SELECT returns 1 row with no rowsaffected,
// and the following UPDATE affects exactly 1 row, so the tracker sees a single
// rowsaffected(1) that is numerically indistinguishable from the SELECT's own (suppressed)
// row count. The adapter resolves it to the SELECT — the documented accepted edge — so no
// DML result is emitted. Pinning this makes the resolution an explicit, reviewed decision.
test('mssql: a NOCOUNT SELECT whose row count equals the following DML resolves to the SELECT', async () => {
	class FakeRequest extends EventEmitter {
		stream = false
		input(): void {}
		_setCurrentRequest(_req: unknown): void {}
		batch(): void {
			const tedious = new EventEmitter()
			this._setCurrentRequest(tedious)
			setImmediate(() => {
				this.emit('recordset', [{ name: 'v', type: sql.Int, length: 4, scale: undefined, precision: 10 }])
				this.emit('row', [1])
				// SET NOCOUNT ON suppressed the SELECT's count; the UPDATE affects
				// exactly one row, the same count the SELECT returned.
				tedious.emit('done', 1)
				this.emit('done', { rowsAffected: [1] })
			})
		}
	}
	const req = new FakeRequest()
	const pool = { request: () => req }
	const adapter = new MssqlAdapter({ kind: 'mssql', server: 'x', auth: { kind: 'mssql', user: 'u', password: 'p' } })
	;(adapter as unknown as { _pool: unknown })._pool = { connect: async () => pool }
	const events: { kind: string; count?: number; error?: { message?: string } }[] = []
	await within(adapter.execStream('SET NOCOUNT ON; SELECT v FROM t; SET NOCOUNT OFF; UPDATE b SET x = 2', [], (e) => events.push(e)), 5_000, 'execStream to settle after the equal-count NOCOUNT done')
	const affected = events.filter((e) => e.kind === 'rowsAffected').map((e) => e.count)
	assert.deepEqual(affected, [], 'the colliding count resolves to the SELECT, not a DML result')
	assert.deepEqual(events.map((e) => e.kind), ['schema', 'row', 'finish'])
	assert.equal(events[2]!.error, undefined, 'the finish event must not report an error')
})

// review3 §2.5: a lone SELECT must not emit a spurious empty-schema DML result - its
// rowsAffected entry is the returned-row count and the rows already went out as 'row'.
test('mssql: a lone SELECT emits no DML result', async () => {
	class FakeRequest extends EventEmitter {
		stream = false
		input(): void {}
		_setCurrentRequest(_req: unknown): void {}
		batch(): void {
			const tedious = new EventEmitter()
			this._setCurrentRequest(tedious)
			setImmediate(() => {
				this.emit('recordset', [{ name: 'v', type: sql.Int, length: 4, scale: undefined, precision: 10 }])
				this.emit('row', [1])
				tedious.emit('done', 1) // SELECT: returned 1 row
				this.emit('done', { rowsAffected: [1] })
			})
		}
	}
	const req = new FakeRequest()
	const pool = { request: () => req }
	const adapter = new MssqlAdapter({ kind: 'mssql', server: 'x', auth: { kind: 'mssql', user: 'u', password: 'p' } })
	;(adapter as unknown as { _pool: unknown })._pool = { connect: async () => pool }
	const events: { kind: string; count?: number; error?: { message?: string } }[] = []
	await within(adapter.execStream('SELECT v FROM t', [], (e) => events.push(e)), 5_000, 'execStream to settle after the lone SELECT done')
	assert.deepEqual(events.map((e) => e.kind), ['schema', 'row', 'finish'])
	assert.equal(events[2]!.error, undefined, 'the finish event must not report an error')
})

// review4 §2.1: the old code matched `done.rowsAffected` entries to SELECT row counts by
// value, so an UPDATE whose affected count equalled a SELECT's returned-row count was
// dropped (or a DML that ran before a SELECT was misattributed to it). The per-statement
// `rowsaffected` order keeps both, in statement order.
test('mssql: UPDATE; SELECT with equal counts keeps both results in order', async () => {
	class FakeRequest extends EventEmitter {
		stream = false
		input(): void {}
		_setCurrentRequest(_req: unknown): void {}
		batch(): void {
			const tedious = new EventEmitter()
			this._setCurrentRequest(tedious)
			setImmediate(() => {
				tedious.emit('done', 2) // UPDATE: affected 2, no recordset
				this.emit('recordset', [{ name: 'v', type: sql.Int, length: 4, scale: undefined, precision: 10 }])
				this.emit('row', [1])
				this.emit('row', [2])
				tedious.emit('done', 2) // SELECT: returned 2 rows
				this.emit('done', { rowsAffected: [2, 2] })
			})
		}
	}
	const req = new FakeRequest()
	const pool = { request: () => req }
	const adapter = new MssqlAdapter({ kind: 'mssql', server: 'x', auth: { kind: 'mssql', user: 'u', password: 'p' } })
	;(adapter as unknown as { _pool: unknown })._pool = { connect: async () => pool }
	const events: { kind: string; count?: number; error?: { message?: string } }[] = []
	await within(adapter.execStream('UPDATE b SET x = 2; SELECT v FROM t', [], (e) => events.push(e)), 5_000, 'execStream to settle after the UPDATE; SELECT done')
	const affected = events.filter((e) => e.kind === 'rowsAffected').map((e) => e.count)
	assert.deepEqual(affected, [2])
	assert.deepEqual(events.map((e) => e.kind), ['schema', 'rowsAffected', 'schema', 'row', 'row', 'finish'])
	const finishes = events.filter((e) => e.kind === 'finish')
	assert.equal(finishes.length, 1, 'exactly one finish must end the batch')
	assert.equal(finishes[0]!.error, undefined, 'the finish must not report an error')
})

// review4 §2.1: DML results must be emitted in statement order, not bunched after every
// SELECT at `done`. SELECT; UPDATE; SELECT emits the DML count between the two SELECTs.
test('mssql: SELECT; UPDATE; SELECT keeps the DML result in statement order', async () => {
	class FakeRequest extends EventEmitter {
		stream = false
		input(): void {}
		_setCurrentRequest(_req: unknown): void {}
		batch(): void {
			const tedious = new EventEmitter()
			this._setCurrentRequest(tedious)
			setImmediate(() => {
				this.emit('recordset', [{ name: 'v', type: sql.Int, length: 4, scale: undefined, precision: 10 }])
				this.emit('row', [1])
				tedious.emit('done', 1) // SELECT 1
				tedious.emit('done', 2) // UPDATE
				this.emit('recordset', [{ name: 'v', type: sql.Int, length: 4, scale: undefined, precision: 10 }])
				this.emit('row', [9])
				tedious.emit('done', 1) // SELECT 2
				this.emit('done', { rowsAffected: [1, 2, 1] })
			})
		}
	}
	const req = new FakeRequest()
	const pool = { request: () => req }
	const adapter = new MssqlAdapter({ kind: 'mssql', server: 'x', auth: { kind: 'mssql', user: 'u', password: 'p' } })
	;(adapter as unknown as { _pool: unknown })._pool = { connect: async () => pool }
	const events: { kind: string; count?: number; error?: { message?: string } }[] = []
	await within(adapter.execStream('SELECT v FROM t; UPDATE b SET x = 2; SELECT v FROM t', [], (e) => events.push(e)), 5_000, 'execStream to settle after the SELECT; UPDATE; SELECT done')
	const affected = events.filter((e) => e.kind === 'rowsAffected').map((e) => e.count)
	assert.deepEqual(affected, [2])
	assert.deepEqual(events.map((e) => e.kind), ['schema', 'row', 'schema', 'rowsAffected', 'schema', 'row', 'finish'])
	const finishes = events.filter((e) => e.kind === 'finish')
	assert.equal(finishes.length, 1, 'exactly one finish must end the batch')
	assert.equal(finishes[0]!.error, undefined, 'the finish must not report an error')
})

// #12 (scan-0013): with NOCOUNT OFF SQL Server emits a separate DONEINPROC counter for
// DML inside a trigger. A parameterless statement is submitted via batch() (execSqlBatch),
// where tedious emits a top-level `done` for the UPDATE itself and a `doneInProc` for the
// trigger's nested INSERT — the trigger's counter precedes the statement's. The adapter
// reads the top-level `done` and drops the trigger's `doneInProc`, so the stream must
// report ONE rowsAffected(1) — not two results summing to 2.
test('mssql: a trigger DML counter is not added to the top-level rowsAffected', async () => {
	class FakeRequest extends EventEmitter {
		stream = false
		input(): void {}
		_setCurrentRequest(_req: unknown): void {}
		batch(): void {
			const tedious = new EventEmitter()
			this._setCurrentRequest(tedious)
			setImmediate(() => {
				tedious.emit('doneInProc', 1) // trigger: logged 1 row (nested, precedes the statement)
				tedious.emit('done', 1)       // UPDATE: affected 1 row (top-level `done`)
				this.emit('done', { rowsAffected: [1, 1] })
			})
		}
	}
	const req = new FakeRequest()
	const pool = { request: () => req }
	const adapter = new MssqlAdapter({ kind: 'mssql', server: 'x', auth: { kind: 'mssql', user: 'u', password: 'p' } })
	;(adapter as unknown as { _pool: unknown })._pool = { connect: async () => pool }
	const events: { kind: string; count?: number; error?: { message?: string } }[] = []
	await within(adapter.execStream('UPDATE t SET x = 1', [], (e) => events.push(e)), 5_000, 'execStream to settle after the trigger-laden UPDATE done')
	assert.deepEqual(
		events.map((e) => (e.kind === 'rowsAffected' ? `rowsAffected(${e.count})` : e.kind)),
		['schema', 'rowsAffected(1)', 'finish'],
		'the trigger counter is dropped and only the top-level UPDATE is reported',
	)
})

// #12 (scan-0013, parameterised): a parameterised UPDATE still runs through query()
// (sp_executesql), where the trigger's INSERT and the UPDATE itself BOTH arrive as
// doneInProc (no top-level `done`) and the trigger's token precedes the statement's. The
// adapter keeps only the LAST numeric doneInProc (flushed on doneProc), so a single
// statement still reports 1 — not the trigger's + statement's 2.
test('mssql: a parameterised UPDATE with a trigger reports only the statement count', async () => {
	class FakeRequest extends EventEmitter {
		stream = false
		input(): void {}
		_setCurrentRequest(_req: unknown): void {}
		query(): void {
			const tedious = new EventEmitter()
			this._setCurrentRequest(tedious)
			setImmediate(() => {
				tedious.emit('doneInProc', 1) // trigger: logged 1 row (nested, precedes the statement)
				tedious.emit('doneInProc', 1) // UPDATE: affected 1 row (the last DONEINPROC)
				tedious.emit('doneProc')      // end of sp_executesql — flush the last count only
				this.emit('done', { rowsAffected: [1, 1] })
			})
		}
	}
	const req = new FakeRequest()
	const pool = { request: () => req }
	const adapter = new MssqlAdapter({ kind: 'mssql', server: 'x', auth: { kind: 'mssql', user: 'u', password: 'p' } })
	;(adapter as unknown as { _pool: unknown })._pool = { connect: async () => pool }
	const events: { kind: string; count?: number; error?: { message?: string } }[] = []
	await within(adapter.execStream('UPDATE t SET x = :v', [{ name: 'v', value: 1 }], (e) => events.push(e)), 5_000, 'execStream to settle after the parameterised trigger-laden UPDATE')
	assert.deepEqual(
		events.map((e) => (e.kind === 'rowsAffected' ? `rowsAffected(${e.count})` : e.kind)),
		['schema', 'rowsAffected(1)', 'finish'],
		'the trigger counter is dropped and only the top-level UPDATE is reported',
	)
})

// scan-20261206-0019 #2: a trigger (or an OUTPUT clause) emits a `recordset` + rows before
// the single DML's own count, and the DML count numerically equals the recordset's row count.
// The tracker must publish the DML count regardless — the query is a recognised single DML,
// so the recordset is not the statement's own SELECT and matching numbers must not swallow it.
test('mssql: a trigger result set does not swallow the single DML count', async () => {
	class FakeRequest extends EventEmitter {
		stream = false
		arrayRowMode = false
		tedious!: EventEmitter
		_setCurrentRequest(_req: unknown): void {}
		input(): void {}
		query(): void {
			this.tedious = new EventEmitter()
			this._setCurrentRequest(this.tedious)
			setImmediate(() => {
				// The trigger's SELECT emits a recordset + one row, then completes (doneInProc).
				this.emit('recordset', [{ name: 'logged', type: sql.Int, length: 4, scale: undefined, precision: 10 }])
				this.emit('row', [1])
				this.tedious.emit('doneInProc', 1) // trigger's SELECT (1 row) — precedes the statement
				this.tedious.emit('doneInProc', 1) // UPDATE: affected 1 row (the last DONEINPROC)
				this.tedious.emit('doneProc')      // end of sp_executesql — flush the last count
				this.tedious.emit('requestCompleted')
				this.emit('done', { rowsAffected: [1, 1] })
			})
		}
	}
	const req = new FakeRequest()
	const pool = { request: () => req }
	const adapter = new MssqlAdapter({ kind: 'mssql', server: 'x', auth: { kind: 'mssql', user: 'u', password: 'p' } })
	;(adapter as unknown as { _pool: unknown })._pool = { connect: async () => pool }
	const events: { kind: string; count?: number }[] = []
	await within(adapter.execStream('UPDATE t SET x = :v', [{ name: 'v', value: 1 }], (e) => events.push(e)), 5_000, 'execStream to settle after the trigger-result-set UPDATE')

	const ra = events.filter((e) => e.kind === 'rowsAffected')
	assert.equal(ra.length, 1, 'the UPDATE count must be published even though the trigger returned a matching row count')
	assert.equal(ra[0]!.count, 1)
})

// scan-20261206-0002 #8 (regression): a PARAMETERISED multi-statement batch still runs
// through query() (sp_executesql), where both UPDATEs arrive as doneInProc and the driver
// cannot tell the two statements apart. Publishing the LAST numeric doneInProc as the batch
// total would report 3 where the two UPDATEs actually affected 2 + 3 = 5 rows — a wrong
// total is worse than none. The adapter therefore omits the count for a multi-statement
// sp_executesql batch: no rowsAffected result, only the finish.
test('mssql: a parameterised multi-statement batch omits the partial count', async () => {
	class FakeRequest extends EventEmitter {
		stream = false
		input(): void {}
		_setCurrentRequest(_req: unknown): void {}
		query(): void {
			const tedious = new EventEmitter()
			this._setCurrentRequest(tedious)
			setImmediate(() => {
				tedious.emit('doneInProc', 2) // first UPDATE: affected 2
				tedious.emit('doneInProc', 3) // second UPDATE: affected 3
				tedious.emit('doneProc')      // end of sp_executesql — must NOT flush the last count
				this.emit('done', { rowsAffected: [3] })
			})
		}
	}
	const req = new FakeRequest()
	const pool = { request: () => req }
	const adapter = new MssqlAdapter({ kind: 'mssql', server: 'x', auth: { kind: 'mssql', user: 'u', password: 'p' } })
	;(adapter as unknown as { _pool: unknown })._pool = { connect: async () => pool }
	const events: { kind: string; count?: number; error?: { message?: string } }[] = []
	await within(adapter.execStream('UPDATE a SET x = :v; UPDATE b SET y = :w', [{ name: 'v', value: 1 }, { name: 'w', value: 2 }], (e) => events.push(e)), 5_000, 'execStream to settle after the parameterised two-UPDATE batch')
	const affected = events.filter((e) => e.kind === 'rowsAffected').map((e) => e.count)
	assert.deepEqual(affected, [], 'the partial doneInProc count must not be published as the batch total')
	const finishes = events.filter((e) => e.kind === 'finish')
	assert.equal(finishes.length, 1, 'exactly one finish must end the batch')
	assert.equal(finishes[0]!.error, undefined, 'the finish must not report an error')
	assert.equal(events[events.length - 1]!.kind, 'finish', 'the finish must be the final event in the journal')
})

// scan-20261206-0002 #9 (regression): under batch() tedious emits a top-level `done` for
// EVERY statement, including NOCOUNT statements with `count === undefined`. The old adapter
// dropped `done` events with no count, so the SELECT's completion never closed its recordset
// and the following UPDATE's count (1, colliding with the SELECT's one returned row) was
// swallowed as the SELECT's own. Forwarding the undefined `done` closes the recordset, so
// the UPDATE's count survives.
test('mssql: a NOCOUNT SELECT closed by its own undefined done lets the colliding UPDATE count through', async () => {
	class FakeRequest extends EventEmitter {
		stream = false
		input(): void {}
		_setCurrentRequest(_req: unknown): void {}
		batch(): void {
			const tedious = new EventEmitter()
			this._setCurrentRequest(tedious)
			setImmediate(() => {
				tedious.emit('done', undefined) // SET NOCOUNT ON: no count
				this.emit('recordset', [{ name: 'v', type: sql.Int, length: 4, scale: undefined, precision: 10 }])
				this.emit('row', [1])
				tedious.emit('done', undefined) // SELECT: count suppressed by NOCOUNT ON
				tedious.emit('done', undefined) // SET NOCOUNT OFF: no count
				tedious.emit('done', 1)         // UPDATE: affected 1
				this.emit('done', { rowsAffected: [1] })
			})
		}
	}
	const req = new FakeRequest()
	const pool = { request: () => req }
	const adapter = new MssqlAdapter({ kind: 'mssql', server: 'x', auth: { kind: 'mssql', user: 'u', password: 'p' } })
	;(adapter as unknown as { _pool: unknown })._pool = { connect: async () => pool }
	const events: { kind: string; count?: number; error?: { message?: string } }[] = []
	await within(adapter.execStream('SET NOCOUNT ON; SELECT v FROM t; SET NOCOUNT OFF; UPDATE b SET x = 2', [], (e) => events.push(e)), 5_000, 'execStream to settle after the full NOCOUNT stream done')
	const affected = events.filter((e) => e.kind === 'rowsAffected').map((e) => e.count)
	assert.deepEqual(affected, [1], 'the UPDATE count survives the NOCOUNT-suppressed SELECT')
	const finishes = events.filter((e) => e.kind === 'finish')
	assert.equal(finishes.length, 1, 'exactly one finish must end the batch')
	assert.equal(finishes[0]!.error, undefined, 'the finish must not report an error')
	assert.equal(events[events.length - 1]!.kind, 'finish', 'the finish must be the final event in the journal')
})

// review3 §2.12: a bad param (missing, out, unknown type) must fail before connecting, so
// it never holds a pool slot nor leaves an abort listener dangling on an unsent request.
test('mssql: param not found fails before connecting', async () => {
	let connected = 0
	const adapter = new MssqlAdapter({ kind: 'mssql', server: 'x', auth: { kind: 'mssql', user: 'u', password: 'p' } })
	;(adapter as unknown as { _pool: unknown })._pool = { connect: async () => { connected += 1; throw new Error('unreachable') } }
	const events: { kind: string; error?: { message?: string } }[] = []
	await within(adapter.execStream('SELECT :missing AS x', [], (e) => events.push(e)), 5_000, 'execStream to settle after the missing-param finish')
	assert.equal(connected, 0)
	assert.equal(events.length, 1)
	assert.equal(events[0]!.kind, 'finish')
	assert.match(events[0]!.error?.message ?? '', /param not found: missing/)
})

// An unknown param type must fail before connecting, exactly like a missing param: the
// streaming path validates types up front, so the failure never holds a pool slot.
test('mssql: an unknown param type fails before connecting (streaming)', async () => {
	let connected = 0
	const adapter = new MssqlAdapter({ kind: 'mssql', server: 'x', auth: { kind: 'mssql', user: 'u', password: 'p' } })
	;(adapter as unknown as { _pool: unknown })._pool = { connect: async () => { connected += 1; throw new Error('unreachable') } }
	const events: { kind: string; error?: { message?: string } }[] = []
	await within(adapter.execStream('SELECT :v AS v', [{ name: 'v', value: 1, type: 'NoSuchType' }], (e) => events.push(e)), 5_000, 'execStream to settle after the unknown-type finish')
	assert.equal(connected, 0, 'connect must not be attempted for an unknown type')
	assert.equal(events.length, 1)
	assert.equal(events[0]!.kind, 'finish')
	assert.match(events[0]!.error?.message ?? '', /unknown param type: NoSuchType/)
})

// SQL Server nests block comments; a :name inside an outer comment must not be read as a
// parameter (which would otherwise fail with "param not found" before ever connecting).
// The mock lets connect() succeed and records the params and SQL handed to the request, so
// the test proves the outcome rather than just that connect() was reached: only :x is bound
// and the final SQL leaves :ghost inside the comment verbatim.
test('mssql: a :name inside a nested block comment is not a placeholder', async () => {
	class FakeRequest extends EventEmitter {
		stream = false
		arrayRowMode = false
		inputs: Array<[string, unknown]> = []
		sqlText = ''
		input(name: string, value: unknown): void { this.inputs.push([name, value]) }
		query(sqlText: string): void {
			this.sqlText = sqlText
			setImmediate(() => { this.emit('done', { rowsAffected: [] }) })
		}
	}
	const req = new FakeRequest()
	const adapter = new MssqlAdapter({ kind: 'mssql', server: 'x', auth: { kind: 'mssql', user: 'u', password: 'p' } })
	;(adapter as unknown as { _pool: unknown })._pool = { connect: async () => ({ request: () => req }) }
	const events: { kind: string; error?: { message?: string } }[] = []
	// :ghost sits between the inner comment's close and the outer comment's close, so only
	// a nesting-aware scanner skips it; a flat scanner would stop at the first */ and read
	// :ghost as a real param. Only :x is a real param.
	await within(adapter.execStream('SELECT :x AS a /* outer /* inner */ :ghost */ FROM t', [{ name: 'x', value: 1 }], (e) => events.push(e)), 5_000, 'execStream to settle after the nested-comment done')

	// Only the outer :x is bound; :ghost inside the comment is not a parameter.
	assert.deepEqual(req.inputs, [['x', 1]], 'only :x is bound, :ghost is not a param')
	// The rewritten SQL substitutes :x -> @x and restores the comment with :ghost intact.
	assert.equal(req.sqlText, 'SELECT @x AS a /* outer /* inner */ :ghost */ FROM t', 'the final SQL leaves :ghost verbatim')
	assert.equal(events.length, 1)
	assert.equal(events[0]!.kind, 'finish')
	assert.equal(events[0]!.error, undefined, 'the finish event must not report an error')
})

test('mssql: an out param fails before connecting', async () => {
	let connected = 0
	const adapter = new MssqlAdapter({ kind: 'mssql', server: 'x', auth: { kind: 'mssql', user: 'u', password: 'p' } })
	;(adapter as unknown as { _pool: unknown })._pool = { connect: async () => { connected += 1; throw new Error('unreachable') } }
	const events: { kind: string; error?: { message?: string } }[] = []
	await within(adapter.execStream('SELECT 1 AS x', [{ name: 'x', value: 1, type: 'Int', direction: 'out' }], (e) => events.push(e)), 5_000, 'execStream to settle after the out-param finish')
	assert.equal(connected, 0)
	assert.equal(events.length, 1)
	assert.equal(events[0]!.kind, 'finish')
	assert.match(events[0]!.error?.message ?? '', /mssql: out parameters are not supported/)
})

// review4 §2.2: execStream with an already-aborted signal used to `return` silently after
// connect(), breaking the adapter's contract that every call ends with one finish. A
// direct adapter call must still emit exactly one aborted finish, and it must do so
// WITHOUT even starting connect().
test('mssql: execStream with an already-aborted signal emits one aborted finish without connecting', async () => {
	let connected = 0
	const adapter = new MssqlAdapter({ kind: 'mssql', server: 'x', auth: { kind: 'mssql', user: 'u', password: 'p' } })
	;(adapter as unknown as { _pool: unknown })._pool = { connect: async () => { connected += 1; return { request: () => ({}) } } }
	const controller = new AbortController()
	controller.abort(new Error('cancelled'))
	const events: { kind: string; error?: { kind?: string; message?: string } }[] = []
	await within(adapter.execStream('SELECT 1 AS x', [], (e) => events.push(e), controller.signal), 5_000, 'execStream to settle after the pre-aborted finish')
	assert.equal(connected, 0, 'an already-aborted call must not even start connecting')
	assert.equal(events.length, 1)
	assert.equal(events[0]!.kind, 'finish')
	assert.equal(events[0]!.error?.kind, 'aborted')
	assert.equal(events[0]!.error?.message, 'cancelled')
})

// review4 §2.2 (mid-connect): an abort that fires while connect() is still in flight must
// also end the call with one aborted finish, without waiting for connect() to resolve.
test('mssql: abort during an in-progress connect emits an aborted finish without waiting', async () => {
	let releaseConnect!: () => void
	const gate = new Promise<void>((resolve) => { releaseConnect = resolve })
	let enteredConnect!: () => void
	const connectEntered = new Promise<void>((resolve) => { enteredConnect = resolve })
	let connected = 0
	// True only once the mock connect() actually started. The cleanup below waits for the
	// late connect ONLY when it did: a connect() that never ran has no late connection to
	// wait for, and an unguarded wait would burn its whole deadline before timing out.
	let started = false
	let requests = 0
	let resolveConnectDone!: () => void
	const connectDone = new Promise<void>((resolve) => { resolveConnectDone = resolve })
	const adapter = new MssqlAdapter({ kind: 'mssql', server: 'x', auth: { kind: 'mssql', user: 'u', password: 'p' } })
	;(adapter as unknown as { _pool: unknown })._pool = {
		connect: () => {
			connected += 1
			started = true
			enteredConnect()
			// The connect() result is delivered only once the gate opens. connectDone fires
			// one event-loop turn AFTER that result reaches the adapter, so it is a real
			// "the late connection was processed" signal — never a flag resolved inside the
			// mock before the adapter's own continuation has run (a finally would do exactly
			// that). Both the success path and the cleanup below can then trust it without
			// an extra setImmediate yield.
			const result = gate.then(() => ({ request: () => { requests += 1; return {} } }))
			void result.then(
				() => { setImmediate(resolveConnectDone) },
				() => { setImmediate(resolveConnectDone) },
			)
			return result
		},
	}
	const controller = new AbortController()
	const events: { kind: string; error?: { kind?: string; message?: string } }[] = []
	const run = adapter.execStream('SELECT 1 AS x', [], (e) => events.push(e), controller.signal)
	// Observe run from the moment it is launched: if it ever rejects before the race below
	// subscribes (e.g. an async step appears in between), the rejection is still handled
	// rather than surfacing as an unhandledRejection.
	run.catch(() => {})

	let failed = false
	let failure: unknown
	try {
		// Wait for the mock connect()'s own signal that it has entered (and is now blocked
		// on the gate), then abort while it is still in flight — not after a heuristic
		// setImmediate yield that may fire before or after connect() actually ran. If run
		// settles first (execStream finished without ever entering connect()), that is a
		// scenario error, not a pass: this test exercises an abort DURING connect.
		const entered = Promise.race([
			connectEntered.then(() => true),
			run.then(() => false),
		])
		await within(entered, 5_000, 'connect() entry')
		const didEnter = await entered
		assert.ok(didEnter, 'execStream must enter connect() before the abort for this scenario')
		controller.abort(new Error('cancelled'))
		// Bound the wait: run must settle on abort, not on the still-blocked connect().
		await within(run, 5_000, 'the aborted run')

		assert.equal(connected, 1, 'connect() was started before the abort')
		assert.equal(events.length, 1)
		assert.equal(events[0]!.kind, 'finish')
		assert.equal(events[0]!.error?.kind, 'aborted')
		assert.equal(events[0]!.error?.message, 'cancelled')
		assert.equal(requests, 0, 'no request() may be issued before the abort settles')

		// Now open the barrier so the still-blocked connect() resolves and its result is
		// processed. The aborted run must swallow the late connection: no request() call
		// and no second finish may appear once the late pool value lands.
		releaseConnect()
		await within(connectDone, 5_000, 'the late connect() to settle')
		assert.equal(requests, 0, 'the late connect() result must not issue a request()')
		assert.equal(events.length, 1, 'no second finish after the late connect() settles')
	} catch (err) {
		failed = true
		failure = err
	} finally {
		// On every path: cancel the operation, open the barrier so a still-blocked connect()
		// can finish, and bounded-wait for that late connect AND for run to settle before the
		// test ends. Wait for the late connect only when connect() actually started, and
		// swallow cleanup failures when a primary error exists so they never override it; with
		// no primary error they still guarantee nothing is left in flight.
		controller.abort()
		releaseConnect()
		try {
			if (started) await within(connectDone, 5_000, 'the late connect() to settle on cleanup')
		} catch (cleanupErr) {
			if (!failed) throw cleanupErr
		}
		try {
			await within(run, 5_000, 'run to settle on cleanup')
		} catch (cleanupErr) {
			if (!failed) throw cleanupErr
		}
	}
	if (failed) throw failure
})

// review3 §4 (MSSQL): onAbort hard-closes the borrowed tedious connection via
// request._currentRequest.connection.close(). The review left open whether that dead
// connection comes back into tarn or is discarded. tarn validates on acquire and destroys a
// closed connection, so the pool must keep serving. Prove it live: hard-close more than the
// default pool.max (10) connections mid-flight and confirm every slot is released (borrowed
// drops back to 0) and a plain query still works afterwards.
test('mssql: pool survives repeated hard-closes (dead slots are discarded)', { skip }, async (t) => {
	const adapter = new MssqlAdapter(conn as TConnMssql)
	// Bound the close too: a round that never tore its connection down (a stream hung
	// before the first row) would otherwise leave close() waiting on the busy slot.
	t.after(async () => { await within(adapter.close(), 15_000, 'adapter.close() after hard-closes') })

	// Streams rows for a while, so aborting on the first 'row' is guaranteed to tear a
	// borrowed connection down mid-flight: by then the request has borrowed a connection and
	// _currentRequest is set, so onAbort takes the hard-close path instead of cancel().
	const q = 'WITH n AS (SELECT 1 AS i UNION ALL SELECT i + 1 FROM n WHERE i < 100000) SELECT i FROM n OPTION (MAXRECURSION 0)'

	const borrowed = () => (adapter as unknown as { _pool?: { borrowed?: number } })._pool?.borrowed

	// Warm the pool once so its tarn pool exists before the rounds, then hook tarn's
	// acquireSuccess to record each borrowed connection and observe the hard-close on
	// exactly that connection (its close() is wrapped at acquisition time). The deadline
	// only bounds the wait, so a warm-up that hangs is aborted via its own signal, exactly
	// like the rounds below.
	const warmup = new AbortController()
	const warmupEvents: { kind: string; error?: { message?: string } }[] = []
	try {
		await within(adapter.execStream('SELECT 1 AS p', [], (e) => warmupEvents.push(e), warmup.signal), 30_000, 'pool warm-up')
	} catch (err) {
		warmup.abort()
		throw err
	}
	const warmupFinishes = warmupEvents.filter((e) => e.kind === 'finish')
	assert.equal(warmupFinishes.length, 1, 'the warm-up must end with exactly one finish')
	assert.equal(warmupFinishes[0]!.error, undefined, 'the warm-up finish must not report an error')
	const tarn = (adapter as unknown as { _pool?: { pool?: { on(event: 'acquireSuccess', cb: (eventId: number, resource: { close(): void }) => void): void } } })._pool?.pool
	assert.ok(tarn, 'the adapter must expose its tarn pool after the warm-up connect')
	const rounds: Array<() => number> = []
	tarn.on('acquireSuccess', (_id, resource) => {
		const conn = resource as { close(): void }
		const origClose = conn.close.bind(conn)
		let closed = 0
		conn.close = () => { closed += 1; origClose() }
		rounds.push(() => closed)
	})

	for (let round = 0; round < 12; round++) {
		// Pin this round's borrow slot before starting: tarn may acquire replacement
		// connections concurrently (refilling after a destroyed slot), so the last record
		// is not reliably this round's borrow. Assert a new record appears and check the
		// close on exactly that record.
		const borrowIndex = rounds.length
		const controller = new AbortController()
		let abortedOnRow = false
		let closedOnAbort = false
		const events: { kind: string; error?: { kind?: string } }[] = []
		const run = adapter.execStream(q, [], (e) => {
			events.push(e)
			if (e.kind === 'row' && !abortedOnRow) {
				abortedOnRow = true
				// Measure the close count right before and right after abort(): a boolean flag
				// would also read true if the driver had already closed the connection on its own,
				// crediting a hard-close the adapter never performed. Only growth across abort()
				// proves settle(stop=true) called close() synchronously on this borrow.
				const check = rounds[borrowIndex]
				const closedBefore = check !== undefined ? check() : 0
				controller.abort()
				const closedAfter = check !== undefined ? check() : 0
				closedOnAbort = closedAfter > closedBefore
			}
		}, controller.signal)

		// Bound the stream itself, not just the borrowed() poll below: a stream that never
		// settles must fail the round instead of hanging the suite. The same helper bounds
		// the final query, and clears its timer in finally.
		try {
			await within(run, 30_000, `round ${round}: execStream`)
		} catch (err) {
			// A stream that hung before the first row never fired its own abort; cancel it
			// so the borrowed connection is torn down and close() does not wait on it.
			controller.abort()
			throw err
		}

		// The first row must actually have triggered the abort (not just a slot that
		// happened to be free), and the stream must end with exactly one aborted finish.
		assert.equal(abortedOnRow, true, `round ${round}: the first row must trigger the abort`)
		const finishes = events.filter((e) => e.kind === 'finish')
		assert.equal(finishes.length, 1, `round ${round}: exactly one finish must be emitted`)
		assert.equal(finishes[0]!.error?.kind, 'aborted', `round ${round}: the finish must report the abort`)

		// The abort must hard-close THIS round's borrowed connection synchronously — close()
		// on that exact object, observed inside controller.abort() in the row callback, not
		// a later pool/driver discard that a post-run check would also pass.
		assert.ok(rounds.length > borrowIndex, `round ${round}: a connection was borrowed`)
		assert.equal(closedOnAbort, true, `round ${round}: the abort synchronously hard-closed the borrowed connection`)

		// The borrowed slot must be released back (then destroyed by validation) rather than
		// held forever. Poll so the rounds do not pile up and deadlock each other.
		const start = Date.now()
		while (borrowed() !== 0) {
			if (Date.now() - start > 10_000) {
				throw new Error(`round ${round}: the hard-closed slot was never released`)
			}
			await new Promise((r) => setTimeout(r, 20))
		}
	}

	// After 12 hard-closes (more than pool.max = 10) the pool must still hand out a live
	// connection - proof the dead connections were discarded, not recycled into tarn. The
	// deadline only bounds the wait, so a final query that hangs is aborted via its own
	// signal, exactly like the rounds.
	const out: { row?: unknown; error?: string; finishes: number } = { finishes: 0 }
	const finalController = new AbortController()
	try {
		await within(
			adapter.execStream('SELECT 1 AS p', [], (e) => {
				if (e.kind === 'row') out.row = e.row
				if (e.kind === 'finish') {
					out.finishes += 1
					if (e.error) out.error = e.error.message
				}
			}, finalController.signal),
			30_000,
			'final query after hard-closes',
		)
	} catch (err) {
		finalController.abort()
		throw err
	}
	assert.equal(out.error, undefined, `query after hard-closes failed: ${out.error}`)
	assert.equal(out.finishes, 1, 'the final query must end with exactly one finish')
	assert.deepEqual(out.row, { p: 1 })
})

// review9 §4: mssql teardown relies on the private Transaction._acquiredConnection.socket
// to hard-break a stuck statement (pool.close() alone is graceful - it waits for the busy
// connection). If a future mssql upgrade renames/removes it, an abort silently degrades
// into a commit after the deadline (review9 §1.1). Pin the shape against the installed
// driver so an upgrade breaks this test loudly instead of silently.
test('mssql: a begun transaction exposes _acquiredConnection.socket for teardown', { skip }, async () => {
	const pool = new sql.ConnectionPool(buildPoolConfig(conn as TConnMssql))
	// Close the pool in a finally so a connect() that never settles still leaves a closeable
	// pool behind; pool.close() itself is bounded so a busy connection cannot hang the run.
	// A close() failure is a real teardown failure and is never swallowed: if the body or a
	// rollback also failed, all errors are reported together via AggregateError. The failure
	// FACT is kept apart from its VALUE so a rejection carrying `undefined` is not mistaken
	// for success.
	let bodyError: unknown
	let bodyFailed = false
	// A rollback that refused or outlived its deadline is its own teardown failure: it must
	// force-release the borrowed connection (so pool.close() cannot hang on the busy slot)
	// and its error must be preserved, not folded into the body error and then dropped.
	let rollbackError: unknown
	let rollbackFailed = false
	// The transaction and its begin() promise are saved outside the try so the finally can
	// clean up a begin() that started late: within(tx.begin()) bounds only the test's wait,
	// not the driver's begin — a late-started transaction would otherwise hold its borrowed
	// connection while pool.close() waits for its return.
	let tx: sql.Transaction | undefined
	let beginP: Promise<sql.Transaction> | undefined
	// True once within(beginP) returned, i.e. the transaction began. A begin() that outlived
	// its deadline leaves this false; the unified cleanup below waits for the late start.
	let began = false
	try {
		await within(pool.connect(), 30_000, 'pool.connect()')
		tx = new sql.Transaction(pool)
		beginP = tx.begin()
		await within(beginP, 30_000, 'tx.begin()')
		began = true
		const acquired = (tx as unknown as { _acquiredConnection?: { socket?: { destroy(): void } } })._acquiredConnection
		assert.ok(acquired, 'mssql Transaction must expose _acquiredConnection (teardown depends on it)')
		assert.ok(acquired?.socket, '_acquiredConnection must expose a socket to destroy')
		assert.equal(typeof acquired?.socket?.destroy, 'function')
	} catch (err) {
		bodyError = err
		bodyFailed = true
	} finally {
		// ONE cleanup branch for both the normal and the late start: whichever form holds the
		// borrowed connection (a begun transaction or a still-settling begin()), roll back on
		// a bounded deadline, and on a refused/hung rollback force-release the connection by
		// destroying its socket (the very shape this test pins) so pool.close() cannot hang
		// on the busy slot past its own deadline.
		if (tx !== undefined && beginP !== undefined) {
			try {
				// A begin() that started after its deadline still holds its borrowed
				// connection: wait for it to settle before rolling back, so the rollback
				// targets a real transaction rather than a half-started one.
				if (!began) {
					await within(beginP, 15_000, 'the late tx.begin() to settle')
				}
				// Bound the rollback in both cases: a rollback that never finishes (or leaves
				// the connection busy) is recorded so the socket is torn down and the error is
				// preserved in the diagnostics below.
				try {
					await within(tx.rollback(), 15_000, 'tx.rollback()')
				} catch (err) {
					rollbackError = err
					rollbackFailed = true
				}
			} catch (err) {
				// The late begin itself refused to settle: same forced-teardown path.
				rollbackError = err
				rollbackFailed = true
			}
			if (rollbackFailed) {
				try {
					const conn = (tx as unknown as { _acquiredConnection?: { socket?: { destroy(): void } } })._acquiredConnection
					conn?.socket?.destroy()
				} catch { /* best effort */ }
			}
		}
		try {
			await within(pool.close(), 15_000, 'pool.close()')
		} catch (closeError) {
			if (bodyFailed || rollbackFailed) {
				throw new AggregateError([bodyError, rollbackError, closeError], 'the transaction verification, rollback, and pool.close() failed')
			}
			throw closeError
		}
	}
	if (bodyFailed || rollbackFailed) {
		if (bodyFailed && rollbackFailed) {
			throw new AggregateError([bodyError, rollbackError], 'both the transaction verification and rollback failed')
		}
		if (bodyFailed) throw bodyError
		throw rollbackError
	}
})

// #9: hardStop must close the connection the pool actually issued to the request. The driver
// stores the borrowed connection in the acquire callback's closure and only assigns the
// tedious Request's own .connection once makeRequest() runs (after the borrow). A mock that
// fabricates _currentRequest.connection would pass the old code; this one models the
// acquire-closure shape, so an abort landing while the borrow is in flight used to degrade
// to cancel() and strand the slot.
test('mssql: hardStop closes the tracked connection, not just cancel()', async () => {
	const origPool = sql.ConnectionPool
	const order: string[] = []
	const issued = { close: () => { order.push('close') } }
	class FakeReq extends EventEmitter {
		stream = true
		arrayRowMode = true
		parent: { acquire(req: unknown, cb: (err: unknown, c?: unknown) => void): void } | undefined
		input(): void {}
		cancel(): void { order.push('cancel') }
		batch(): Promise<never> {
			// Real driver shape: the connection is borrowed via parent.acquire() and held in
			// the callback's closure — never exposed as _currentRequest.connection until the
			// statement is sent. Here the borrow is in flight, so _currentRequest (and its
			// .connection) does not exist yet.
			this.parent!.acquire(this, () => { /* held in closure only */ })
			return new Promise<never>(() => {})
		}
	}
	class FakePool {
		constructor(_c: unknown) {}
		on() {}
		connect() { return Promise.resolve(this) }
		acquire(_r: unknown, cb: (err: unknown, c?: unknown) => void) { order.push('acquire'); cb(null, issued) }
		release() { order.push('release') }
		close() { return Promise.resolve() }
		request() {
			const r = new FakeReq()
			r.parent = this
			return r
		}
	}
	try {
		;(sql as unknown as { ConnectionPool: typeof sql.ConnectionPool }).ConnectionPool = FakePool as unknown as typeof sql.ConnectionPool
		const adapter = new MssqlAdapter({ kind: 'mssql', server: 'x', auth: { kind: 'mssql', user: 'u', password: 'p' } })
		const ac = new AbortController()
		const events: { kind: string }[] = []
		const done = adapter.execStream('SELECT 1', [], (e) => events.push(e), ac.signal)
		for (let i = 0; i < 20 && !order.includes('acquire'); i++) await new Promise<void>((r) => setImmediate(r))
		assert.ok(order.includes('acquire'), 'the request must have borrowed a connection before the abort')
		ac.abort()
		await within(done, 5_000, 'execStream to settle after the abort')
		assert.ok(!order.includes('cancel'), 'hardStop must close the tracked connection, not degrade to cancel()')
		assert.ok(order.includes('close'), 'hardStop must close the tracked connection')
	} finally {
		;(sql as unknown as { ConnectionPool: typeof sql.ConnectionPool }).ConnectionPool = origPool
	}
})

// #9 (live): pin the real driver shape — the tedious Request carries the borrowed connection
// under .connection once the statement is sent (makeRequest assigns it), and that connection
// exposes close() and a socket. Guarded because it needs a live server.
test('mssql: the real tedious Request exposes the borrowed connection once sent', { skip }, async () => {
	const pool = new sql.ConnectionPool(buildPoolConfig(conn as TConnMssql))
	try {
		await pool.connect()
		const req = pool.request()
		req.stream = true
		req.arrayRowMode = true
		let saw: { hasConnection: boolean; canClose: boolean; hasSocket: boolean } | undefined
		await new Promise<void>((resolve, reject) => {
			req.on('row', () => {
				const raw = (req as unknown as { _currentRequest?: { connection?: { close?: () => void; socket?: unknown } } })._currentRequest
				saw = {
					hasConnection: raw?.connection !== undefined && raw.connection !== null,
					canClose: typeof raw?.connection?.close === 'function',
					hasSocket: raw?.connection?.socket !== undefined && raw.connection.socket !== null,
				}
			})
			req.on('error', reject)
			req.on('done', () => resolve())
			void req.query("SELECT 'x' AS v")
		})
		if (saw !== undefined) {
			assert.equal(saw.hasConnection, true, 'the tedious Request must carry the borrowed connection under .connection')
			assert.equal(saw.canClose, true, 'the borrowed connection must expose close()')
			assert.equal(saw.hasSocket, true, 'the borrowed connection must expose a socket')
		}
	} finally {
		await pool.close().catch(() => {})
	}
})

// #10: destroy() throwing must not skip the release of an already-excluded connection —
// forceReleaseTx retries destroy() once, then falls back to close() and releases, so the
// borrow is still handed back once the connection is no longer live.
test('mssql: force-release falls back to close() and still releases when destroy() throws', async () => {
	const origPool = sql.ConnectionPool
	const origTx = sql.Transaction
	const order: string[] = []
	const conn = {
		socket: { destroy: () => { order.push('destroy'); throw new Error('boom') } },
		close: () => { order.push('close') },
	}
	class FakePool {
		constructor(_c: unknown) {}
		on() {}
		connect() { return Promise.resolve(this) }
		acquire(_r: unknown, cb: (err: unknown, c?: unknown) => void) { cb(null, conn) }
		release(c: unknown) { assert.equal(c, conn); order.push('release') }
		close() { return Promise.resolve() }
		request() { return new EventEmitter() as never }
	}
	class FakeTx {
		_acquiredConnection = conn
		begin() { return Promise.resolve(this) }
		rollback() { return Promise.resolve() }
		commit() { return Promise.resolve() }
		request() { return new EventEmitter() as never }
	}
	try {
		;(sql as unknown as { ConnectionPool: typeof sql.ConnectionPool }).ConnectionPool = FakePool as unknown as typeof sql.ConnectionPool
		;(sql as unknown as { Transaction: typeof sql.Transaction }).Transaction = FakeTx as unknown as typeof sql.Transaction
		const adapter = new MssqlAdapter({ kind: 'mssql', server: 'x', auth: { kind: 'mssql', user: 'u', password: 'p' } })
		const ac = new AbortController()
		let started!: () => void
		const startedP = new Promise<void>((r) => { started = r })
		const run = adapter.execTxDynamic(async () => { started(); await new Promise<never>(() => {}) }, undefined, ac.signal)
		await startedP
		ac.abort()
		await within(run, 5_000, 'execTxDynamic to settle after the abort')
		assert.deepEqual(order, ['destroy', 'destroy', 'close', 'release'], 'destroy retried once, then close() as the fallback, then release')
	} finally {
		;(sql as unknown as { ConnectionPool: typeof sql.ConnectionPool }).ConnectionPool = origPool
		;(sql as unknown as { Transaction: typeof sql.Transaction }).Transaction = origTx
	}
})

// #10: when neither destroy() (retried once) nor close() can tear the connection down,
// forceReleaseTx must NOT hand the still-live session back — release() is skipped and the
// background pool.close() destroys it instead.
test('mssql: force-release skips release() when the connection cannot be torn down', async () => {
	const origPool = sql.ConnectionPool
	const origTx = sql.Transaction
	const order: string[] = []
	const conn = { socket: { destroy: () => { order.push('destroy'); throw new Error('boom') } } }
	class FakePool {
		constructor(_c: unknown) {}
		on() {}
		connect() { return Promise.resolve(this) }
		acquire(_r: unknown, cb: (err: unknown, c?: unknown) => void) { cb(null, conn) }
		release() { order.push('release') }
		close() { order.push('close'); return Promise.resolve() }
		request() { return new EventEmitter() as never }
	}
	class FakeTx {
		_acquiredConnection = conn
		begin() { return Promise.resolve(this) }
		rollback() { return Promise.resolve() }
		commit() { return Promise.resolve() }
		request() { return new EventEmitter() as never }
	}
	try {
		;(sql as unknown as { ConnectionPool: typeof sql.ConnectionPool }).ConnectionPool = FakePool as unknown as typeof sql.ConnectionPool
		;(sql as unknown as { Transaction: typeof sql.Transaction }).Transaction = FakeTx as unknown as typeof sql.Transaction
		const adapter = new MssqlAdapter({ kind: 'mssql', server: 'x', auth: { kind: 'mssql', user: 'u', password: 'p' } })
		const ac = new AbortController()
		let started!: () => void
		const startedP = new Promise<void>((r) => { started = r })
		const run = adapter.execTxDynamic(async () => { started(); await new Promise<never>(() => {}) }, undefined, ac.signal)
		await startedP
		ac.abort()
		await within(run, 5_000, 'execTxDynamic to settle after the abort')
		assert.deepEqual(order, ['destroy', 'destroy', 'close'], 'destroy retried once, then the pool closed; release() must not run on a still-live connection')
	} finally {
		;(sql as unknown as { ConnectionPool: typeof sql.ConnectionPool }).ConnectionPool = origPool
		;(sql as unknown as { Transaction: typeof sql.Transaction }).Transaction = origTx
	}
})

// #11: a bare execTxDynamic (no deadline, no external abort) must still bound a hung BEGIN.
// The driver's requestTimeout is disabled (requestTimeout: 0), so without the fallback the
// half-begun borrow would pin the call forever. The fallback tears the connection down.
test('mssql: a hung BEGIN is bounded by a fallback that force-releases (no deadline)', async (t) => {
	const origPool = sql.ConnectionPool
	const origTx = sql.Transaction
	const order: string[] = []
	const conn = { socket: { destroy: () => order.push('destroy') } }
	let beginWatchdog: (() => void) | undefined
	t.mock.method(globalThis, 'setTimeout', (fn: () => void, _delay = 0) => {
		beginWatchdog = fn as () => void
		return { unref() {} } as unknown as ReturnType<typeof setTimeout>
	})
	t.mock.method(globalThis, 'clearTimeout', () => {})
	class FakePool {
		constructor(_c: unknown) {}
		on() {}
		connect() { return Promise.resolve(this) }
		acquire(_r: unknown, cb: (err: unknown, c?: unknown) => void) { cb(null, conn) }
		release(c: unknown) { assert.equal(c, conn); order.push('release') }
		close() { order.push('close'); return Promise.resolve() }
		request() { return new EventEmitter() as never }
	}
	class FakeTx {
		_acquiredConnection = conn
		begin() { return new Promise<never>(() => {}) }
		rollback() { return Promise.resolve() }
		commit() { return Promise.resolve() }
		request() { return new EventEmitter() as never }
	}
	try {
		;(sql as unknown as { ConnectionPool: typeof sql.ConnectionPool }).ConnectionPool = FakePool as unknown as typeof sql.ConnectionPool
		;(sql as unknown as { Transaction: typeof sql.Transaction }).Transaction = FakeTx as unknown as typeof sql.Transaction
		const adapter = new MssqlAdapter({ kind: 'mssql', server: 'x', auth: { kind: 'mssql', user: 'u', password: 'p' } })
		const run = adapter.execTxDynamic(async () => {}, undefined, undefined)
		for (let i = 0; i < 20 && beginWatchdog === undefined; i++) await new Promise<void>((r) => setImmediate(r))
		assert.ok(beginWatchdog, 'the BEGIN fallback watchdog must be armed')
		beginWatchdog!()
		const res = await run
		assert.equal(res.ok, false)
		if (res.ok) return
		assert.equal(res.error.kind, 'tx')
		assert.match(res.error.message, /BEGIN TRANSACTION did not finish/)
		assert.deepEqual(order, ['destroy', 'release', 'close'], 'force-release (destroy+release) then pool.close')
	} finally {
		;(sql as unknown as { ConnectionPool: typeof sql.ConnectionPool }).ConnectionPool = origPool
		;(sql as unknown as { Transaction: typeof sql.Transaction }).Transaction = origTx
	}
})

// #11: a bare execTxDynamic must also bound a hung COMMIT. An unacknowledged COMMIT is
// ambiguous (the server may have applied it), so the fallback reports COMMIT_TIMEOUT — never
// 'timeout' — and force-releases the connection.
test('mssql: a hung COMMIT is bounded by a fallback reporting COMMIT_TIMEOUT (no deadline)', async (t) => {
	const origPool = sql.ConnectionPool
	const origTx = sql.Transaction
	const order: string[] = []
	const conn = { socket: { destroy: () => order.push('destroy') } }
	// Two fallback timers are armed in the no-deadline flow: the BEGIN watchdog (fired during
	// begin()) and the COMMIT watchdog (armed later). Capture both and trip the last one, which
	// is the COMMIT fallback.
	const watchdogs: (() => void)[] = []
	t.mock.method(globalThis, 'setTimeout', (fn: () => void, _delay = 0) => {
		watchdogs.push(fn as () => void)
		return { unref() {} } as unknown as ReturnType<typeof setTimeout>
	})
	t.mock.method(globalThis, 'clearTimeout', () => {})
	class FakePool {
		constructor(_c: unknown) {}
		on() {}
		connect() { return Promise.resolve(this) }
		acquire(_r: unknown, cb: (err: unknown, c?: unknown) => void) { cb(null, conn) }
		release(c: unknown) { assert.equal(c, conn); order.push('release') }
		close() { order.push('close'); return Promise.resolve() }
		request() { return new EventEmitter() as never }
	}
	class FakeTx {
		_acquiredConnection = conn
		begin() { return Promise.resolve(this) }
		rollback() { return Promise.resolve() }
		commit() { return new Promise<never>(() => {}) }
		request() { return new EventEmitter() as never }
	}
	// The pre-COMMIT @@TRANCOUNT probe (scan-20261206-0006 #8) must confirm level 1 before the
	// adapter sends COMMIT; without this the real query() fails against the FakeTx and the
	// adapter tears down before the COMMIT watchdog is ever armed.
	t.mock.method(sql.Request.prototype, 'query', function (this: sql.Request, cmd: string) {
		if (cmd.includes('@@TRANCOUNT')) return Promise.resolve({ recordset: [{ __vv_trancount: 1 }], rowsAffected: [1] })
		throw new Error(`unexpected query(): ${cmd}`)
	})
	try {
		;(sql as unknown as { ConnectionPool: typeof sql.ConnectionPool }).ConnectionPool = FakePool as unknown as typeof sql.ConnectionPool
		;(sql as unknown as { Transaction: typeof sql.Transaction }).Transaction = FakeTx as unknown as typeof sql.Transaction
		const adapter = new MssqlAdapter({ kind: 'mssql', server: 'x', auth: { kind: 'mssql', user: 'u', password: 'p' } })
		let cbDone!: () => void
		const cbRan = new Promise<void>((r) => { cbDone = r })
		const run = adapter.execTxDynamic(async () => { cbDone() }, undefined, undefined)
		await cbRan
		for (let i = 0; i < 40 && watchdogs.length < 2; i++) await new Promise<void>((r) => setImmediate(r))
		assert.ok(watchdogs.length >= 2, 'the BEGIN and COMMIT fallback watchdogs must both be armed')
		watchdogs[watchdogs.length - 1]!() // the COMMIT watchdog (armed last)
		const res = await run
		assert.equal(res.ok, false)
		if (res.ok) return
		assert.equal(res.error.kind, 'tx')
		assert.equal(res.error.code, 'COMMIT_TIMEOUT')
		assert.match(res.error.message, /COMMIT outcome unknown/)
		assert.deepEqual(order, ['destroy', 'release', 'close'], 'force-release (destroy+release) then pool.close')
	} finally {
		;(sql as unknown as { ConnectionPool: typeof sql.ConnectionPool }).ConnectionPool = origPool
		;(sql as unknown as { Transaction: typeof sql.Transaction }).Transaction = origTx
	}
})
