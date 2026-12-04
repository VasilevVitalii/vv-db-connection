import { readFile } from 'node:fs/promises'
import { randomBytes } from 'node:crypto'
import { createConnection } from 'node:net'
import { test, after } from 'node:test'
import assert from 'node:assert/strict'
import { DbConnection } from '../src/index'
import type { TConnectionParam } from '../src/db/connection'

export type TProvider = 'mssql' | 'pg' | 'ora' | 'fb'

// A DML scenario for the rowsAffected test: the suite creates a scratch table,
// inserts one row, updates it, deletes it and drops the table again. The SQL is
// per-dialect, so each provider passes its own statements.
export type TDmlScenario = {
	create: string
	insert: string
	update: string
	del: string
	drop: string
}

type TConnectRaw = {
	mssql: { host: string; port: number; login: string; password: string; base: string }
	pg:    { host: string; port: number; login: string; password: string; base: string }
	ora:   { host: string; port: number; login: string; password: string; service: string }
	fb:    { host: string; port: number; login: string; password: string; base: string }
}

// Reads the local .connect.json (not committed, not published). Returns null when the
// file is missing so the suite skips instead of failing on machines without a database.
// Any other read error (e.g. permission denied) propagates - silently skipping on it
// would hide a real misconfiguration behind "no connection".
export async function loadConnections(): Promise<Record<TProvider, TConnectionParam> | null> {
	let raw: string
	try {
		raw = await readFile(new URL('../.connect.json', import.meta.url), 'utf8')
	} catch (err) {
		if ((err as NodeJS.ErrnoException).code === 'ENOENT') return null
		throw err
	}
	const c = JSON.parse(raw) as TConnectRaw
	return {
		mssql: { kind: 'mssql', server: c.mssql.host, port: c.mssql.port, database: c.mssql.base, auth: { kind: 'mssql', user: c.mssql.login, password: c.mssql.password } },
		pg:    { kind: 'pg', host: c.pg.host, port: c.pg.port, database: c.pg.base, user: c.pg.login, password: c.pg.password },
		ora:   { kind: 'ora', host: c.ora.host, port: c.ora.port, service: c.ora.service, user: c.ora.login, password: c.ora.password },
		fb:    { kind: 'fb', host: c.fb.host, port: c.fb.port, database: c.fb.base, user: c.fb.login, password: c.fb.password },
	}
}

export function reachable(host: string, port: number): Promise<boolean> {
	return new Promise((resolve) => {
		const sock = createConnection({ host, port })
		sock.setTimeout(3000)
		sock.once('connect', () => { sock.destroy(); resolve(true) })
		sock.once('error', () => { sock.destroy(); resolve(false) })
		sock.once('timeout', () => { sock.destroy(); resolve(false) })
	})
}

export function connHost(conn: TConnectionParam): string {
	return conn.kind === 'mssql' ? conn.server : conn.host
}

export function connPort(conn: TConnectionParam): number {
	switch (conn.kind) {
		case 'mssql': return conn.port ?? 1433
		case 'pg':    return conn.port ?? 5432
		case 'ora':   return conn.port ?? 1521
		case 'fb':    return conn.port ?? 3050
	}
}

// A run-wide identifier for scratch objects: a parallel job, a leftover from a previous
// run or an unrelated table with the same name can then neither be dropped nor collide.
// crypto randomness, not PID+time: two jobs on different machines can share a PID and a
// millisecond, which would collide; a random suffix cannot in practice.
const RUN_ID = randomBytes(6).toString('hex')
let scratchSeq = 0
function scratchName(base: string): string {
	scratchSeq += 1
	return `${base}_${RUN_ID}_${scratchSeq}`
}
export { scratchName }

// Runs a test body that created a scratch table and drops it afterwards, without letting
// a cleanup failure mask the body's own failure: when both fail, node:test would otherwise
// report only the finally-thrown cleanup error. AggregateError preserves both.
export async function withScratchDrop<T>(db: DbConnection, drop: string, body: () => Promise<T>): Promise<T> {
	let bodyFailed = false
	let bodyErr: unknown = null
	try {
		return await body()
	} catch (err) {
		// A body may throw null/undefined, so a separate flag (not bodyErr != null) tells
		// apart a successful body from one that failed with a nullish value.
		bodyFailed = true
		bodyErr = err
		throw err
	} finally {
		let cleanupErr: unknown = null
		try {
			const res = await db.exec(drop, [])
			if (!res.ok) cleanupErr = new Error(`cleanup DROP failed: ${res.error.message}`)
		} catch (err) {
			// err.message may be a throwing getter and String(err) may throw too; keep the
			// reason via cause so the AggregateError is built without reading either.
			cleanupErr = new Error('cleanup DROP threw', { cause: err })
		}
		if (cleanupErr != null) {
			if (bodyFailed) throw new AggregateError([bodyErr, cleanupErr], 'test body and DROP cleanup both failed')
			throw cleanupErr
		}
	}
}

// selectOne returns exactly one row with one column. Every adapter accepts the `:name`
// parameter syntax in exec, execStream and execTxDynamic alike — each translates it to
// its own native form. The returned column name differs per database (v vs V), so the
// value is read through Object.values rather than by name.
export function runDbSuite(name: TProvider, conn: TConnectionParam | null, selectOne: string, makeDml: (table: string) => TDmlScenario, skip: string | false): void {
	if (!conn) {
		test(`${name} (no connection)`, { skip: skip || 'no connection' }, () => {})
		return
	}

	const db = new DbConnection(conn)
	// Release the pool after the suite: an idle oracledb pool keeps a ref'd handle
	// alive, so without this the test process never exits cleanly.
	after(async () => { await db.close() })

	// The scratch table gets a run-unique name; the DML factory receives it directly, so no
	// string search/replace can rewrite an unrelated identifier or literal. The name stays a
	// dialect-safe identifier of bounded length (Oracle caps unquoted names at 30 chars), and
	// the factory builds the table WITHOUT IF NOT EXISTS so a collision aborts before any write.
	const table = scratchName(`vv_ra_${name}`)
	const { create, insert, update, del, drop } = makeDml(table)

	test(`${name} ping`, { skip }, async () => {
		const r = await db.ping()
		assert.equal(r.ok, true, r.ok ? '' : r.error.message)
	})

	test(`${name} version`, { skip }, async () => {
		const r = await db.version()
		assert.equal(r.ok, true, r.ok ? '' : r.error.message)
		if (r.ok) assert.ok(r.result.length > 0, 'empty version string')
	})

	test(`${name} kind/title/user`, { skip }, () => {
		assert.equal(db.kind(), name)
		assert.ok(db.title().length > 0, 'empty title')
		assert.ok(db.user().length > 0, 'empty user')
	})

	test(`${name} exec with param`, { skip }, async () => {
		const r = await db.exec(selectOne, [{ name: 'v', value: 'hello' }])
		assert.equal(r.ok, true, r.ok ? '' : r.error.message)
		if (!r.ok) return
		assert.equal(r.result.length, 1)
		const row = r.result[0]!.rows[0] as Record<string, unknown>
		assert.equal(Object.values(row)[0], 'hello')
	})

	test(`${name} execStream events`, { skip }, async () => {
		const kinds: string[] = []
		let schemaLen = -1
		let rows = 0
		await db.execStream(selectOne, [{ name: 'v', value: 'hello' }], (ev) => {
			if (ev.kind === 'schema') { kinds.push('schema'); schemaLen = ev.schema.length }
			else if (ev.kind === 'row') { kinds.push('row'); rows++ }
			else if (ev.kind === 'rowsAffected') { kinds.push('rowsAffected') }
			else if (ev.kind === 'finish') { kinds.push('finish'); if (ev.error) kinds.push(`finish(${ev.error.message})`) }
		})
		assert.deepEqual(kinds, ['schema', 'row', 'finish'])
		assert.equal(schemaLen, 1)
		assert.equal(rows, 1)
	})

	// A committed transaction must actually persist its writes, and a rolled-back one must
	// discard them - a SELECT-only body proves neither. Both insert into the scratch table
	// and verify the row count with a SEPARATE query after the transaction settles.
	test(`${name} execTxDynamic commit persists the row`, { skip }, async () => {
		const created = await db.exec(create, [])
		assert.equal(created.ok, true, created.ok ? '' : created.error.message)
		if (!created.ok) return
		await withScratchDrop(db, drop, async () => {
			const r = await db.execTxDynamic(async (exec) => {
				const ins = await exec(insert, [])
				assert.equal(ins.rowsAffected, 1)
			})
			assert.equal(r.ok, true, r.ok ? '' : r.error.message)
			const sel = await db.exec(`SELECT COUNT(*) AS n FROM ${table}`, [])
			assert.equal(sel.ok, true, sel.ok ? '' : sel.error.message)
			if (sel.ok) assert.equal(Number(Object.values(sel.result[0]!.rows[0] as Record<string, unknown>)[0]), 1, 'the committed INSERT must persist')
		})
	})

	test(`${name} execTxDynamic rollback on throw discards the row`, { skip }, async () => {
		const created = await db.exec(create, [])
		assert.equal(created.ok, true, created.ok ? '' : created.error.message)
		if (!created.ok) return
		await withScratchDrop(db, drop, async () => {
			const r = await db.execTxDynamic(async (exec) => {
				await exec(insert, [])
				throw new Error('boom')
			})
			assert.equal(r.ok, false)
			if (!r.ok) {
				assert.match(r.error.message, /boom/)
				// review2 §2: a throw from the user's callback is the caller's own bug, not a
				// database failure — tell it apart via kind 'user' so retry logic doesn't loop.
				assert.equal(r.error.kind, 'user')
			}
			const sel = await db.exec(`SELECT COUNT(*) AS n FROM ${table}`, [])
			assert.equal(sel.ok, true, sel.ok ? '' : sel.error.message)
			if (sel.ok) assert.equal(Number(Object.values(sel.result[0]!.rows[0] as Record<string, unknown>)[0]), 0, 'the rolled-back INSERT must not persist')
		})
	})

	// review2 §2: a statement that fails inside the transaction is a 'query' error even
	// though it bubbles through the user's callback (which does not catch it).
	test(`${name} execTxDynamic query error is kind query`, { skip }, async () => {
		const r = await db.execTxDynamic(async (exec) => {
			await exec('SELECT * FROM', [])
		})
		assert.equal(r.ok, false)
		if (!r.ok) assert.equal(r.error.kind, 'query')
	})

	// review2 2.11: a placeholder with no matching param must fail fast with a clear
	// "param not found" - mssql and ora used to send the undeclared variable to the
	// server instead and answer with a DB error that does not name the missing param.
	test(`${name} exec missing param fails fast`, { skip }, async () => {
		const r = await db.exec(selectOne, [])
		assert.equal(r.ok, false)
		if (!r.ok) assert.match(r.error.message, /param not found/)
	})

	// review2 §2.3: DML streams an empty schema, then a rowsAffected count, then
	// finish - never a row - and exec() exposes the same count on its buffered result.
	test(`${name} rowsAffected on DML`, { skip }, async () => {
		const collect = async (sql: string) => {
			const kinds: string[] = []
			let count = -1
			let schemaLen = -1
			await db.execStream(sql, [], (ev) => {
				if (ev.kind === 'schema') { kinds.push('schema'); schemaLen = ev.schema.length }
				else if (ev.kind === 'row') kinds.push('row')
				else if (ev.kind === 'rowsAffected') { kinds.push('rowsAffected'); count = ev.count }
				else if (ev.kind === 'finish') { kinds.push('finish'); if (ev.error) kinds.push(`finish(${ev.error.message})`) }
			})
			return { kinds, count, schemaLen }
		}

		const created = await db.exec(create, [])
		assert.equal(created.ok, true, created.ok ? '' : created.error.message)
		if (!created.ok) return
		await withScratchDrop(db, drop, async () => {
			const ins = await collect(insert)
			assert.deepEqual(ins.kinds, ['schema', 'rowsAffected', 'finish'])
			assert.equal(ins.count, 1)
			assert.equal(ins.schemaLen, 0, 'DML must stream an empty schema')

			const upd = await collect(update)
			assert.deepEqual(upd.kinds, ['schema', 'rowsAffected', 'finish'])
			assert.equal(upd.count, 1)
			assert.equal(upd.schemaLen, 0, 'DML must stream an empty schema')

			const dl = await collect(del)
			assert.deepEqual(dl.kinds, ['schema', 'rowsAffected', 'finish'])
			assert.equal(dl.count, 1)
			assert.equal(dl.schemaLen, 0, 'DML must stream an empty schema')

			const reIns = await db.exec(insert, [])
			assert.equal(reIns.ok, true, reIns.ok ? '' : reIns.error.message)
			if (reIns.ok) assert.equal(reIns.result[0]?.rowsAffected, 1)
		})
	})

	// review4 §3.3/§3.2: a DML statement inside a transaction reports rowsAffected exactly
	// as exec/execStream do, and the callback's resolved value comes back as result. §3.3
	// unified the contract across all four dialects: DML reports rowsAffected, a SELECT
	// leaves it unset (its row count is not a "rows affected" count).
	test(`${name} execTxDynamic reports rowsAffected for DML and returns the value`, { skip }, async () => {
		const created = await db.exec(create, [])
		assert.equal(created.ok, true, created.ok ? '' : created.error.message)
		if (!created.ok) return
		await withScratchDrop(db, drop, async () => {
			const r = await db.execTxDynamic<number>(async (exec) => {
				const ins = await exec(insert, [])
				assert.equal(ins.rowsAffected, 1, 'tx INSERT must report rowsAffected')
				const upd = await exec(update, [])
				assert.equal(upd.rowsAffected, 1, 'tx UPDATE must report rowsAffected')
				const sel = await exec(selectOne, [{ name: 'v', value: 'x' }])
				assert.equal(sel.rowsAffected, undefined, 'tx SELECT must not report rowsAffected')
				const dl = await exec(del, [])
				assert.equal(dl.rowsAffected, 1, 'tx DELETE must report rowsAffected')
				return 42
			})
			assert.equal(r.ok, true, r.ok ? '' : r.error.message)
			if (r.ok) assert.equal(r.result, 42, 'tx value must come back as result')
		})
	})
}
