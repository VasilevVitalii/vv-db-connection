import { test, after } from 'node:test'
import assert from 'node:assert/strict'
import { DbConnection } from '../src/index'
import { fbTrigger } from '../src/meta/fb'
import { loadConnections, reachable, connHost, connPort, withScratchDrop, scratchName } from './helpers'
import type { TConnectionParam } from '../src/db/connection'

// ---------------------------------------------------------------------------
// unit: fbTrigger — битовая схема RDB$TRIGGER_TYPE (Firebird 3.0+).
// ---------------------------------------------------------------------------

test('fbTrigger: BEFORE INSERT', () => {
	assert.deepEqual(fbTrigger(1), { timing: 'before', events: ['insert'] })
})

test('fbTrigger: AFTER INSERT', () => {
	assert.deepEqual(fbTrigger(2), { timing: 'after', events: ['insert'] })
})

test('fbTrigger: BEFORE UPDATE', () => {
	assert.deepEqual(fbTrigger(3), { timing: 'before', events: ['update'] })
})

test('fbTrigger: BEFORE INSERT OR DELETE (type 25)', () => {
	assert.deepEqual(fbTrigger(25), { timing: 'before', events: ['insert', 'delete'] })
})

test('fbTrigger: BEFORE UPDATE OR INSERT (type 11, порядок событий сохранён)', () => {
	assert.deepEqual(fbTrigger(11), { timing: 'before', events: ['update', 'insert'] })
})

// ---------------------------------------------------------------------------
// live: db.meta.* на живых СУБД (.connect.json). Скип при отсутствии/недоступности.
// ---------------------------------------------------------------------------

const conns = await loadConnections()
const providers: Array<'mssql' | 'pg' | 'ora' | 'fb'> = ['mssql', 'pg', 'ora', 'fb']

// A run-wide unique name so a parallel job, a leftover from an interrupted run, or an
// unrelated same-named table in another schema can neither collide nor be dropped. The
// hex suffix keeps it within the shortest identifier limit (Firebird ~31 chars).
const table = scratchName('vv_meta_test')
const fkParent = scratchName('vv_meta_p')
const fkChild = scratchName('vv_meta_c')

const DDL: Record<'mssql' | 'pg' | 'ora' | 'fb', { create: string; drop: string }> = {
	mssql: { create: `CREATE TABLE ${table} (id INT NOT NULL PRIMARY KEY, name NVARCHAR(20) NULL)`, drop: `DROP TABLE ${table}` },
	pg: { create: `CREATE TABLE ${table} (id INTEGER PRIMARY KEY, name VARCHAR(20))`, drop: `DROP TABLE ${table}` },
	ora: { create: `CREATE TABLE ${table} (id NUMBER PRIMARY KEY, name VARCHAR2(20))`, drop: `DROP TABLE ${table}` },
	fb: { create: `CREATE TABLE ${table} (id INTEGER NOT NULL PRIMARY KEY, name VARCHAR(20))`, drop: `DROP TABLE ${table}` },
}

// Отдельная пара scratch-таблиц для listForeignKeys: дочерняя ссылается на id родителя
// инлайновым REFERENCES (имя ограничения СУБД генерирует сама), поэтому в ответе должны
// появиться обе стороны (table → child, referencedTable → parent) и колонки
// parent_id → id. Имена короче основного, чтобы Oracle/Firebird не ругались на длину
// идентификатора (>30/31 символа).
const FK_DDL: Record<'mssql' | 'pg' | 'ora' | 'fb', { parent: string; child: string; dropChild: string; dropParent: string }> = {
	mssql: {
		parent: `CREATE TABLE ${fkParent} (id INT NOT NULL PRIMARY KEY)`,
		child: `CREATE TABLE ${fkChild} (id INT NOT NULL PRIMARY KEY, parent_id INT NULL REFERENCES ${fkParent}(id))`,
		dropChild: `DROP TABLE ${fkChild}`,
		dropParent: `DROP TABLE ${fkParent}`,
	},
	pg: {
		parent: `CREATE TABLE ${fkParent} (id INTEGER PRIMARY KEY)`,
		child: `CREATE TABLE ${fkChild} (id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES ${fkParent}(id))`,
		dropChild: `DROP TABLE ${fkChild}`,
		dropParent: `DROP TABLE ${fkParent}`,
	},
	ora: {
		parent: `CREATE TABLE ${fkParent} (id NUMBER PRIMARY KEY)`,
		child: `CREATE TABLE ${fkChild} (id NUMBER PRIMARY KEY, parent_id NUMBER REFERENCES ${fkParent}(id))`,
		dropChild: `DROP TABLE ${fkChild}`,
		dropParent: `DROP TABLE ${fkParent}`,
	},
	fb: {
		parent: `CREATE TABLE ${fkParent} (id INTEGER NOT NULL PRIMARY KEY)`,
		child: `CREATE TABLE ${fkChild} (id INTEGER NOT NULL PRIMARY KEY, parent_id INTEGER REFERENCES ${fkParent}(id))`,
		dropChild: `DROP TABLE ${fkChild}`,
		dropParent: `DROP TABLE ${fkParent}`,
	},
}

for (const name of providers) {
	const conn = (conns?.[name] as TConnectionParam | undefined) ?? null
	const skip: string | false = conn
		? ((await reachable(connHost(conn), connPort(conn))) ? false : `${name}: host unreachable`)
		: `${name}: .connect.json missing`

	if (!conn) {
		test(`${name} meta (no connection)`, { skip: skip || 'no connection' }, () => {})
		continue
	}

	const db = new DbConnection(conn)
	after(async () => { await db.close() })

	test(`${name} meta: listSchemas`, { skip }, async () => {
		const r = await db.meta.listSchemas()
		assert.equal(r.ok, true, r.ok ? '' : r.error.message)
		if (!r.ok) return
		assert.ok(Array.isArray(r.result))
		if (name === 'fb') assert.deepEqual(r.result, [])
	})

	test(`${name} meta: listTables`, { skip }, async () => {
		const r = await db.meta.listTables()
		assert.equal(r.ok, true, r.ok ? '' : r.error.message)
		if (!r.ok) return
		assert.ok(Array.isArray(r.result))
		for (const t of r.result) {
			assert.equal(typeof t.name, 'string')
			assert.ok(t.name.length > 0, 'empty table name')
		}
	})

	test(`${name} meta: listViews`, { skip }, async () => {
		const r = await db.meta.listViews()
		assert.equal(r.ok, true, r.ok ? '' : r.error.message)
		if (r.ok) assert.ok(Array.isArray(r.result))
	})

	test(`${name} meta: listRoutines`, { skip }, async () => {
		const r = await db.meta.listRoutines()
		assert.equal(r.ok, true, r.ok ? '' : r.error.message)
		if (r.ok) assert.ok(Array.isArray(r.result))
	})

	test(`${name} meta: listSequences`, { skip }, async () => {
		const r = await db.meta.listSequences()
		assert.equal(r.ok, true, r.ok ? '' : r.error.message)
		if (r.ok) assert.ok(Array.isArray(r.result))
	})

	test(`${name} meta: listTriggers`, { skip }, async () => {
		const r = await db.meta.listTriggers()
		assert.equal(r.ok, true, r.ok ? '' : r.error.message)
		if (r.ok) assert.ok(Array.isArray(r.result))
	})

	test(`${name} meta: listForeignKeys (без фильтра)`, { skip }, async () => {
		const r = await db.meta.listForeignKeys()
		assert.equal(r.ok, true, r.ok ? '' : r.error.message)
		if (r.ok) assert.ok(Array.isArray(r.result))
	})

	test(`${name} meta: describeTable/listIndexes/listConstraints на scratch-таблице`, { skip }, async () => {
		const created = await db.exec(DDL[name].create, [])
		assert.equal(created.ok, true, created.ok ? '' : created.error.message)
		if (!created.ok) return
		await withScratchDrop(db, DDL[name].drop, async () => {
			// Схему берём из listTables — дефолтная схема пользователя (dbo/public) может
			// не совпадать с предполагаемой, а Oracle/Firebird ищут по имени без схемы.
			const tables = await db.meta.listTables()
			assert.equal(tables.ok, true, tables.ok ? '' : tables.error.message)
			if (!tables.ok) return
			const found = tables.result.find((t) => t.name.toLowerCase() === table.toLowerCase())
			assert.ok(found, 'scratch table not listed by listTables')
			// Один объект фильтра из найденной записи: после assert.ok(found) fallback-имена
			// (found?.name ?? table) недостижимы, а фактические schema/name из listTables —
			// источник истины для всех трёх вызовов.
			const filter = { schema: found.schema ?? null, table: found.name }

			const desc = await db.meta.describeTable(filter)
			assert.equal(desc.ok, true, desc.ok ? '' : desc.error.message)
			if (!desc.ok) return
			assert.equal(desc.result.name.toLowerCase(), table.toLowerCase())
			assert.equal(desc.result.columns.length, 2)
			assert.deepEqual(desc.result.primaryKey.map((c) => c.toLowerCase()), ['id'])

			const idx = await db.meta.listIndexes(filter)
			assert.equal(idx.ok, true, idx.ok ? '' : idx.error.message)
			if (idx.ok) assert.ok(idx.result.length >= 1, 'PK index not reported')

			const cons = await db.meta.listConstraints(filter)
			assert.equal(cons.ok, true, cons.ok ? '' : cons.error.message)
			if (cons.ok) assert.ok(cons.result.some((c) => c.type === 'primary_key'), 'PK constraint not reported')
		})
	})

	test(`${name} meta: listForeignKeys отображает таблицы и колонки дочернего FK`, { skip }, async () => {
		const createdParent = await db.exec(FK_DDL[name].parent, [])
		assert.equal(createdParent.ok, true, createdParent.ok ? '' : createdParent.error.message)
		if (!createdParent.ok) return
		// FK требует, чтобы дочерняя таблица удалялась первой: внешний withScratchDrop
		// снимает родителя только после того, как внутренний снял ребёнка (включая путь,
		// где создание ребёнка или тело теста упали).
		await withScratchDrop(db, FK_DDL[name].dropParent, async () => {
			const createdChild = await db.exec(FK_DDL[name].child, [])
			assert.equal(createdChild.ok, true, createdChild.ok ? '' : createdChild.error.message)
			if (!createdChild.ok) return
			await withScratchDrop(db, FK_DDL[name].dropChild, async () => {
				const r = await db.meta.listForeignKeys()
				assert.equal(r.ok, true, r.ok ? '' : r.error.message)
				if (!r.ok) return
				// Oracle/Firebird складывают некотированные имена в верхний регистр, mssql/pg
				// сохраняют регистр — сравнение регистронезависимое.
				const fk = r.result.find((f) =>
					f.table.toLowerCase() === fkChild.toLowerCase() &&
					f.referencedTable.toLowerCase() === fkParent.toLowerCase(),
				)
				assert.ok(fk, `FK ${fkChild} -> ${fkParent} not reported by listForeignKeys`)
				assert.deepEqual(fk.columns.map((c) => c.toLowerCase()), ['parent_id'])
				assert.deepEqual(fk.referencedColumns.map((c) => c.toLowerCase()), ['id'])
			})
		})
	})
}
