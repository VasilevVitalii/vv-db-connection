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

// Вторая scratch-таблица с отличимыми колонками (id2 — первичный ключ, email — уникальное
// ограничение): если listIndexes/listConstraints по первой таблице проигнорируют filter и
// вернут объекты всей базы, в ответе окажутся объекты второй таблицы, и проверки ниже это
// поймают. PK назван id2, а не id, чтобы утечку второй таблицы нельзя было пропустить:
// обе таблицы имели бы колонку id, и find() по primary проверил бы только первый найденный.
const secondTable = scratchName('vv_meta_uni')
const SECOND_DDL: Record<'mssql' | 'pg' | 'ora' | 'fb', { create: string; drop: string }> = {
	mssql: { create: `CREATE TABLE ${secondTable} (id2 INT NOT NULL PRIMARY KEY, email NVARCHAR(50) NULL UNIQUE)`, drop: `DROP TABLE ${secondTable}` },
	pg: { create: `CREATE TABLE ${secondTable} (id2 INTEGER PRIMARY KEY, email VARCHAR(50) UNIQUE)`, drop: `DROP TABLE ${secondTable}` },
	ora: { create: `CREATE TABLE ${secondTable} (id2 NUMBER PRIMARY KEY, email VARCHAR2(50) UNIQUE)`, drop: `DROP TABLE ${secondTable}` },
	fb: { create: `CREATE TABLE ${secondTable} (id2 INTEGER NOT NULL PRIMARY KEY, email VARCHAR(50) UNIQUE)`, drop: `DROP TABLE ${secondTable}` },
}

// Триггеры на основной и второй scratch-таблицах для listTriggers: проверяем, что каталог
// возвращает каждый с ожидаемой таблицей, фазой и событиями, и что фильтр table изолирует
// результат (триггер второй таблицы не попадает в ответ по первой). pg требует отдельную
// trigger-функцию, поэтому create/drop — массивы в порядке создания и обратном порядке
// удаления (у pg DROP TRIGGER должен идти раньше DROP FUNCTION).
const triggerName = scratchName('vv_meta_trg')
const pgTriggerFn = scratchName('vv_meta_trgf')
const secondTriggerName = scratchName('vv_meta_trg2')
const pgSecondTriggerFn = scratchName('vv_meta_trgf2')
type TTriggerDdl = { create: string[]; drop: string[]; timing: 'before' | 'after'; events: Array<'insert' | 'update' | 'delete'> }
const makeTriggerDdl = (tbl: string, trg: string, pgFn: string): Record<'mssql' | 'pg' | 'ora' | 'fb', TTriggerDdl> => ({
	mssql: {
		create: [`CREATE TRIGGER ${trg} ON ${tbl} AFTER INSERT AS BEGIN SET NOCOUNT ON; END`],
		drop: [`DROP TRIGGER ${trg}`],
		timing: 'after',
		events: ['insert'],
	},
	pg: {
		create: [
			`CREATE FUNCTION ${pgFn}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END; $$`,
			`CREATE TRIGGER ${trg} BEFORE INSERT OR UPDATE ON ${tbl} EXECUTE FUNCTION ${pgFn}()`,
		],
		drop: [
			`DROP TRIGGER ${trg} ON ${tbl}`,
			`DROP FUNCTION ${pgFn}()`,
		],
		timing: 'before',
		events: ['insert', 'update'],
	},
	ora: {
		create: [`CREATE TRIGGER ${trg} AFTER INSERT ON ${tbl} BEGIN NULL; END;`],
		drop: [`DROP TRIGGER ${trg}`],
		timing: 'after',
		events: ['insert'],
	},
	fb: {
		create: [`CREATE TRIGGER ${trg} FOR ${tbl} ACTIVE AFTER INSERT POSITION 0 AS BEGIN END`],
		drop: [`DROP TRIGGER ${trg}`],
		timing: 'after',
		events: ['insert'],
	},
})
const TRIGGER_DDL = makeTriggerDdl(table, triggerName, pgTriggerFn)
const SECOND_TRIGGER_DDL = makeTriggerDdl(secondTable, secondTriggerName, pgSecondTriggerFn)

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

	test(`${name} meta: listTriggers возвращает созданные триггеры (таблица/фаза/события, изоляция по table)`, { skip }, async () => {
		const created = await db.exec(DDL[name].create, [])
		assert.equal(created.ok, true, created.ok ? '' : created.error.message)
		if (!created.ok) return
		await withScratchDrop(db, DDL[name].drop, async () => {
			// Вторая таблица создаётся внутри первого withScratchDrop, чтобы первая
			// гарантированно удалялась даже при падении создания второй.
			const second = await db.exec(SECOND_DDL[name].create, [])
			assert.equal(second.ok, true, second.ok ? '' : second.error.message)
			if (!second.ok) return
			await withScratchDrop(db, SECOND_DDL[name].drop, async () => {
				const ddl = TRIGGER_DDL[name]
				const ddl2 = SECOND_TRIGGER_DDL[name]
				// Запоминаем, сколько объектов create реально создано: если один из них упадёт,
				// удаляем только созданное (pg: функция есть, триггер нет → дропаем функцию).
				// Для каждого триггера — свой счётчик.
				let made = 0
				let made2 = 0
				let bodyFailed = false
				let bodyErr: unknown = null
				try {
					for (const sql of ddl.create) {
						const c = await db.exec(sql, [])
						assert.equal(c.ok, true, c.ok ? '' : c.error.message)
						if (!c.ok) return
						made += 1
					}
					for (const sql of ddl2.create) {
						const c = await db.exec(sql, [])
						assert.equal(c.ok, true, c.ok ? '' : c.error.message)
						if (!c.ok) return
						made2 += 1
					}
					// Дефолтную схему (dbo/public) берём из listTables — тот же источник истины,
					// что и в тесте describeTable выше.
					const tables = await db.meta.listTables()
					assert.equal(tables.ok, true, tables.ok ? '' : tables.error.message)
					if (!tables.ok) return
					const found = tables.result.find((t) => t.name.toLowerCase() === table.toLowerCase())
					assert.ok(found, 'scratch table not listed by listTables')
					const foundSecond = tables.result.find((t) => t.name.toLowerCase() === secondTable.toLowerCase())
					assert.ok(foundSecond, 'second scratch table not listed by listTables')
					const trgFilter = { schema: found.schema ?? undefined, table: found.name }
					const trgFilter2 = { schema: foundSecond.schema ?? undefined, table: foundSecond.name }

					const r = await db.meta.listTriggers(trgFilter)
					assert.equal(r.ok, true, r.ok ? '' : r.error.message)
					if (!r.ok) return
					const trg = r.result.find((t) => t.name.toLowerCase() === triggerName.toLowerCase())
					assert.ok(trg, `created trigger ${triggerName} not reported by listTriggers`)
					if (!trg) return
					assert.equal(trg.table.toLowerCase(), table.toLowerCase(), 'the trigger must reference the scratch table')
					assert.equal(trg.timing, ddl.timing, 'the trigger phase must match the DDL')
					assert.deepEqual(trg.events, ddl.events, 'the trigger events must match the DDL')
					assert.equal(trg.enabled, true, 'the created trigger must be enabled')
					// Изоляция: триггер второй таблицы не должен попасть в результат по первой,
					// даже при полностью проигнорированном фильтре table.
					const leaked = r.result.some((t) => t.name.toLowerCase() === secondTriggerName.toLowerCase())
					assert.equal(leaked, false, 'listTriggers must not return triggers of another table')

					// Позитивная проверка: триггер второй таблицы реально виден по ней, иначе
					// отрицательная проверка выше прошла бы вхолостую.
					const r2 = await db.meta.listTriggers(trgFilter2)
					assert.equal(r2.ok, true, r2.ok ? '' : r2.error.message)
					if (!r2.ok) return
					const trg2 = r2.result.find((t) => t.name.toLowerCase() === secondTriggerName.toLowerCase())
					assert.ok(trg2, `created trigger ${secondTriggerName} not reported by listTriggers`)
					if (!trg2) return
					assert.equal(trg2.table.toLowerCase(), secondTable.toLowerCase(), 'the second trigger must reference the second scratch table')
					assert.equal(trg2.timing, ddl2.timing, 'the second trigger phase must match the DDL')
					assert.deepEqual(trg2.events, ddl2.events, 'the second trigger events must match the DDL')
					assert.equal(trg2.enabled, true, 'the created second trigger must be enabled')
				} catch (err) {
					bodyFailed = true
					bodyErr = err
					throw err
				} finally {
					// Удаляем созданные объекты в обратном порядке создания (DROP TRIGGER у pg
					// раньше DROP FUNCTION), не давая сбою очистки подменить сбой тела теста.
					let cleanupErr: unknown = null
					const dropCreated = async (ddl: TTriggerDdl, made: number): Promise<void> => {
						for (const sql of ddl.drop.slice(ddl.drop.length - made)) {
							try {
								const d = await db.exec(sql, [])
								if (!d.ok) cleanupErr = cleanupErr ?? new Error(`trigger cleanup failed: ${d.error.message}`)
							} catch (err) {
								cleanupErr = cleanupErr ?? (err instanceof Error ? err : new Error('trigger cleanup threw', { cause: err }))
							}
						}
					}
					await dropCreated(ddl2, made2)
					await dropCreated(ddl, made)
					if (cleanupErr != null) {
						if (bodyFailed) throw new AggregateError([bodyErr, cleanupErr], 'trigger test body and trigger cleanup both failed')
						throw cleanupErr
					}
				}
			})
		})
	})

	test(`${name} meta: describeTable/listIndexes/listConstraints на scratch-таблице`, { skip }, async () => {
		const created = await db.exec(DDL[name].create, [])
		assert.equal(created.ok, true, created.ok ? '' : created.error.message)
		if (!created.ok) return
		await withScratchDrop(db, DDL[name].drop, async () => {
			// Вторая таблица создаётся внутри первого withScratchDrop, чтобы первая таблица
			// гарантированно удалялась даже при падении создания второй.
			const second = await db.exec(SECOND_DDL[name].create, [])
			assert.equal(second.ok, true, second.ok ? '' : second.error.message)
			if (!second.ok) return
			await withScratchDrop(db, SECOND_DDL[name].drop, async () => {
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
				// Вторая таблица тоже должна быть видна каталогу — иначе отрицательная
				// проверка утечки ниже ничего не доказывает: если listIndexes/listConstraints
				// по ней вернут пусто, отсутствие email в ответе по первой таблице прошло бы
				// вхолостую. Источник истины — та же запись из listTables.
				const foundSecond = tables.result.find((t) => t.name.toLowerCase() === secondTable.toLowerCase())
				assert.ok(foundSecond, 'second scratch table not listed by listTables')
				const filterSecond = { schema: foundSecond.schema ?? null, table: foundSecond.name }

				const desc = await db.meta.describeTable(filter)
				assert.equal(desc.ok, true, desc.ok ? '' : desc.error.message)
				if (!desc.ok) return
				assert.equal(desc.result.name.toLowerCase(), table.toLowerCase())
				assert.equal(desc.result.columns.length, 2)
				assert.deepEqual(desc.result.primaryKey.map((c) => c.toLowerCase()), ['id'])

				const idx = await db.meta.listIndexes(filter)
				assert.equal(idx.ok, true, idx.ok ? '' : idx.error.message)
				if (idx.ok) {
					const pkIdx = idx.result.find((i) => i.primary)
					assert.ok(pkIdx, 'PK index of the target table not reported')
					const pkCols = pkIdx.columns.map((c) => c.name?.toLowerCase()).filter((n): n is string => n !== undefined)
					assert.deepEqual(pkCols, ['id'], 'the PK index must cover the id column')
					// Изоляция по всем колонкам второй таблицы (email и id2): find() по primary
					// проверил бы только первый найденный PK, поэтому при одинаковых именах PK
					// (id) утечка PK второй таблицы осталась бы незамеченной. Отличимая колонка
					// id2 делает утечку проверяемой.
					const leaked = idx.result.some((i) => i.columns.some((c) => {
						const n = (c.name ?? '').toLowerCase()
						return n === 'email' || n === 'id2'
					}))
					assert.equal(leaked, false, 'listIndexes must not return indexes of another table (email/id2 column leaked)')
					// Позитивная проверка: email-индекс второй таблицы реально виден по ней,
					// иначе отрицательная проверка выше прошла бы вхолостую. Заодно проверяем
					// изоляцию в другую сторону (id не должен протечь во вторую таблицу).
					const idx2 = await db.meta.listIndexes(filterSecond)
					assert.equal(idx2.ok, true, idx2.ok ? '' : idx2.error.message)
					if (idx2.ok) {
						const emailIdx = idx2.result.some((i) => i.columns.some((c) => (c.name ?? '').toLowerCase() === 'email'))
						assert.equal(emailIdx, true, 'listIndexes must report the email index of the second table')
						const pk2 = idx2.result.find((i) => i.primary)
						assert.ok(pk2, 'PK index of the second table not reported')
						const pk2Cols = pk2.columns.map((c) => c.name?.toLowerCase()).filter((n): n is string => n !== undefined)
						assert.deepEqual(pk2Cols, ['id2'], 'the second table PK index must cover the id2 column')
						const leaked2 = idx2.result.some((i) => i.columns.some((c) => (c.name ?? '').toLowerCase() === 'id'))
						assert.equal(leaked2, false, 'listIndexes of the second table must not return indexes of the first table (id column leaked)')
					}
				}

				const cons = await db.meta.listConstraints(filter)
				assert.equal(cons.ok, true, cons.ok ? '' : cons.error.message)
				if (cons.ok) {
					const pk = cons.result.find((c) => c.type === 'primary_key')
					assert.ok(pk, 'PK constraint of the target table not reported')
					assert.deepEqual(pk.columns.map((c) => c.toLowerCase()), ['id'], 'the PK constraint must cover the id column')
					// Изоляция по всем колонкам второй таблицы (email и id2), как и для индексов:
					// find() по primary_key проверил бы только первый найденный PK.
					const leaked = cons.result.some((c) => c.columns.some((col) => {
						const n = col.toLowerCase()
						return n === 'email' || n === 'id2'
					}))
					assert.equal(leaked, false, 'listConstraints must not return constraints of another table (email/id2 column leaked)')
					// Позитивная проверка: email-ограничение второй таблицы реально видно по ней,
					// и изоляция в другую сторону (id не должен протечь во вторую таблицу).
					const cons2 = await db.meta.listConstraints(filterSecond)
					assert.equal(cons2.ok, true, cons2.ok ? '' : cons2.error.message)
					if (cons2.ok) {
						// Проверяем точный контракт: уникальное ограничение ровно на одной колонке
						// email. Подстрока по любой колонке (или ограничение с лишней колонкой)
						// не должна засчитываться за нужное ограничение.
						const emailCons = cons2.result.some((c) => c.type === 'unique' && c.columns.length === 1 && c.columns[0].toLowerCase() === 'email')
						assert.equal(emailCons, true, 'listConstraints must report a single-column unique constraint on email of the second table')
						const pk2 = cons2.result.find((c) => c.type === 'primary_key')
						assert.ok(pk2, 'PK constraint of the second table not reported')
						assert.deepEqual(pk2.columns.map((c) => c.toLowerCase()), ['id2'], 'the second table PK constraint must cover the id2 column')
						const leaked2 = cons2.result.some((c) => c.columns.some((col) => col.toLowerCase() === 'id'))
						assert.equal(leaked2, false, 'listConstraints of the second table must not return constraints of the first table (id column leaked)')
					}
				}
			})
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
				const matching = r.result.filter((f) =>
					f.table.toLowerCase() === fkChild.toLowerCase() &&
					f.referencedTable.toLowerCase() === fkParent.toLowerCase(),
				)
				assert.equal(matching.length, 1, `exactly one FK ${fkChild} -> ${fkParent} must be reported (got ${matching.length})`)
				const fk = matching[0]!
				assert.deepEqual(fk.columns.map((c) => c.toLowerCase()), ['parent_id'])
				assert.deepEqual(fk.referencedColumns.map((c) => c.toLowerCase()), ['id'])
			})
		})
	})
}
