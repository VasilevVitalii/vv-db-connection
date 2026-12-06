import { test, after } from 'node:test'
import assert from 'node:assert/strict'
import { DbConnection } from '../src/index'
import { fbTrigger, fbCatalog } from '../src/meta/fb'
import { pgCatalog } from '../src/meta/pg'
import { mssqlCatalog } from '../src/meta/mssql'
import { oraCatalog } from '../src/meta/ora'
import { DbMeta } from '../src/meta/index'
import { pgCategoryByOid, typeCategory } from '../src/meta/common'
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
// unit: регрессионные тесты находок #27–#35 (моки DbConnection, без живой БД).
// ---------------------------------------------------------------------------

type RowSet = Array<Record<string, unknown>>

// Мок DbConnection: каждый вызов exec() отдаёт очередной набор строк (FIFO). Каталоги
// вызывают queryRows синхронно в фиксированном порядке, поэтому порядок rowsets совпадает
// с порядком SQL-запросов; текст запросов накапливается в sqlLog.
function metaDb(kind: string, rowsets: RowSet[], sqlLog: string[] = []): DbConnection {
	let i = 0
	return {
		kind: () => kind,
		exec: async (sql: string) => {
			sqlLog.push(sql)
			const rows = rowsets[i] ?? []
			i++
			return { ok: true, result: [{ schema: [], rows }] }
		},
	} as unknown as DbConnection
}

// #27: DATA_DEFAULT виртуальной колонки нельзя выдавать за DEFAULT.
test('meta ora: виртуальная колонка не выдаёт DATA_DEFAULT за defaultValue', async () => {
	const sqlLog: string[] = []
	const db = metaDb('ora', [
		[{ name: 'APP' }],
		[{ schema_name: 'APP', object_name: 'T', object_type: 'TABLE', obj_comment: null }],
		[
			{ position: 1, name: 'ID', data_type: 'NUMBER', data_type_owner: null, char_len: null, data_length: 22, num_precision: null, num_scale: null, nullable: 'N', default_value: '1', virtual_column: 'NO', obj_comment: null },
			{ position: 2, name: 'V', data_type: 'NUMBER', data_type_owner: null, char_len: null, data_length: 22, num_precision: null, num_scale: null, nullable: 'Y', default_value: 'ID + 1', virtual_column: 'YES', obj_comment: null },
		],
		[{ name: 'ID' }],
	], sqlLog)
	const r = await oraCatalog.describeTable(db, { schema: 'APP', table: 'T' })
	assert.ok(r.ok)
	assert.equal(r.result.columns[0]!.defaultValue, '1')
	assert.equal(r.result.columns[1]!.defaultValue, null)
	assert.ok(sqlLog[2]!.includes('virtual_column AS virtual_column'))
})

// #29: имя типа формируется в SQL — пользовательский тип квалифицируется схемой
// (quote_ident, не зависит от search_path), массив — по элементу, а dataType в JS больше
// не приводится к нижнему регистру; встроенные имена сохраняют format_type().
test('meta pg: пользовательский тип квалифицируется схемой, встроенный массив сохраняет имя', async () => {
	const sqlLog: string[] = []
	const db = metaDb('pg', [
		[{ version_num: 150000 }],
		[{ relkind: 'r', comment: null }],
		[
			{ position: 1, name: 'status', data_type: '"app"."Status"', base_oid: 1043, char_len: 20, num_precision: null, num_scale: null, is_nullable: 'NO', default_value: null, comment: null },
			{ position: 2, name: 'nums', data_type: 'integer[]', base_oid: 1007, char_len: null, num_precision: null, num_scale: null, is_nullable: 'YES', default_value: null, comment: null },
		],
		[],
	], sqlLog)
	const r = await pgCatalog.describeTable(db, { schema: 'public', table: 't' })
	assert.ok(r.ok)
	assert.equal(r.result.columns[0]!.dataType, '"app"."Status"')
	assert.equal(r.result.columns[0]!.typeCategory, 'string')
	assert.equal(r.result.columns[1]!.dataType, 'integer[]')
	assert.equal(r.result.columns[1]!.typeCategory, 'integer')
	const colsSql = sqlLog[2]!
	assert.ok(colsSql.includes('quote_ident(tn.nspname)'))
	assert.ok(colsSql.includes('LEFT JOIN pg_type et ON et.oid = t.typelem'))
	assert.ok(!colsSql.includes('format_type(a.atttypid, a.atttypmod) AS fmt_type'))
	assert.ok(!colsSql.includes("'ARRAY'"))
})

// #30: границы многомерного массива — через запятую внутри одной пары скобок.
test('meta fb: многомерный массив — integer[1:3,0:9], не integer[1:3][0:9]', async () => {
	const db = metaDb('fb', [
		[{ relation_name: 'ARR_T', is_view: 0, comment: null }],
		[{ field_position: 1, name: 'GRID', field_type: 8, field_sub_type: 0, char_len: null, field_precision: null, scale: null, dimensions: 2, null_flag: 1, default_source: null, comment: null }],
		[],
		[
			{ name: 'GRID', dimension: 0, lower_bound: 1, upper_bound: 3 },
			{ name: 'GRID', dimension: 1, lower_bound: 0, upper_bound: 9 },
		],
	])
	const r = await fbCatalog.describeTable(db, { schema: null, table: 'ARR_T' })
	assert.ok(r.ok)
	assert.equal(r.result.columns[0]!.dataType, 'integer[1:3,0:9]')
})

// #31: RDB$DEFAULT_SOURCE читается без обрезки хвоста — завершающий перевод строки после
// однострочного комментария сохраняется (срезается только префикс DEFAULT).
test('meta fb: defaultValue сохраняет хвостовой перевод строки DEFAULT-выражения', async () => {
	const db = metaDb('fb', [
		[{ relation_name: 'DEF_T', is_view: 0, comment: null }],
		[{ field_position: 1, name: 'C1', field_type: 8, field_sub_type: 0, char_len: null, field_precision: null, scale: null, dimensions: 0, null_flag: 1, column_default_source: 'DEFAULT 42 -- active default\n', comment: null }],
		[],
		[],
	])
	const r = await fbCatalog.describeTable(db, { schema: null, table: 'DEF_T' })
	assert.ok(r.ok)
	assert.equal(r.result.columns[0]!.defaultValue, '42 -- active default\n')
})

// #45 (scan-20261206-0057): совет при неоднозначном имени не должен предлагать SQL-кавычки —
// API принимает имя без кавычек, и передача `"Foo"` (с кавычками) не совпала бы с каталоговым
// Foo, дав NO_SUCH_TABLE вместо выбора объекта. Просим точное имя как оно хранится (регистр).
test('meta fb: совет при неоднозначности без SQL-кавычек', async () => {
	const db = metaDb('fb', [
		[],
		[
			{ relation_name: 'Foo', is_view: 0, comment: null },
			{ relation_name: 'FOO', is_view: 0, comment: null },
		],
	])
	const r = await fbCatalog.describeTable(db, { schema: null, table: 'foo' })
	assert.equal(r.ok, false)
	if (!r.ok) {
		assert.equal(r.error.code, 'AMBIGUOUS_OBJECT')
		assert.match(r.error.message, /pass the exact name as stored \(case-sensitive\), without SQL quotes/)
		assert.doesNotMatch(r.error.message, /quoted/)
	}
})

// #32: LEFT JOIN сохраняет видимый FK без прав на родителя и возвращает явную ошибку
// неполных метаданных вместо молчаливой потери ключа (INNER JOIN) или null-имени.
test('meta mssql: FK без прав на родительскую таблицу — явная ошибка, а не потеря', async () => {
	const db = metaDb('mssql', [
		[{ name: 'FK_CHILD', schema_name: 'dbo', table_name: 'child', referenced_schema: null, referenced_table: null, on_delete: 'CASCADE', on_update: 'NO ACTION' }],
		[{ name: 'FK_CHILD', schema_name: 'dbo', table_name: 'child', column_name: 'pid', referenced_column: null }],
	])
	const r = await mssqlCatalog.listForeignKeys(db, { schema: 'dbo', table: 'child' })
	assert.equal(r.ok, false)
	if (!r.ok) {
		assert.equal(r.error.kind, 'query')
		assert.match(r.error.message, /incomplete foreign-key metadata/)
	}
})

// #33: columnstore (type 6) хранит key_ordinal = 0 для всех колонок — порядок ORDER(...)
// задаёт column_store_order_ordinal; колонка вне ключа (order 0) идёт последней.
test('meta mssql: columnstore — порядок из column_store_order_ordinal', async () => {
	const db = metaDb('mssql', [[{ has_cs: 1 }], [
		{ schema_name: 'dbo', name: 'CCI', is_unique: false, is_primary: false, column_name: 'c1', is_descending: false, index_type: 6, key_ordinal: 0, index_column_id: 1, cs_order_ordinal: 2 },
		{ schema_name: 'dbo', name: 'CCI', is_unique: false, is_primary: false, column_name: 'c2', is_descending: false, index_type: 6, key_ordinal: 0, index_column_id: 2, cs_order_ordinal: 1 },
		{ schema_name: 'dbo', name: 'CCI', is_unique: false, is_primary: false, column_name: 'c3', is_descending: false, index_type: 6, key_ordinal: 0, index_column_id: 3, cs_order_ordinal: 0 },
		{ schema_name: 'dbo', name: 'IX_B', is_unique: false, is_primary: false, column_name: 'col_b', is_descending: true, index_type: 2, key_ordinal: 2, index_column_id: 2, cs_order_ordinal: 0 },
		{ schema_name: 'dbo', name: 'IX_B', is_unique: false, is_primary: false, column_name: 'col_a', is_descending: false, index_type: 2, key_ordinal: 1, index_column_id: 1, cs_order_ordinal: 0 },
	]])
	const r = await mssqlCatalog.listIndexes(db, { schema: 'dbo', table: 't' })
	assert.ok(r.ok)
	const cci = r.result.find((x) => x.name === 'CCI')!
	const ix = r.result.find((x) => x.name === 'IX_B')!
	assert.deepEqual(cci.columns.map((c) => c.name), ['c2', 'c1', 'c3'])
	assert.deepEqual(ix.columns.map((c) => c.name), ['col_a', 'col_b'])
})

// #34: DbMeta.listIndexes сортирует по имени (регрессия сортировки; schema сохраняется).
test('meta DbMeta: listIndexes сортирует индексы по имени', async () => {
	const db = metaDb('mssql', [[{ has_cs: 1 }], [
		{ schema_name: 'dbo', name: 'idx_b', is_unique: false, is_primary: false, column_name: 'c', is_descending: false, index_type: 2, key_ordinal: 1, index_column_id: 1, cs_order_ordinal: 0 },
		{ schema_name: 'dbo', name: 'idx_a', is_unique: false, is_primary: false, column_name: 'c', is_descending: false, index_type: 2, key_ordinal: 1, index_column_id: 1, cs_order_ordinal: 0 },
	]])
	const m = new DbMeta(db)
	const r = await m.listIndexes({ schema: 'dbo', table: 't' })
	assert.ok(r.ok)
	assert.deepEqual(r.result.map((x) => x.name), ['idx_a', 'idx_b'])
	assert.deepEqual(r.result.map((x) => x.schema), ['dbo', 'dbo'])
})

// #35: OID 18 ('char') и 1002 ('char'[]) — строковая категория, а не 'other'.
test('meta pg: OID 18 и 1002 классифицируются как string', () => {
	assert.equal(pgCategoryByOid(18), 'string')
	assert.equal(pgCategoryByOid(1002), 'string')
})

// ---------------------------------------------------------------------------
// unit: регрессионные тесты находок #23–#31 (scan-20261205-0011).
// ---------------------------------------------------------------------------

// #23: DATA_DEFAULT без обрезки хвоста — завершающий перевод строки после однострочного
// комментария «-- …» сохраняется, чтобы следующий токен DDL не попал в комментарий.
test('meta ora: defaultValue сохраняет хвостовой перевод строки после «-- …»', async () => {
	const db = metaDb('ora', [
		[{ name: 'APP' }],
		[{ schema_name: 'APP', object_name: 'T', object_type: 'TABLE', obj_comment: null }],
		[{ position: 1, name: 'C1', data_type: 'VARCHAR2', data_type_owner: null, char_len: 20, data_length: 20, num_precision: null, num_scale: null, nullable: 'Y', default_value: '42 -- active\n', virtual_column: 'NO', obj_comment: null }],
		[],
	])
	const r = await oraCatalog.describeTable(db, { schema: 'APP', table: 'T' })
	assert.ok(r.ok)
	assert.equal(r.result.columns[0]!.defaultValue, '42 -- active\n')
})

// #24: у bitmap join index колонка из ALL_IND_COLUMNS принадлежит присоединённой таблице —
// её имя не выдаётся за локальный ключ (name: null), локальная колонка сохраняется.
test('meta ora: bitmap join index — чужая колонка не выдаётся за локальный ключ', async () => {
	const db = metaDb('ora', [
		[{ name: 'APP' }],
		[{ schema_name: 'APP', object_name: 'FACT', object_type: 'TABLE', obj_comment: null }],
		[
			{ owner: 'APP', name: 'BJ', uniqueness: 'NONUNIQUE', column_name: 'PK', descend: 'ASC', expr_position: null, column_expression: null, col_table_owner: 'DIM', col_table_name: 'D' },
			{ owner: 'APP', name: 'IX_LOCAL', uniqueness: 'NONUNIQUE', column_name: 'DK', descend: 'ASC', expr_position: null, column_expression: null, col_table_owner: 'APP', col_table_name: 'FACT' },
		],
		[],
		[{ name: 'DK' }],
	])
	const r = await oraCatalog.listIndexes(db, { schema: 'APP', table: 'FACT' })
	assert.ok(r.ok)
	const bj = r.result.find((x) => x.name === '"APP"."BJ"')!
	const ix = r.result.find((x) => x.name === '"APP"."IX_LOCAL"')!
	assert.equal(bj.columns[0]!.name, null)
	assert.equal(ix.columns[0]!.name, 'DK')
})

// #25/#26: массив определяется по совпадению OID с typarray элемента (typcategory='A' не
// является доказательством), встроенные имена — целиком через format_type (сохраняет
// модификатор bit(8)); модификатор user-типа и элемента массива — из format_type.
test('meta pg: массив — по typarray элемента, встроенный тип — format_type', async () => {
	const sqlLog: string[] = []
	const db = metaDb('pg', [
		[{ version_num: 150000 }],
		[{ relkind: 'r', comment: null }],
		[{ position: 1, name: 'b', data_type: 'bit(8)', base_oid: 1560, char_len: null, num_precision: null, num_scale: null, is_nullable: 'YES', default_value: null, comment: null }],
		[],
	], sqlLog)
	const r = await pgCatalog.describeTable(db, { schema: 'public', table: 't' })
	assert.ok(r.ok)
	assert.equal(r.result.columns[0]!.dataType, 'bit(8)')
	const colsSql = sqlLog[2]!
	assert.ok(colsSql.includes('et.typarray = t.oid'))
	assert.ok(!colsSql.includes("typcategory = 'A'"))
	assert.ok(colsSql.includes('format_type(a.atttypid, a.atttypmod)'))
	assert.ok(colsSql.includes('format_type(t.oid, a.atttypmod)'))
	assert.ok(colsSql.includes('format_type(et.oid, a.atttypmod)'))
})

// #26: listRoutines тоже не должен считать массивом тип с typcategory='A' и ELEMENT, не
// являющийся typarray.
test('meta pg: listRoutines — массив по typarray, не по typcategory', async () => {
	const sqlLog: string[] = []
	const db = metaDb('pg', [[{ schema_name: 'public', name: 'f', prokind: 'f', arg_types: [] }]], sqlLog)
	await pgCatalog.listRoutines(db, { schema: 'public' })
	assert.ok(sqlLog[0]!.includes('ty.typelem <> 0 AND et.typarray = ty.oid'))
	assert.ok(!sqlLog[0]!.includes("ty.typcategory = 'A'"))
})

// #27: standalone DEFAULT (CREATE DEFAULT … AS …) — хвост выражения сохраняется, срезается
// только пробельный префикс после AS.
test('meta mssql: standalone DEFAULT сохраняет хвостовой перевод строки после «-- …»', async () => {
	const db = metaDb('mssql', [
		[{ object_id: 1, object_type: 'U', schema_name: 'dbo', object_name: 'T', comment: null }],
		[{ has_hidden: 1 }],
		[{ position: 1, name: 'C1', data_type: 'int', is_user_defined: false, base_type_name: 'int', max_length: 4, precision: 10, scale: 0, is_nullable: true, inline_default: null, standalone_default: 'CREATE DEFAULT d AS 42 -- x\n', comment: null }],
		[],
	])
	const r = await mssqlCatalog.describeTable(db, { schema: 'dbo', table: 'T' })
	assert.ok(r.ok)
	assert.equal(r.result.columns[0]!.defaultValue, '42 -- x\n')
})

// #28: на SQL Server ≤2019 sys.index_columns не содержит column_store_order_ordinal —
// listIndexes не должен падать даже для B-tree; порядок ORDER(...) подменяется константой.
test('meta mssql: listIndexes без column_store_order_ordinal не падает', async () => {
	const sqlLog: string[] = []
	const db = metaDb('mssql', [
		[{ has_cs: 0 }],
		[{ schema_name: 'dbo', name: 'IX', is_unique: false, is_primary: false, column_name: 'c', is_descending: false, index_type: 2, key_ordinal: 1, index_column_id: 1, cs_order_ordinal: 0 }],
	], sqlLog)
	const r = await mssqlCatalog.listIndexes(db, { schema: 'dbo', table: 't' })
	assert.ok(r.ok)
	assert.equal(r.result[0]!.columns[0]!.name, 'c')
	assert.ok(sqlLog[0]!.includes('COL_LENGTH'))
	assert.ok(sqlLog[1]!.includes('CAST(0 AS int) AS cs_order_ordinal'))
	assert.ok(!sqlLog[1]!.includes('ic.column_store_order_ordinal'))
})

// #29: XML- и пространственные индексы (type 3/4) не отфильтровываются по
// is_included_column — флаг «включённая колонка» значим только для B-tree.
test('meta mssql: XML/пространственные индексы не фильтруются по is_included_column', async () => {
	const sqlLog: string[] = []
	const db = metaDb('mssql', [[{ has_cs: 1 }], []], sqlLog)
	await mssqlCatalog.listIndexes(db, { schema: 'dbo', table: 't' })
	const sql = sqlLog[1]!
	assert.ok(sql.includes('i.type IN (3, 4)'))
	assert.ok(sql.includes('i.type NOT IN (1, 2, 3, 4, 5, 6)'))
})

// #30: имя типа «"char"» (format_type возвращает в кавычках) и его массив «"char"[]»
// классифицируются как string согласованно с OID 18/1002.
test('meta pg: имя «"char"» и «"char"[]» классифицируются как string', () => {
	assert.equal(typeCategory('pg', '"char"'), 'string')
	assert.equal(typeCategory('pg', '"char"[]'), 'string')
})

// #31: listConstraints без схемы читает одноимённые таблицы разных владельцев Oracle —
// каждая запись несёт schema (владельца таблицы).
test('meta ora: listConstraints возвращает schema владельца таблицы', async () => {
	const db = metaDb('ora', [
		[{ schema_name: 'APP', object_name: 'T', object_type: 'TABLE', obj_comment: null }],
		[{ owner: 'APP', name: 'T_PK', type: 'P', column_name: 'ID' }],
		[],
	])
	const r = await oraCatalog.listConstraints(db, { schema: null, table: 'T' })
	assert.ok(r.ok)
	assert.equal(r.result[0]!.schema, 'APP')
})

// ---------------------------------------------------------------------------
// unit: регрессионные тесты находок #22–#27 (scan-20261205-0012).
// ---------------------------------------------------------------------------

// #22: ALL_TABLES.DROPPED не заполняется (NULL) для секционированных таблиц — фильтр
// `t.dropped = 'NO'` исключал бы их. Исключаем только DROPPED='YES', NULL сохраняем.
test('meta ora: фильтр dropped исключает только YES, сохраняя NULL', async () => {
	const sqlLog: string[] = []
	const db = metaDb('ora', [
		[{ name: 'APP' }],
		[{ schema_name: 'APP', object_name: 'T', object_type: 'TABLE', obj_comment: null }],
	], sqlLog)
	const r = await oraCatalog.listTables(db, { schema: 'APP' })
	assert.ok(r.ok)
	assert.ok(sqlLog[1]!.includes("(t.dropped IS NULL OR t.dropped = 'NO')"))
	assert.ok(!sqlLog[1]!.includes("t.dropped = 'NO' AND"))
})

// #22 (describeTable): обе ветки resolveOraObject тоже исключают только DROPPED='YES'.
test('meta ora: describeTable не исключает секционированную таблицу по dropped', async () => {
	const sqlLog: string[] = []
	const db = metaDb('ora', [
		[{ name: 'APP' }],
		[],
		[{ schema_name: 'APP', object_name: 'T', object_type: 'TABLE', obj_comment: null }],
		[{ position: 1, name: 'ID', data_type: 'NUMBER', data_type_owner: null, char_len: null, data_length: 22, num_precision: null, num_scale: null, nullable: 'N', default_value: null, virtual_column: 'NO', obj_comment: null }],
		[{ name: 'ID' }],
	], sqlLog)
	const r = await oraCatalog.describeTable(db, { schema: 'APP', table: 'T' })
	assert.ok(r.ok)
	assert.ok(sqlLog[1]!.includes("(t.dropped IS NULL OR t.dropped = 'NO')"))
	assert.ok(sqlLog[2]!.includes("(t.dropped IS NULL OR t.dropped = 'NO')"))
})

// #23: сравнение relname/nspname с параметром без явного типа приводит параметр к
// каталожному типу name (обрезание до 63 байт) — сравнение должно идти как text.
test('meta pg: relname/nspname сравниваются как text (без обрезания до 63 байт)', async () => {
	const sqlLog: string[] = []
	const db = metaDb('pg', [
		[{ version_num: 150000 }],
		[{ relkind: 'r', comment: null }],
		[{ position: 1, name: 'id', data_type: 'integer', base_oid: 23, char_len: null, num_precision: null, num_scale: null, is_nullable: 'NO', default_value: null, comment: null }],
		[],
	], sqlLog)
	const r = await pgCatalog.describeTable(db, { schema: 'public', table: 't' })
	assert.ok(r.ok)
	for (const sql of sqlLog.slice(1)) {
		assert.ok(sql.includes('c.relname::text = :table'), `relname must be compared as text: ${sql}`)
		assert.ok(sql.includes('n.nspname::text = :schema'), `nspname must be compared as text: ${sql}`)
		assert.ok(!sql.includes('c.relname = :table'), `relname must not be compared as name: ${sql}`)
		assert.ok(!sql.includes('n.nspname = :schema'), `nspname must not be compared as name: ${sql}`)
	}
})

// #23 (listForeignKeys): стороны FK сравниваются как text.
test('meta pg: listForeignKeys сравнивает имена сторон как text', async () => {
	const sqlLog: string[] = []
	const db = metaDb('pg', [[{ version_num: 150000 }], [], []], sqlLog)
	const r = await pgCatalog.listForeignKeys(db, { schema: 's', table: 't' })
	assert.ok(r.ok)
	assert.ok(sqlLog[0]!.includes('server_version_num'))
	assert.ok(sqlLog[1]!.includes('n1.nspname::text = :schema'))
	assert.ok(sqlLog[1]!.includes('c1.relname::text = :table'))
	assert.ok(sqlLog[1]!.includes('n2.nspname::text = :schema'))
	assert.ok(sqlLog[1]!.includes('c2.relname::text = :table'))
	assert.ok(!sqlLog[1]!.includes('n1.nspname = :schema'))
	assert.ok(!sqlLog[1]!.includes('c1.relname = :table'))
})

// #24: ON DELETE SET NULL (col)/SET DEFAULT (col) хранит список колонок в
// pg_constraint.confdelsetcols — список терять нельзя.
test('meta pg: FK с ON DELETE SET NULL (col) возвращает список колонок', async () => {
	const sqlLog: string[] = []
	const db = metaDb('pg', [
		[{ version_num: 150000 }],
		[
			{ name: 'fk_set', schema_name: 'public', table_name: 'child', referenced_schema: 'public', referenced_table: 'parent', on_delete: 'n', on_update: 'a', on_delete_cols: ['x', 'y'] },
			{ name: 'fk_plain', schema_name: 'public', table_name: 'child', referenced_schema: 'public', referenced_table: 'parent', on_delete: 'c', on_update: 'a', on_delete_cols: null },
		],
		[
			{ name: 'fk_set', schema_name: 'public', table_name: 'child', column_name: 'pid', referenced_column: 'id' },
			{ name: 'fk_plain', schema_name: 'public', table_name: 'child', column_name: 'pid', referenced_column: 'id' },
		],
	], sqlLog)
	const r = await pgCatalog.listForeignKeys(db, {})
	assert.ok(r.ok)
	assert.ok(sqlLog[1]!.includes('confdelsetcols'))
	assert.deepEqual(r.result.find((f) => f.name === 'fk_set')!.onDeleteColumns, ['x', 'y'])
	assert.equal(r.result.find((f) => f.name === 'fk_plain')!.onDeleteColumns, null)
})

// #25: порядок ORDER(...) упорядоченного columnstore используется для сортировки, но
// раньше не попадал в результат — упорядоченный и неупорядоченный columnstore были
// неразличимы. orderOrdinal сохраняет порядковый номер ORDER для каждой ключевой колонки.
test('meta mssql: упорядоченный columnstore сохраняет orderOrdinal', async () => {
	const db = metaDb('mssql', [[{ has_cs: 1 }], [
		{ schema_name: 'dbo', name: 'CCI', is_unique: false, is_primary: false, column_name: 'c1', is_descending: false, index_type: 6, key_ordinal: 0, index_column_id: 1, cs_order_ordinal: 2 },
		{ schema_name: 'dbo', name: 'CCI', is_unique: false, is_primary: false, column_name: 'c2', is_descending: false, index_type: 6, key_ordinal: 0, index_column_id: 2, cs_order_ordinal: 1 },
		{ schema_name: 'dbo', name: 'CCI', is_unique: false, is_primary: false, column_name: 'c3', is_descending: false, index_type: 6, key_ordinal: 0, index_column_id: 3, cs_order_ordinal: 0 },
		{ schema_name: 'dbo', name: 'CCI_UN', is_unique: false, is_primary: false, column_name: 'u1', is_descending: false, index_type: 6, key_ordinal: 0, index_column_id: 1, cs_order_ordinal: 0 },
		{ schema_name: 'dbo', name: 'CCI_UN', is_unique: false, is_primary: false, column_name: 'u2', is_descending: false, index_type: 6, key_ordinal: 0, index_column_id: 2, cs_order_ordinal: 0 },
	]])
	const r = await mssqlCatalog.listIndexes(db, { schema: 'dbo', table: 't' })
	assert.ok(r.ok)
	const cci = r.result.find((x) => x.name === 'CCI')!
	assert.deepEqual(cci.columns.map((c) => c.name), ['c2', 'c1', 'c3'])
	assert.deepEqual(cci.columns.map((c) => c.orderOrdinal), [1, 2, undefined])
	const cciUn = r.result.find((x) => x.name === 'CCI_UN')!
	assert.deepEqual(cciUn.columns.map((c) => c.orderOrdinal), [undefined, undefined])
})

// #26: listConstraints возвращал schema из аргумента, а не из каталога — при CI-сортировке
// запрос со схемой sales находил таблицу в схеме Sales, но возвращал sales.
test('meta mssql: listConstraints возвращает schema из каталога', async () => {
	const sqlLog: string[] = []
	const db = metaDb('mssql', [
		[{ name: 'T_PK', type: 'PK', column_name: 'ID', schema_name: 'Sales' }],
		[{ name: 'CK', expression: 'x > 0', column_name: null, schema_name: 'Sales' }],
	], sqlLog)
	const r = await mssqlCatalog.listConstraints(db, { schema: 'sales', table: 't' })
	assert.ok(r.ok)
	assert.equal(r.result[0]!.schema, 'Sales')
	assert.equal(r.result[1]!.schema, 'Sales')
	assert.ok(sqlLog[0]!.includes('s.name AS schema_name'))
	assert.ok(sqlLog[1]!.includes('s.name AS schema_name'))
})

// #27: DbMeta.listConstraints сортировал ограничения только по имени — без схемы
// одноимённые ограничения из разных схем шли в порядке драйвера. Используем byNameSchema.
test('meta DbMeta: listConstraints сортирует по имени, затем по схеме', async () => {
	const db = metaDb('mssql', [[
		{ name: 'CK_SAME', expression: 'x > 0', column_name: null, schema_name: 'ZETA' },
		{ name: 'CK_SAME', expression: 'x > 0', column_name: null, schema_name: 'ALPHA' },
		{ name: 'CK_OTHER', expression: 'x > 0', column_name: null, schema_name: 'ALPHA' },
	]])
	const m = new DbMeta(db)
	const r = await m.listConstraints({ schema: 'dbo', table: 't', type: 'check' })
	assert.ok(r.ok)
	assert.deepEqual(r.result.map((c) => `${c.schema}:${c.name}`), ['ALPHA:CK_OTHER', 'ALPHA:CK_SAME', 'ZETA:CK_SAME'])
})

// ---------------------------------------------------------------------------
// unit: регрессионные тесты находок #22–#29 (scan-20261205-0013).
// ---------------------------------------------------------------------------

// #22: ALL_INDEXES.INDEX_TYPE='LOB' — служебные индексы хранения LOB-колонок; их не
// должно быть в списке пользовательских индексов — исключаем в SQL.
test('meta ora: listIndexes исключает служебные LOB-индексы', async () => {
	const sqlLog: string[] = []
	const db = metaDb('ora', [
		[{ name: 'APP' }],
		[{ schema_name: 'APP', object_name: 'T', object_type: 'TABLE', obj_comment: null }],
		[],
		[],
		[],
	], sqlLog)
	const r = await oraCatalog.listIndexes(db, { schema: 'APP', table: 'T' })
	assert.ok(r.ok)
	assert.deepEqual(r.result, [])
	assert.ok(sqlLog[2]!.includes("i.index_type <> 'LOB'"))
})

// #23: SYS_OP_DESCEND("col") восстанавливает имя колонки только при реальном DESC и
// точном совпадении с реальной колонкой таблицы — те же проверки, что и для простого
// идентификатора "col". Иначе (не DESC или колонка не из таблицы) — name: null.
test('meta ora: SYS_OP_DESCEND восстанавливается только при DESC и реальной колонке', async () => {
	const db = metaDb('ora', [
		[{ name: 'APP' }],
		[{ schema_name: 'APP', object_name: 'T', object_type: 'TABLE', obj_comment: null }],
		[
			{ owner: 'APP', name: 'IX_DESC_OK', uniqueness: 'NONUNIQUE', column_name: 'SYS_NC00001$', descend: 'DESC', expr_position: 1, column_expression: 'SYS_OP_DESCEND("DK")', col_table_owner: 'APP', col_table_name: 'T' },
			{ owner: 'APP', name: 'IX_ASC', uniqueness: 'NONUNIQUE', column_name: 'SYS_NC00001$', descend: 'ASC', expr_position: 1, column_expression: 'SYS_OP_DESCEND("DK")', col_table_owner: 'APP', col_table_name: 'T' },
			{ owner: 'APP', name: 'IX_OTHER_COL', uniqueness: 'NONUNIQUE', column_name: 'SYS_NC00001$', descend: 'DESC', expr_position: 1, column_expression: 'SYS_OP_DESCEND("NOPE")', col_table_owner: 'APP', col_table_name: 'T' },
		],
		[],
		[{ name: 'DK' }],
	])
	const r = await oraCatalog.listIndexes(db, { schema: 'APP', table: 'T' })
	assert.ok(r.ok)
	assert.equal(r.result.find((x) => x.name === '"APP"."IX_DESC_OK"')!.columns[0]!.name, 'DK')
	assert.equal(r.result.find((x) => x.name === '"APP"."IX_ASC"')!.columns[0]!.name, null)
	assert.equal(r.result.find((x) => x.name === '"APP"."IX_OTHER_COL"')!.columns[0]!.name, null)
})

// #24: pg_constraint.confdelsetcols появился только в PG 15; на PG 14 ссылка на колонку
// роняла бы listForeignKeys. На <15 on_delete_cols подменяется NULL без обращения к колонке.
test('meta pg: listForeignKeys на PG 14 не обращается к confdelsetcols', async () => {
	const sqlLog: string[] = []
	const db = metaDb('pg', [
		[{ version_num: 140000 }],
		[],
		[],
	], sqlLog)
	const r = await pgCatalog.listForeignKeys(db, {})
	assert.ok(r.ok)
	assert.deepEqual(r.result, [])
	assert.ok(sqlLog[0]!.includes('server_version_num'))
	assert.ok(!sqlLog[1]!.includes('confdelsetcols'))
	assert.ok(sqlLog[1]!.includes('CAST(NULL AS text[]) AS on_delete_cols'))
})

// #25: пользовательский подтип BLOB (ненулевой, отличный от 1) сводился к «blob» —
// терялась семантика подтипа. Ненулевые подтипы ≠1 возвращаем как «blob sub_type N»,
// 0/1 — binary/text, без значения — blob.
test('meta fb: пользовательский BLOB-подтип сохраняется', async () => {
	const db = metaDb('fb', [
		[{ relation_name: 'BLOB_T', is_view: 0, comment: null }],
		[
			{ field_position: 0, name: 'BIN', field_type: 261, field_sub_type: 0, char_len: null, field_precision: null, scale: null, dimensions: 0, null_flag: 1, default_source: null, comment: null },
			{ field_position: 1, name: 'TXT', field_type: 261, field_sub_type: 1, char_len: null, field_precision: null, scale: null, dimensions: 0, null_flag: 1, default_source: null, comment: null },
			{ field_position: 2, name: 'USR', field_type: 261, field_sub_type: 7, char_len: null, field_precision: null, scale: null, dimensions: 0, null_flag: 1, default_source: null, comment: null },
			{ field_position: 3, name: 'NO_SUB', field_type: 261, field_sub_type: null, char_len: null, field_precision: null, scale: null, dimensions: 0, null_flag: 1, default_source: null, comment: null },
		],
		[],
		[],
	])
	const r = await fbCatalog.describeTable(db, { schema: null, table: 'BLOB_T' })
	assert.ok(r.ok)
	assert.equal(r.result.columns[0]!.dataType, 'blob sub_type binary')
	assert.equal(r.result.columns[1]!.dataType, 'blob sub_type text')
	assert.equal(r.result.columns[2]!.dataType, 'blob sub_type 7')
	assert.equal(r.result.columns[3]!.dataType, 'blob')
})

// #26: RDB$INDEX_INACTIVE не читался — неактивный индекс выдавался за обычный. Контракт
// описывает только действующие индексы (как mssql/pg), поэтому фильтруем неактивные в SQL.
test('meta fb: listIndexes исключает неактивные индексы', async () => {
	const sqlLog: string[] = []
	const db = metaDb('fb', [
		[{ relation_name: 'T', is_view: 0 }],
		[],
		[],
	], sqlLog)
	const r = await fbCatalog.listIndexes(db, { schema: null, table: 'T' })
	assert.ok(r.ok)
	assert.deepEqual(r.result, [])
	assert.ok(sqlLog[1]!.includes('RDB$INDEX_INACTIVE'))
})

// #27: обычные и фильтрованные индексы были неразличимы. Признак (has_filter) и выражение
// (filter_definition) возвращаем отдельно — определение может быть null даже при
// has_filter=1 (нет прав VIEW DEFINITION).
test('meta mssql: listIndexes различает обычные и фильтрованные индексы', async () => {
	const sqlLog: string[] = []
	const db = metaDb('mssql', [
		[{ has_cs: 1 }],
		[
			{ schema_name: 'dbo', name: 'IX_FILT', is_unique: false, is_primary: false, column_name: 'c', is_descending: false, index_type: 2, key_ordinal: 1, index_column_id: 1, cs_order_ordinal: 0, has_filter: true, filter_definition: 'c IS NOT NULL' },
			{ schema_name: 'dbo', name: 'IX_PLAIN', is_unique: false, is_primary: false, column_name: 'c', is_descending: false, index_type: 2, key_ordinal: 1, index_column_id: 1, cs_order_ordinal: 0, has_filter: false, filter_definition: null },
			{ schema_name: 'dbo', name: 'IX_FILT_HIDDEN', is_unique: false, is_primary: false, column_name: 'c', is_descending: false, index_type: 2, key_ordinal: 1, index_column_id: 1, cs_order_ordinal: 0, has_filter: true, filter_definition: null },
		],
	], sqlLog)
	const r = await mssqlCatalog.listIndexes(db, { schema: 'dbo', table: 't' })
	assert.ok(r.ok)
	assert.equal(r.result.find((x) => x.name === 'IX_FILT')!.filtered, true)
	assert.equal(r.result.find((x) => x.name === 'IX_FILT')!.filterDefinition, 'c IS NOT NULL')
	assert.equal(r.result.find((x) => x.name === 'IX_PLAIN')!.filtered, false)
	assert.equal(r.result.find((x) => x.name === 'IX_PLAIN')!.filterDefinition, null)
	assert.equal(r.result.find((x) => x.name === 'IX_FILT_HIDDEN')!.filtered, true)
	assert.equal(r.result.find((x) => x.name === 'IX_FILT_HIDDEN')!.filterDefinition, null)
	assert.ok(sqlLog[1]!.includes('i.has_filter'))
	assert.ok(sqlLog[1]!.includes('i.filter_definition'))
})

// #28: quoted-имя «"CHAR"» (пользовательский тип) нижним регистром складывалось со
// встроенным «"char"» (OID 18) и ошибочно получало string. Встроенный «"char"»
// распознаётся только по точному написанию; любой иной quoted identifier — 'other'.
test('meta pg: пользовательский тип «"CHAR"» не классифицируется как встроенный «"char"»', () => {
	assert.equal(typeCategory('pg', '"char"'), 'string')
	assert.equal(typeCategory('pg', '"char"[]'), 'string')
	assert.equal(typeCategory('pg', '"CHAR"'), 'other')
	assert.equal(typeCategory('pg', '"CHAR"[]'), 'other')
	assert.equal(typeCategory('pg', '"Char"'), 'other')
})

// #29 + #43 (scan-20261206-0052): Oracle без схемы при нескольких совпадениях одного имени
// возвращает ошибку неоднозначности. Совет зависит от того, различает ли совпадения схема:
// разные владельцы — «схема + имя», один владелец — точное написание имени объекта.
test('meta ora: describeTable без схемы при нескольких владельцах — ошибка неоднозначности', async () => {
	const db = metaDb('ora', [
		[
			{ schema_name: 'APP', object_name: 'T', object_type: 'TABLE', obj_comment: null },
			{ schema_name: 'OTHER', object_name: 'T', object_type: 'TABLE', obj_comment: null },
		],
	])
	const r = await oraCatalog.describeTable(db, { schema: null, table: 'T' })
	assert.equal(r.ok, false)
	if (!r.ok) {
		assert.equal(r.error.code, 'AMBIGUOUS_OBJECT')
		assert.match(r.error.message, /pass the exact schema and object name/)
	}
})

// #43 (scan-20261206-0052): APP.FOO и APP."Foo" — разные объекты одного владельца; совет
// «укажите схему» здесь бесполезен, различает их только точное написание имени объекта.
test('meta ora: describeTable без схемы при одном владельце — совет точного написания имени', async () => {
	const db = metaDb('ora', [
		[
			{ schema_name: 'APP', object_name: 'FOO', object_type: 'TABLE', obj_comment: null },
			{ schema_name: 'APP', object_name: 'Foo', object_type: 'TABLE', obj_comment: null },
		],
	])
	const r = await oraCatalog.describeTable(db, { schema: null, table: 'foo' })
	assert.equal(r.ok, false)
	if (!r.ok) {
		assert.equal(r.error.code, 'AMBIGUOUS_OBJECT')
		assert.match(r.error.message, /pass the exact spelling of the object name/)
	}
})

// ---------------------------------------------------------------------------
// unit: регрессионные тесты находок #14–#17 (scan-20261206-0001).
// ---------------------------------------------------------------------------

// #14: колонка REF хранит имя объектного типа в DATA_TYPE, а признак ссылки — отдельно в
// DATA_TYPE_MOD ('REF'). Без префикса REF-колонка получила бы тот же dataType, что и
// колонка, хранящая объект напрямую, поэтому REF добавляется перед именем типа.
test('meta ora: REF-колонка получает префикс REF перед квалифицированным именем типа', async () => {
	const sqlLog: string[] = []
	const db = metaDb('ora', [
		[{ name: 'APP' }],
		[{ schema_name: 'APP', object_name: 'T', object_type: 'TABLE', obj_comment: null }],
		[
			{ position: 1, name: 'OBJ', data_type: 'PERSON_T', data_type_owner: 'APP', data_type_mod: null, char_len: null, data_length: null, num_precision: null, num_scale: null, nullable: 'Y', default_value: null, virtual_column: 'NO', obj_comment: null },
			{ position: 2, name: 'REF_C', data_type: 'PERSON_T', data_type_owner: 'APP', data_type_mod: 'REF', char_len: null, data_length: null, num_precision: null, num_scale: null, nullable: 'Y', default_value: null, virtual_column: 'NO', obj_comment: null },
		],
		[],
	], sqlLog)
	const r = await oraCatalog.describeTable(db, { schema: 'APP', table: 'T' })
	assert.ok(r.ok)
	assert.equal(r.result.columns[0]!.dataType, '"APP"."PERSON_T"')
	assert.equal(r.result.columns[1]!.dataType, 'REF "APP"."PERSON_T"')
	assert.ok(sqlLog[2]!.includes('data_type_mod AS data_type_mod'))
})

// #15: standalone DEFAULT (CREATE DEFAULT … AS 0;) — sys.sql_modules хранит определение
// вместе с терминатором ';', и при подстановке в DEFAULT хвостовой ';' давал бы невалидный
// DDL. Терминатор срезается только как отдельный SQL-токен вне строк и комментариев;
// перевод строки после однострочного комментария сохраняется.
test('meta mssql: standalone DEFAULT срезает завершающий терминатор «;»', async () => {
	const db = metaDb('mssql', [
		[{ object_id: 1, object_type: 'U', schema_name: 'dbo', object_name: 'T', comment: null }],
		[{ has_hidden: 1 }],
		[
			{ position: 1, name: 'A', data_type: 'int', is_user_defined: false, base_type_name: 'int', max_length: 4, precision: 10, scale: 0, is_nullable: true, inline_default: null, standalone_default: 'CREATE DEFAULT dbo.d AS 0;', comment: null },
			{ position: 2, name: 'B', data_type: 'int', is_user_defined: false, base_type_name: 'int', max_length: 4, precision: 10, scale: 0, is_nullable: true, inline_default: null, standalone_default: 'CREATE DEFAULT dbo.d AS 42 -- x\n;', comment: null },
			{ position: 3, name: 'C', data_type: 'int', is_user_defined: false, base_type_name: 'int', max_length: 4, precision: 10, scale: 0, is_nullable: true, inline_default: null, standalone_default: "CREATE DEFAULT dbo.d AS 'a;b';", comment: null },
		],
		[],
	])
	const r = await mssqlCatalog.describeTable(db, { schema: 'dbo', table: 'T' })
	assert.ok(r.ok)
	assert.equal(r.result.columns[0]!.defaultValue, '0')
	assert.equal(r.result.columns[1]!.defaultValue, '42 -- x\n')
	assert.equal(r.result.columns[2]!.defaultValue, "'a;b'")
})

// #16: CAST(ep.value AS nvarchar(4000)) молча обрезал бы комментарий длиннее 4000 символов —
// читаем ep.value как nvarchar(max) во всех четырёх запросах (describeTable: head + cols).
test('meta mssql: describeTable читает комментарии как nvarchar(max)', async () => {
	const sqlLog: string[] = []
	const db = metaDb('mssql', [
		[{ object_id: 1, object_type: 'U', schema_name: 'dbo', object_name: 'T', comment: null }],
		[{ has_hidden: 1 }],
		[{ position: 1, name: 'C1', data_type: 'int', is_user_defined: false, base_type_name: 'int', max_length: 4, precision: 10, scale: 0, is_nullable: true, inline_default: null, standalone_default: null, comment: null }],
		[],
	], sqlLog)
	const r = await mssqlCatalog.describeTable(db, { schema: 'dbo', table: 'T' })
	assert.ok(r.ok)
	assert.ok(sqlLog[0]!.includes('nvarchar(max)') && !sqlLog[0]!.includes('nvarchar(4000)'))
	assert.ok(sqlLog[2]!.includes('nvarchar(max)') && !sqlLog[2]!.includes('nvarchar(4000)'))
})

// #16 (listTables/listViews): те же два запроса тоже читают комментарий без обрезки.
test('meta mssql: listTables/listViews читают комментарии как nvarchar(max)', async () => {
	const sqlLog: string[] = []
	const db = metaDb('mssql', [[], []], sqlLog)
	await mssqlCatalog.listTables(db, {})
	await mssqlCatalog.listViews(db, {})
	for (const sql of sqlLog) {
		assert.ok(sql.includes('nvarchar(max)'), sql)
		assert.ok(!sql.includes('nvarchar(4000)'), sql)
	}
})

// #17: модификатор внутри кавычек — часть имени пользовательского типа. «"char"(3)» (и его
// массив «"char"(3)[]») не должен превращаться во встроенный «"char"» и получать string:
// обработка quoted-имени идёт ДО снятия модификатора и нормализации пробелов.
test('meta pg: quoted-тип «"char"(3)» классифицируется как other, а не string', () => {
	assert.equal(typeCategory('pg', '"char"'), 'string')
	assert.equal(typeCategory('pg', '"char"[]'), 'string')
	assert.equal(typeCategory('pg', '"char"(3)'), 'other')
	assert.equal(typeCategory('pg', '"char"(3)[]'), 'other')
	assert.equal(typeCategory('pg', 'char(3)'), 'string')
	assert.equal(typeCategory('pg', 'character(20)'), 'string')
})

// #15 (scan-20261206-0002): DATA_DEFAULT у GENERATED AS IDENTITY — вызов NEXTVAL внутренней
// последовательности (ISEQ$$_…), а не обычный DEFAULT. Выдавать его за defaultValue нельзя:
// перенос привязал бы новую таблицу к последовательности исходной, а identity-колонку из
// него не воспроизвести.
test('meta ora: identity-колонка не выдаёт DATA_DEFAULT за defaultValue', async () => {
	const sqlLog: string[] = []
	const db = metaDb('ora', [
		[{ name: 'APP' }],
		[{ schema_name: 'APP', object_name: 'T', object_type: 'TABLE', obj_comment: null }],
		[
			{ position: 1, name: 'ID', data_type: 'NUMBER', data_type_owner: null, char_len: null, data_length: 22, num_precision: null, num_scale: null, nullable: 'N', default_value: '"ISEQ$$_123456".nextval', virtual_column: 'NO', identity_column: 'YES', obj_comment: null },
			{ position: 2, name: 'N', data_type: 'NUMBER', data_type_owner: null, char_len: null, data_length: 22, num_precision: null, num_scale: null, nullable: 'Y', default_value: '42', virtual_column: 'NO', identity_column: 'NO', obj_comment: null },
		],
		[{ name: 'ID' }],
	], sqlLog)
	const r = await oraCatalog.describeTable(db, { schema: 'APP', table: 'T' })
	assert.ok(r.ok)
	assert.equal(r.result.columns[0]!.defaultValue, null)
	assert.equal(r.result.columns[1]!.defaultValue, '42')
	assert.ok(sqlLog[2]!.includes('identity_column AS identity_column'))
})

// #16 (scan-20261206-0002): признак NOT NULL домена нельзя переносить на колонку
// представления — внешний JOIN может вернуть NULL для строки без совпадения. Для view
// колонки всегда nullable (Firebird не хранит NOT NULL у колонок view).
test('meta fb: представление не наследует NOT NULL домена (внешний JOIN даёт NULL)', async () => {
	const db = metaDb('fb', [
		[{ relation_name: 'V', is_view: 1, comment: null }],
		[{ field_position: 1, name: 'R', field_type: 8, field_sub_type: 0, char_len: null, field_precision: null, scale: null, dimensions: 0, null_flag: 1, default_source: null, comment: null }],
		[],
		[],
	])
	const r = await fbCatalog.describeTable(db, { schema: null, table: 'V' })
	assert.ok(r.ok)
	assert.equal(r.result.objectType, 'view')
	assert.equal(r.result.columns[0]!.nullable, true)
})

// #17 (scan-20261206-0002): сортировка триггеров не учитывает tableSchema — после
// schema/name/table нужен tie-break по tableSchema, иначе одноимённые триггеры на
// одноимённых таблицах в разных схемах сравнивались бы как равные и их порядок зависел
// бы от драйвера.
test('meta DbMeta: listTriggers сортирует по tableSchema после schema/name/table', async () => {
	const db = metaDb('ora', [[
		{ schema_name: 'OWNER', name: 'TRG', table_name: 'T', table_schema: 'APP_B', trigger_type: 'BEFORE STATEMENT', status: 'ENABLED', triggering_event: 'INSERT' },
		{ schema_name: 'OWNER', name: 'TRG', table_name: 'T', table_schema: 'APP_A', trigger_type: 'BEFORE STATEMENT', status: 'ENABLED', triggering_event: 'INSERT' },
	]])
	const m = new DbMeta(db)
	const r = await m.listTriggers({})
	assert.ok(r.ok)
	assert.deepEqual(r.result.map((t) => t.tableSchema), ['APP_A', 'APP_B'])
})

// ---------------------------------------------------------------------------
// unit: регрессионные тесты находок #12–#13 (scan-20261206-0003).
// ---------------------------------------------------------------------------

// #12: listSequences включал внутренние последовательности identity-колонок (ISEQ$$_…):
// они видны в all_sequences, но воссоздание их отдельным CREATE SEQUENCE падает в Oracle.
// Исключаем по СВЯЗИ с каталогом identity-колонок (all_tab_identity_cols.sequence_name),
// а не по префиксу имени — тот скрыл бы пользовательскую последовательность.
test('meta ora: listSequences исключает identity-последовательности по каталогу, не по префиксу', async () => {
	const sqlLog: string[] = []
	const db = metaDb('ora', [[{ schema_name: 'APP', name: 'SEQ1' }]], sqlLog)
	const r = await oraCatalog.listSequences(db, {})
	assert.ok(r.ok)
	assert.deepEqual(r.result, [{ schema: 'APP', name: 'SEQ1' }])
	const sql = sqlLog[0]!
	assert.ok(sql.includes('all_tab_identity_cols'))
	assert.ok(sql.includes('sequence_name'))
	assert.ok(sql.includes('NOT EXISTS'))
	assert.ok(!sql.includes('ISEQ$$_'))
})

// #36 (scan-20261206-0045) + #42 (scan-20261206-0051): INSTEAD OF-триггер на вложенной
// коллекции представления (column_name != NULL) срабатывает при DML над элементами коллекции,
// а не над строками представления. Он входит в выдачу, но помечается именем колонки (column),
// чтобы его можно было отличить от триггера на самом представлении (column = null).
// Фильтра column_name IS NULL больше нет.
test('meta ora: listTriggers различает триггеры вложенных коллекций по column', async () => {
	const sqlLog: string[] = []
	const db = metaDb('ora', [[
		{ schema_name: 'OWNER', name: 'TRG_VIEW', table_name: 'V', table_schema: 'OWNER', trigger_type: 'INSTEAD OF', status: 'ENABLED', triggering_event: 'INSERT', column_name: null },
		{ schema_name: 'OWNER', name: 'TRG_NESTED', table_name: 'V', table_schema: 'OWNER', trigger_type: 'INSTEAD OF', status: 'ENABLED', triggering_event: 'INSERT', column_name: 'COLS' },
	]], sqlLog)
	const r = await oraCatalog.listTriggers(db, {})
	assert.ok(r.ok)
	assert.equal(r.result.length, 2)
	assert.equal(r.result[0]!.timing, 'instead_of')
	assert.equal(r.result[0]!.column, null)
	assert.equal(r.result[1]!.column, 'COLS')
	assert.ok(!sqlLog[0]!.includes('column_name IS NULL'))
	assert.ok(sqlLog[0]!.includes('column_name AS column_name'))
})

// #37 (scan-20261206-0046) + #40 (scan-20261206-0049 #1): встроенный XMLTYPE принадлежит
// схеме SYS, но DATA_TYPE_OWNER при этом не NULL — признак «пользовательский тип» для него не
// работает. Точная пара SYS+XMLTYPE классифицируется как встроенная (dataType='xmltype');
// одноимённый пользовательский тип (в т.ч. с регистром в кавычках — "Sys"."XmlType") остаётся
// квалифицированным, т.к. встроенные каталожные имена всегда в верхнем регистре.
test('meta ora: встроенный XMLTYPE схемы SYS не квалифицируется владельцем', async () => {
	const db = metaDb('ora', [
		[{ name: 'APP' }],
		[{ schema_name: 'APP', object_name: 'T', object_type: 'TABLE', obj_comment: null }],
		[
			{ position: 1, name: 'DOC', data_type: 'XMLTYPE', data_type_owner: 'SYS', char_len: null, data_length: null, num_precision: null, num_scale: null, nullable: 'Y', default_value: null, virtual_column: 'NO', identity_column: 'NO', obj_comment: null },
			{ position: 2, name: 'CUSTOM', data_type: 'XMLTYPE', data_type_owner: 'APP', char_len: null, data_length: null, num_precision: null, num_scale: null, nullable: 'Y', default_value: null, virtual_column: 'NO', identity_column: 'NO', obj_comment: null },
			{ position: 3, name: 'QUOTED', data_type: 'XmlType', data_type_owner: 'Sys', char_len: null, data_length: null, num_precision: null, num_scale: null, nullable: 'Y', default_value: null, virtual_column: 'NO', identity_column: 'NO', obj_comment: null },
		],
		[{ name: 'ID' }],
	])
	const r = await oraCatalog.describeTable(db, { schema: 'APP', table: 'T' })
	assert.ok(r.ok)
	assert.equal(r.result.columns[0]!.dataType, 'xmltype')
	assert.equal(r.result.columns[1]!.dataType, '"APP"."XMLTYPE"')
	assert.equal(r.result.columns[2]!.dataType, '"Sys"."XmlType"')
})

// #38 (scan-20261206-0047) + #39 (scan-20261206-0048) + #41 (scan-20261206-0049 #2):
// precision/scale берутся из каталога независимо от категории и ТОЛЬКО для встроенных
// NUMBER/FLOAT (DATA_TYPE_OWNER NULL) — NUMBER(5,0) → integer сохраняет 5/0, FLOAT(p) —
// двоичную точность p (scale — null). TIMESTAMP хранит дробные секунды в DATA_SCALE, а Oracle
// заполняет DATA_SCALE нулём и у нечисловых типов — поэтому пользовательские типы не выдаём.
test('meta ora: NUMBER(5,0) сохраняет precision/scale в категории integer', async () => {
	const db = metaDb('ora', [
		[{ name: 'APP' }],
		[{ schema_name: 'APP', object_name: 'T', object_type: 'TABLE', obj_comment: null }],
		[
			{ position: 1, name: 'INTV', data_type: 'NUMBER', data_type_owner: null, char_len: null, data_length: 22, num_precision: 5, num_scale: 0, nullable: 'Y', default_value: null, virtual_column: 'NO', identity_column: 'NO', obj_comment: null },
			{ position: 2, name: 'DECV', data_type: 'NUMBER', data_type_owner: null, char_len: null, data_length: 22, num_precision: 5, num_scale: 2, nullable: 'Y', default_value: null, virtual_column: 'NO', identity_column: 'NO', obj_comment: null },
			{ position: 3, name: 'FLT', data_type: 'FLOAT', data_type_owner: null, char_len: null, data_length: 22, num_precision: 126, num_scale: null, nullable: 'Y', default_value: null, virtual_column: 'NO', identity_column: 'NO', obj_comment: null },
			{ position: 4, name: 'TSTZ', data_type: 'TIMESTAMP(6)', data_type_owner: null, char_len: null, data_length: 11, num_precision: null, num_scale: 6, nullable: 'Y', default_value: null, virtual_column: 'NO', identity_column: 'NO', obj_comment: null },
			{ position: 5, name: 'USRNUM', data_type: 'Number', data_type_owner: 'APP', char_len: null, data_length: null, num_precision: null, num_scale: 0, nullable: 'Y', default_value: null, virtual_column: 'NO', identity_column: 'NO', obj_comment: null },
		],
		[{ name: 'ID' }],
	])
	const r = await oraCatalog.describeTable(db, { schema: 'APP', table: 'T' })
	assert.ok(r.ok)
	assert.equal(r.result.columns[0]!.typeCategory, 'integer')
	assert.equal(r.result.columns[0]!.precision, 5)
	assert.equal(r.result.columns[0]!.scale, 0)
	assert.equal(r.result.columns[1]!.typeCategory, 'decimal')
	assert.equal(r.result.columns[1]!.precision, 5)
	assert.equal(r.result.columns[1]!.scale, 2)
	assert.equal(r.result.columns[2]!.typeCategory, 'float')
	assert.equal(r.result.columns[2]!.precision, 126)
	assert.equal(r.result.columns[2]!.scale, null)
	assert.equal(r.result.columns[3]!.precision, null)
	assert.equal(r.result.columns[3]!.scale, null)
	assert.equal(r.result.columns[4]!.precision, null)
	assert.equal(r.result.columns[4]!.scale, null)
})

// #8 (scan-20261206-0005), поверх #13 (scan-20261206-0003): nullable определяется ТОЛЬКО
// собственным флагом a.attnotnull. NOT NULL домена не гарантирует отсутствия NULL в колонке:
// значение уже доменного типа (напр. NULL из скалярного подзапроса без строк) записывается
// без повторной проверки домена, поэтому доменную ветку (typnotnull / WITH RECURSIVE dom)
// из is_nullable исключаем полностью — и для таблиц, и для представлений.
test('meta pg: nullable определяется только attnotnull — доменный NOT NULL не учитывается', async () => {
	const sqlLog: string[] = []
	const db = metaDb('pg', [
		[{ version_num: 150000 }],
		[{ relkind: 'r', comment: null }],
		[{ position: 1, name: 'email', data_type: '"app"."email"', base_oid: 1043, char_len: null, num_precision: null, num_scale: null, is_nullable: 'YES', default_value: null, comment: null }],
		[],
	], sqlLog)
	const r = await pgCatalog.describeTable(db, { schema: 'public', table: 't' })
	assert.ok(r.ok)
	assert.equal(r.result.objectType, 'table')
	assert.equal(r.result.columns[0]!.nullable, true)
	const colsSql = sqlLog[2]!
	assert.ok(colsSql.includes('CASE WHEN a.attnotnull THEN'))
	assert.ok(!colsSql.includes('typnotnull'))
	// DEFAULT домена по-прежнему ограничен таблицами (relkind NOT IN ('v','m')) — #15.
	assert.ok(colsSql.includes("c.relkind NOT IN ('v','m')"))
})

// ---------------------------------------------------------------------------
// unit: регрессионные тесты находок #15–#18 (scan-20261206-0004).
// ---------------------------------------------------------------------------

// #15: домен с DEFAULT задаёт дефолт только у ТАБЛИЦЫ. Колонка представления/materialized
// view без собственного DEFAULT не должна получать доменный DEFAULT — для 'v'/'m' возвращаем
// только явный DEFAULT колонки из pg_attrdef, доменный DEFAULT оставляем таблицам.
test('meta pg: view не наследует DEFAULT домена — defaultValue остаётся null', async () => {
	const sqlLog: string[] = []
	const db = metaDb('pg', [
		[{ version_num: 150000 }],
		[{ relkind: 'v', comment: null }],
		[{ position: 1, name: 'email', data_type: '"app"."email"', base_oid: 1043, char_len: null, num_precision: null, num_scale: null, is_nullable: 'YES', default_value: null, comment: null }],
		[],
	], sqlLog)
	const r = await pgCatalog.describeTable(db, { schema: 'public', table: 'v' })
	assert.ok(r.ok)
	assert.equal(r.result.objectType, 'view')
	assert.equal(r.result.columns[0]!.defaultValue, null)
	const colsSql = sqlLog[2]!
	assert.ok(colsSql.includes("CASE WHEN c.relkind NOT IN ('v','m') THEN bt.dom_default"))
	assert.ok(!colsSql.includes('COALESCE(pg_get_expr(d.adbin, d.adrelid), bt.dom_default)'))
})

// #16: array_agg(a.attname) даёт name[], который node-postgres со стандартными парсерами
// отдаёт строкой — проверка Array.isArray() подменяла список колонок на null. Агрегируем
// a.attname::text (text[]) — декодируется в массив, и список не теряется.
test('meta pg: listForeignKeys агрегирует confdelsetcols как text[] (декодируется в массив)', async () => {
	const sqlLog: string[] = []
	const db = metaDb('pg', [
		[{ version_num: 150000 }],
		[{ name: 'fk_set', schema_name: 'public', table_name: 'child', referenced_schema: 'public', referenced_table: 'parent', on_delete: 'n', on_update: 'a', on_delete_cols: ['x', 'y'] }],
		[{ name: 'fk_set', schema_name: 'public', table_name: 'child', column_name: 'pid', referenced_column: 'id' }],
	], sqlLog)
	const r = await pgCatalog.listForeignKeys(db, {})
	assert.ok(r.ok)
	assert.ok(sqlLog[1]!.includes('array_agg(a.attname::text ORDER BY u.ord)'))
	assert.ok(!sqlLog[1]!.includes('array_agg(a.attname ORDER BY u.ord)'))
	assert.deepEqual(r.result.find((f) => f.name === 'fk_set')!.onDeleteColumns, ['x', 'y'])
})

// #17: stripTrailingSemicolon оставлял терминатор у standalone DEFAULT при комментарии после
// ';'. Пробелы/комментарии после ';' незначащи — удаляется только терминатор, комментарии и
// переводы строк сохраняются (`42; /* пояснение */` → `42 /* пояснение */`).
test('meta mssql: standalone DEFAULT срезает «;» даже при комментарии после терминатора', async () => {
	const db = metaDb('mssql', [
		[{ object_id: 1, object_type: 'U', schema_name: 'dbo', object_name: 'T', comment: null }],
		[{ has_hidden: 1 }],
		[
			{ position: 1, name: 'A', data_type: 'int', is_user_defined: false, base_type_name: 'int', max_length: 4, precision: 10, scale: 0, is_nullable: true, inline_default: null, standalone_default: 'CREATE DEFAULT dbo.d AS 42; /* пояснение */', comment: null },
			{ position: 2, name: 'B', data_type: 'int', is_user_defined: false, base_type_name: 'int', max_length: 4, precision: 10, scale: 0, is_nullable: true, inline_default: null, standalone_default: 'CREATE DEFAULT dbo.d AS 7; -- trailing\n', comment: null },
		],
		[],
	])
	const r = await mssqlCatalog.describeTable(db, { schema: 'dbo', table: 'T' })
	assert.ok(r.ok)
	assert.equal(r.result.columns[0]!.defaultValue, '42 /* пояснение */')
	assert.equal(r.result.columns[1]!.defaultValue, '7 -- trailing\n')
})

// #18: контракт описывает schema:null для списочных методов, но сигнатуры допускали только
// string/отсутствие — listTables({schema:null}) не компилировался под strictNullChecks. Фасад
// принимает string | null и нормализует null → undefined (читаем все объекты без фильтра схемы).
test('meta DbMeta: listTables({schema:null}) трактуется как «без фильтра схемы»', async () => {
	const sqlLog: string[] = []
	const db = metaDb('pg', [[]], sqlLog)
	const m = new DbMeta(db)
	const r = await m.listTables({ schema: null })
	assert.ok(r.ok)
	assert.ok(!sqlLog[0]!.includes('n.nspname::text = :schema'), sqlLog[0]!)
	assert.ok(sqlLog[0]!.includes("starts_with(n.nspname, 'pg_')"))
})

// ---------------------------------------------------------------------------
// unit: регрессионные тесты находок #8–#11 (scan-20261206-0005).
// ---------------------------------------------------------------------------

// #9: listSequences выдавал автоматическую последовательность GENERATED AS IDENTITY как
// самостоятельный объект — отдельный CREATE SEQUENCE с тем же именем падает. Исключаем
// последовательности по внутренней зависимости от identity-столбца в pg_depend
// (deptype='i'), сохраняя обычные (в т.ч. serial, deptype='a').
test('meta pg: listSequences исключает identity-последовательности (pg_depend deptype=i)', async () => {
	const sqlLog: string[] = []
	const db = metaDb('pg', [[{ schema_name: 'public', name: 'seq1' }]], sqlLog)
	const r = await pgCatalog.listSequences(db, {})
	assert.ok(r.ok)
	assert.deepEqual(r.result, [{ schema: 'public', name: 'seq1' }])
	const sql = sqlLog[0]!
	assert.ok(sql.includes('pg_depend'))
	assert.ok(sql.includes("deptype = 'i'"))
	assert.ok(sql.includes('NOT EXISTS'))
})

// #10: DEFAULT домена подставлялся и для колонок ПРЕДСТАВЛЕНИЯ. Источники DEFAULT колонки
// (rf.RDB$DEFAULT_SOURCE) и домена (f.RDB$DEFAULT_SOURCE) выбираем раздельно; доменный
// DEFAULT применяем только для таблиц. Мок отдаёт прежний (слитый) `default_source` — на
// старом коде view получил бы доменный DEFAULT, на новом — читаются раздельные колонки и
// доменная ветка для view отбрасывается.
test('meta fb: представление не наследует DEFAULT домена — defaultValue остаётся null', async () => {
	const db = metaDb('fb', [
		[{ relation_name: 'V', is_view: 1, comment: null }],
		[{ field_position: 1, name: 'R', field_type: 8, field_sub_type: 0, char_len: null, field_precision: null, scale: null, dimensions: 0, null_flag: 1, default_source: 'DEFAULT 99', comment: null }],
		[],
		[],
	])
	const r = await fbCatalog.describeTable(db, { schema: null, table: 'V' })
	assert.ok(r.ok)
	assert.equal(r.result.objectType, 'view')
	assert.equal(r.result.columns[0]!.defaultValue, null)
})

// #10 (таблица): доменный DEFAULT по-прежнему применяется, когда у колонки нет своего.
test('meta fb: таблица без собственного DEFAULT наследует DEFAULT домена', async () => {
	const db = metaDb('fb', [
		[{ relation_name: 'T', is_view: 0, comment: null }],
		[{ field_position: 1, name: 'C', field_type: 8, field_sub_type: 0, char_len: null, field_precision: null, scale: null, dimensions: 0, null_flag: 1, column_default_source: null, domain_default_source: 'DEFAULT 99', comment: null }],
		[],
		[],
	])
	const r = await fbCatalog.describeTable(db, { schema: null, table: 'T' })
	assert.ok(r.ok)
	assert.equal(r.result.columns[0]!.defaultValue, '99')
})

// #11: stripTrailingSemicolon сохранял имеющийся перевод строки, но не добавлял его, когда
// определение standalone DEFAULT заканчивается однострочным комментарием без перевода:
// `CREATE DEFAULT dbo.d AS 42; -- пояснение` → `42 -- пояснение`, и следующая запятая/скобка
// в DDL попала бы в комментарий. Если сканер дошёл до конца текста внутри --комментария,
// добавляем перевод строки к возвращаемому выражению.
test('meta mssql: standalone DEFAULT с «--» без перевода строки получает хвостовой перевод строки', async () => {
	const db = metaDb('mssql', [
		[{ object_id: 1, object_type: 'U', schema_name: 'dbo', object_name: 'T', comment: null }],
		[{ has_hidden: 1 }],
		[
			{ position: 1, name: 'A', data_type: 'int', is_user_defined: false, base_type_name: 'int', max_length: 4, precision: 10, scale: 0, is_nullable: true, inline_default: null, standalone_default: 'CREATE DEFAULT dbo.d AS 42; -- пояснение', comment: null },
		],
		[],
	])
	const r = await mssqlCatalog.describeTable(db, { schema: 'dbo', table: 'T' })
	assert.ok(r.ok)
	assert.equal(r.result.columns[0]!.defaultValue, '42 -- пояснение\n')
})

// ---------------------------------------------------------------------------
// unit: регрессионные тесты находок #14–#16 (scan-20261206-0006).
// ---------------------------------------------------------------------------

// #14: частичный уникальный индекс хранит предикат в pg_index.indpred, а IndexInfo не может
// его нести (паритет vv-db-mcp) — unique:true без предиката выдал бы индекс за покрывающий
// всю таблицу. Исключаем частичные индексы из результата.
test('meta pg: listIndexes исключает частичные индексы (indpred IS NULL)', async () => {
	const sqlLog: string[] = []
	const db = metaDb('pg', [[]], sqlLog)
	const r = await pgCatalog.listIndexes(db, { schema: 'public', table: 't' })
	assert.ok(r.ok)
	assert.deepEqual(r.result, [])
	assert.ok(sqlLog[0]!.includes('ix.indpred IS NULL'))
})

// #15: при объявлении триггера на секционированной таблице PostgreSQL клонирует его на
// секции (tgparentid ≠ 0); NOT t.tgisinternal такие клоны не отсекает, и выгрузка схемы
// получила бы конфликтующий CREATE TRIGGER на секции. Перечисляем только самостоятельно
// объявленные триггеры (tgparentid = 0) — но лишь в ОБЩЕМ списке (без фильтра table).
test('meta pg: listTriggers перечисляет только самостоятельно объявленные триггеры (tgparentid = 0)', async () => {
	const sqlLog: string[] = []
	const db = metaDb('pg', [[]], sqlLog)
	const r = await pgCatalog.listTriggers(db, { schema: 'public' })
	assert.ok(r.ok)
	assert.deepEqual(r.result, [])
	assert.ok(sqlLog[0]!.includes('t.tgparentid = 0'))
})

// #15 (scan-20261206-0008): при запросе триггеров КОНКРЕТНОЙ таблицы (секции) унаследованные
// клоны (tgparentid ≠ 0) — это триггеры, реально срабатывающие на ней, поэтому они
// включаются; фильтр tgparentid = 0 для такого запроса опускается.
test('meta pg: listTriggers по конкретной таблице включает унаследованные клоны (без tgparentid = 0)', async () => {
	const sqlLog: string[] = []
	const db = metaDb('pg', [[]], sqlLog)
	const r = await pgCatalog.listTriggers(db, { schema: 'public', table: 't' })
	assert.ok(r.ok)
	assert.deepEqual(r.result, [])
	assert.ok(!sqlLog[0]!.includes('tgparentid'))
})

// #16: CHAR(16) CHARACTER SET OCTETS и текстовый CHAR(16) имели одинаковые метаданные.
// OCTETS хранит байты, а не текст — отражаем его в объявленном типе и двоичной категории,
// сохраняя длину.
test('meta fb: CHAR CHARACTER SET OCTETS — тип «char octets» и двоичная категория', async () => {
	const sqlLog: string[] = []
	const db = metaDb('fb', [
		[{ relation_name: 'OCT_T', is_view: 0, comment: null }],
		[
			{ field_position: 0, name: 'BIN', field_type: 14, field_sub_type: 0, char_len: 16, field_precision: null, scale: null, dimensions: 0, null_flag: 0, column_default_source: null, domain_default_source: null, charset_id: 1, comment: null },
			{ field_position: 1, name: 'TXT', field_type: 14, field_sub_type: 0, char_len: 16, field_precision: null, scale: null, dimensions: 0, null_flag: 0, column_default_source: null, domain_default_source: null, charset_id: 4, comment: null },
			{ field_position: 2, name: 'VBIN', field_type: 37, field_sub_type: 0, char_len: 32, field_precision: null, scale: null, dimensions: 0, null_flag: 0, column_default_source: null, domain_default_source: null, charset_id: 1, comment: null },
		],
		[],
		[],
	], sqlLog)
	const r = await fbCatalog.describeTable(db, { schema: null, table: 'OCT_T' })
	assert.ok(r.ok)
	const [bin, txt, vbin] = r.result.columns
	assert.equal(bin!.dataType, 'char octets')
	assert.equal(bin!.typeCategory, 'binary')
	assert.equal(bin!.length, 16)
	assert.equal(txt!.dataType, 'char')
	assert.equal(txt!.typeCategory, 'string')
	assert.equal(txt!.length, 16)
	assert.equal(vbin!.dataType, 'varchar octets')
	assert.equal(vbin!.typeCategory, 'binary')
	assert.equal(vbin!.length, 32)
	assert.ok(sqlLog[1]!.includes('RDB$CHARACTER_SET_ID'))
})

// ---------------------------------------------------------------------------
// unit: регрессионные тесты находок #13–#16 (scan-20261206-0007).
// ---------------------------------------------------------------------------

// #13: listTables() и resolveOraObject исключали materialized view, но не их журналы —
// MLOG$_… виден в ALL_TABLES как обычная таблица. Исключаем по точной паре
// (LOG_OWNER, LOG_TABLE) из ALL_MVIEW_LOGS, а не по префиксу имени.
test('meta ora: listTables исключает журналы materialized view по (LOG_OWNER, LOG_TABLE)', async () => {
	const sqlLog: string[] = []
	const db = metaDb('ora', [
		[{ name: 'APP' }],
		[{ schema_name: 'APP', name: 'T', obj_comment: null }],
	], sqlLog)
	const r = await oraCatalog.listTables(db, { schema: 'APP' })
	assert.ok(r.ok)
	assert.deepEqual(r.result, [{ schema: 'APP', name: 'T', comment: null }])
	const sql = sqlLog[1]!
	assert.ok(sql.includes('all_mview_logs'))
	assert.ok(sql.includes('ml.log_owner'))
	assert.ok(sql.includes('ml.log_table'))
	assert.ok(!sql.includes('MLOG$_'))
})

// #13 (describeTable): обе ветки resolveOraObject (точная и CI) тоже исключают журналы.
test('meta ora: describeTable исключает журналы materialized view в обеих ветках resolveOraObject', async () => {
	const sqlLog: string[] = []
	const db = metaDb('ora', [
		[{ name: 'APP' }],
		[],
		[{ schema_name: 'APP', object_name: 'T', object_type: 'TABLE', obj_comment: null }],
	], sqlLog)
	const r = await oraCatalog.describeTable(db, { schema: 'APP', table: 'T' })
	assert.ok(r.ok)
	for (const sql of [sqlLog[1]!, sqlLog[2]!]) {
		assert.ok(sql.includes('all_mview_logs'), sql)
		assert.ok(sql.includes('ml.log_owner'), sql)
		assert.ok(sql.includes('ml.log_table'), sql)
		assert.ok(!sql.includes('MLOG$_'), sql)
	}
})

// #44 (scan-20261206-0054): таблица-хранилище materialized view исключается по CONTAINER_NAME,
// а не по MVIEW_NAME — у старых снимков контейнер назван SNAP$_… и по MVIEW_NAME не отсеивался,
// попадая в listTables как самостоятельная таблица.
test('meta ora: listTables исключает хранилище materialized view по container_name', async () => {
	const sqlLog: string[] = []
	const db = metaDb('ora', [
		[{ name: 'APP' }],
		[{ schema_name: 'APP', name: 'T', obj_comment: null }],
	], sqlLog)
	const r = await oraCatalog.listTables(db, { schema: 'APP' })
	assert.ok(r.ok)
	const sql = sqlLog[1]!
	assert.ok(sql.includes('all_mviews'))
	assert.ok(sql.includes('m.container_name'))
	assert.ok(!sql.includes('m.mview_name'))
})

// #44 (scan-20261206-0054): resolveOraObject тоже исключает хранилище по container_name в
// обеих ветках (точная и CI), чтобы контейнер нельзя было описать как обычный объект.
test('meta ora: describeTable исключает хранилище materialized view по container_name', async () => {
	const sqlLog: string[] = []
	const db = metaDb('ora', [
		[{ name: 'APP' }],
		[],
		[{ schema_name: 'APP', object_name: 'T', object_type: 'TABLE', obj_comment: null }],
	], sqlLog)
	const r = await oraCatalog.describeTable(db, { schema: 'APP', table: 'T' })
	assert.ok(r.ok)
	for (const sql of [sqlLog[1]!, sqlLog[2]!]) {
		assert.ok(sql.includes('m.container_name'), sql)
		assert.ok(!sql.includes('m.mview_name'), sql)
	}
})

// #14: PostgreSQL 18 хранит временные FK (PERIOD) в pg_constraint.conperiod, а
// ForeignKeyInfo не может нести признак PERIOD (паритет vv-db-mcp/types.ts) — на 18+
// такие ключи исключаем явно вместо выдачи за обычный FK.
test('meta pg: listForeignKeys на PG 18+ исключает временные FK (conperiod)', async () => {
	const sqlLog: string[] = []
	const db = metaDb('pg', [
		[{ version_num: 180000 }],
		[],
		[],
	], sqlLog)
	const r = await pgCatalog.listForeignKeys(db, {})
	assert.ok(r.ok)
	assert.deepEqual(r.result, [])
	assert.ok(sqlLog[1]!.includes('NOT con.conperiod'))
	assert.ok(sqlLog[1]!.includes('con.conperiod'))
})

// #14 (guard): на PG <18 столбца conperiod нет — ссылка на него роняла бы запрос.
test('meta pg: listForeignKeys на PG <18 не обращается к conperiod', async () => {
	const sqlLog: string[] = []
	const db = metaDb('pg', [
		[{ version_num: 170000 }],
		[],
		[],
	], sqlLog)
	const r = await pgCatalog.listForeignKeys(db, {})
	assert.ok(r.ok)
	assert.deepEqual(r.result, [])
	assert.ok(!sqlLog[1]!.includes('conperiod'))
})

// #15: вычисляемый индекс Firebird (RDB$EXPRESSION_SOURCE не NULL) выдавался с пустым
// columns — IndexInfo не может нести выражение ключа, поэтому исключаем его в SQL.
test('meta fb: listIndexes исключает вычисляемые индексы (RDB$EXPRESSION_SOURCE)', async () => {
	const sqlLog: string[] = []
	const db = metaDb('fb', [
		[{ relation_name: 'T', is_view: 0 }],
		[],
		[],
	], sqlLog)
	const r = await fbCatalog.listIndexes(db, { schema: null, table: 'T' })
	assert.ok(r.ok)
	assert.deepEqual(r.result, [])
	assert.ok(sqlLog[1]!.includes('RDB$EXPRESSION_SOURCE IS NULL'))
})

// #16: встроенный pg-тип `name` и его массив `name[]` получали категорию other — по имени
// и по OID (19 / 1003) классифицируются как string.
test('meta pg: тип name и name[] классифицируются как string', () => {
	assert.equal(typeCategory('pg', 'name'), 'string')
	assert.equal(typeCategory('pg', 'name[]'), 'string')
	assert.equal(pgCategoryByOid(19), 'string')
	assert.equal(pgCategoryByOid(1003), 'string')
})

// ---------------------------------------------------------------------------
// unit: регрессионные тесты находок #14–#17 (scan-20261206-0008).
// ---------------------------------------------------------------------------

// #14: PostgreSQL 18 вводит временные PRIMARY KEY/UNIQUE (WITHOUT OVERLAPS) с
// pg_constraint.conperiod = true; TableDescription/ColumnInfo не могут нести признак PERIOD
// (паритет vv-db-mcp/types.ts), поэтому временный PK нельзя выдавать за обычный первичный
// ключ — он исключается из primaryKey describeTable на 18+.
test('meta pg: describeTable на PG 18+ исключает временный PK (conperiod) из primaryKey', async () => {
	const sqlLog: string[] = []
	const db = metaDb('pg', [
		[{ version_num: 180000 }],
		[{ relkind: 'r', comment: null }],
		[{ position: 1, name: 'id', data_type: 'integer', base_oid: 23, char_len: null, num_precision: null, num_scale: null, is_nullable: 'NO', default_value: null, comment: null }],
		[],
	], sqlLog)
	const r = await pgCatalog.describeTable(db, { schema: 'public', table: 't' })
	assert.ok(r.ok)
	assert.deepEqual(r.result.primaryKey, [])
	assert.equal(r.result.columns[0]!.isPrimaryKey, false)
	const pkSql = sqlLog[3]!
	assert.ok(pkSql.includes('conperiod'))
	assert.ok(pkSql.includes('NOT EXISTS'))
})

// #14 (guard): на PG <18 столбца conperiod нет — describeTable не должен ссылаться на него.
test('meta pg: describeTable на PG <18 не обращается к conperiod', async () => {
	const sqlLog: string[] = []
	const db = metaDb('pg', [
		[{ version_num: 170000 }],
		[{ relkind: 'r', comment: null }],
		[{ position: 1, name: 'id', data_type: 'integer', base_oid: 23, char_len: null, num_precision: null, num_scale: null, is_nullable: 'NO', default_value: null, comment: null }],
		[{ name: 'id' }],
	], sqlLog)
	const r = await pgCatalog.describeTable(db, { schema: 'public', table: 't' })
	assert.ok(r.ok)
	assert.deepEqual(r.result.primaryKey, ['id'])
	assert.equal(r.result.columns[0]!.isPrimaryKey, true)
	assert.ok(!sqlLog[3]!.includes('conperiod'))
})

// #14 (listConstraints): временные PK/UNIQUE исключаются на 18+ через conperiod.
test('meta pg: listConstraints на PG 18+ исключает временные PK/UNIQUE (conperiod)', async () => {
	const sqlLog: string[] = []
	const db = metaDb('pg', [
		[{ version_num: 180000 }],
		[],
	], sqlLog)
	const r = await pgCatalog.listConstraints(db, { schema: 'public', table: 't', type: 'primary_key' })
	assert.ok(r.ok)
	assert.deepEqual(r.result, [])
	assert.ok(sqlLog[1]!.includes('AND NOT con.conperiod'))
})

// #14 (guard): на PG <18 listConstraints не ссылается на conperiod.
test('meta pg: listConstraints на PG <18 не обращается к conperiod', async () => {
	const sqlLog: string[] = []
	const db = metaDb('pg', [
		[{ version_num: 170000 }],
		[{ name: 't_pk', type: 'p', column_name: 'id' }],
	], sqlLog)
	const r = await pgCatalog.listConstraints(db, { schema: 'public', table: 't', type: 'primary_key' })
	assert.ok(r.ok)
	assert.deepEqual(r.result.map((c) => c.name), ['t_pk'])
	assert.ok(!sqlLog[1]!.includes('conperiod'))
})

// #16: скрытые столбцы (sys.columns.is_hidden, напр. PERIOD FOR SYSTEM_TIME HIDDEN) — не
// видимые пользователю колонки и должны исключаться из describeTable; на серверах без
// is_hidden (≤SQL Server 2016) ссылаться на столбец нельзя.
test('meta mssql: describeTable исключает скрытые столбцы (is_hidden = 0)', async () => {
	const sqlLog: string[] = []
	const db = metaDb('mssql', [
		[{ object_id: 1, object_type: 'U', schema_name: 'dbo', object_name: 'T', comment: null }],
		[{ has_hidden: 1 }],
		[],
		[],
	], sqlLog)
	const r = await mssqlCatalog.describeTable(db, { schema: 'dbo', table: 'T' })
	assert.ok(r.ok)
	assert.ok(sqlLog[1]!.includes('COL_LENGTH'))
	assert.ok(sqlLog[2]!.includes('c.is_hidden = 0'))
})

test('meta mssql: describeTable без is_hidden (старый сервер) не обращается к столбцу', async () => {
	const sqlLog: string[] = []
	const db = metaDb('mssql', [
		[{ object_id: 1, object_type: 'U', schema_name: 'dbo', object_name: 'T', comment: null }],
		[{ has_hidden: 0 }],
		[],
		[],
	], sqlLog)
	const r = await mssqlCatalog.describeTable(db, { schema: 'dbo', table: 'T' })
	assert.ok(r.ok)
	assert.ok(!sqlLog[2]!.includes('is_hidden'))
})

// ---------------------------------------------------------------------------
// getDdl — текст определения объекта (view/процедура/функция/триггер).
// ---------------------------------------------------------------------------

test('meta pg: getDdl view возвращает тело (pg_get_viewdef) и definitionKind=body', async () => {
	const sqlLog: string[] = []
	const db = metaDb('pg', [
		[{ schema_name: 'public', name: 'V', table_name: null, definition: 'SELECT 1' }],
	], sqlLog)
	const r = await pgCatalog.getDdl(db, { schema: 'public', name: 'V', objectType: 'view' })
	assert.ok(r.ok)
	assert.deepEqual(r.result, [
		{ schema: 'public', name: 'V', table: null, objectType: 'view', definition: 'SELECT 1', definitionKind: 'body' },
	])
	assert.ok(sqlLog[0]!.includes('pg_get_viewdef'))
	assert.ok(sqlLog[0]!.includes("c.relkind IN ('v','m')"))
})

test('meta pg: getDdl function отдаёт полный текст через pg_get_functiondef', async () => {
	const sqlLog: string[] = []
	const db = metaDb('pg', [
		[{ schema_name: 'public', name: 'f', table_name: null, definition: 'CREATE OR REPLACE FUNCTION public.f() RETURNS int' }],
	], sqlLog)
	const r = await pgCatalog.getDdl(db, { schema: 'public', name: 'f', objectType: 'function' })
	assert.ok(r.ok)
	assert.equal(r.result[0]!.definitionKind, 'full')
	assert.ok(sqlLog[0]!.includes('pg_get_functiondef'))
	assert.ok(sqlLog[0]!.includes("p.prokind IN ('f','w')"))
})

test('meta mssql: getDdl trigger привязывает таблицу и фильтрует по ней', async () => {
	const sqlLog: string[] = []
	const db = metaDb('mssql', [
		[{ schema_name: 'dbo', name: 'trg', type: 'TR', table_name: 'T', definition: 'CREATE TRIGGER trg ON T ...' }],
	], sqlLog)
	const r = await mssqlCatalog.getDdl(db, { schema: 'dbo', name: 'trg', objectType: 'trigger', table: 'T' })
	assert.ok(r.ok)
	assert.equal(r.result[0]!.definitionKind, 'full')
	assert.equal(r.result[0]!.table, 'T')
	assert.ok(sqlLog[0]!.includes("o.type = 'TR'"))
	assert.ok(sqlLog[0]!.includes('AND t.name = :table'))
	// Родитель триггера — sys.objects (а не sys.tables), чтобы INSTEAD OF-триггер
	// на представлении не терялся.
	assert.ok(sqlLog[0]!.includes("LEFT JOIN sys.objects t ON t.object_id = o.parent_object_id AND t.type IN ('U','V')"))
})

test('meta ora: getDdl procedure собирает CREATE OR REPLACE из all_source по line', async () => {
	const sqlLog: string[] = []
	const db = metaDb('ora', [
		[{ name: 'APP' }], // resolveOraSchema → owner
		[
			{ schema_name: 'APP', name: 'P', text: 'PROCEDURE p IS', line: 1 },
			{ schema_name: 'APP', name: 'P', text: 'BEGIN NULL; END;', line: 2 },
		],
	], sqlLog)
	const r = await oraCatalog.getDdl(db, { schema: 'APP', name: 'P', objectType: 'procedure' })
	assert.ok(r.ok)
	assert.equal(r.result.length, 1)
	// Имя квалифицируется схемой владельца, а граница строк all_source сохраняется (`IS\nBEGIN`):
	// без разделителя строки склеились бы в невалидный `ISBEGIN`.
	assert.equal(r.result[0]!.definition, 'CREATE OR REPLACE PROCEDURE "APP"."P" IS\nBEGIN NULL; END;')
	assert.equal(r.result[0]!.definitionKind, 'full')
	// Схема резолвится точно (resolveOraSchema), имя — бинарно (bin/NLSSORT), без UPPER.
	assert.ok(sqlLog[1]!.includes('s.type = :src_type'))
	assert.ok(sqlLog[1]!.includes('ORDER BY s.line'))
	assert.ok(sqlLog[1]!.includes('NLSSORT'))
	assert.ok(!sqlLog[1]!.includes('UPPER(s.name)'))
})

test('meta fb: getDdl view декодирует blob и возвращает schema=null', async () => {
	const sqlLog: string[] = []
	const db = metaDb('fb', [
		[{ name: 'V', table_name: null, definition: Buffer.from('SELECT 1 FROM T') }],
	], sqlLog)
	const r = await fbCatalog.getDdl(db, { name: 'V', objectType: 'view' })
	assert.ok(r.ok)
	assert.equal(r.result[0]!.schema, null)
	assert.equal(r.result[0]!.definition, 'SELECT 1 FROM T')
	assert.equal(r.result[0]!.definitionKind, 'body')
	assert.ok(sqlLog[0]!.includes('RDB$VIEW_SOURCE'))
})

test('meta fb: getDdl procedure разбирает pkg.routine и ищет точно', async () => {
	const sqlLog: string[] = []
	const db = metaDb('fb', [[{ name: 'ROUTINE', definition: Buffer.from('BEGIN END') }]], sqlLog)
	const r = await fbCatalog.getDdl(db, { name: 'PKG.ROUTINE', objectType: 'procedure' })
	assert.ok(r.ok)
	assert.ok(sqlLog[0]!.includes('p.RDB$PACKAGE_NAME = :pkg'))
	assert.ok(sqlLog[0]!.includes('p.RDB$PROCEDURE_NAME = :routine'))
	assert.ok(!sqlLog[0]!.includes('UPPER(p.RDB$PROCEDURE_NAME)'))
})

test('meta fb: getDdl procedure standalone ищет без пакета (точное имя)', async () => {
	const sqlLog: string[] = []
	const db = metaDb('fb', [[{ name: 'P', definition: Buffer.from('BEGIN END') }]], sqlLog)
	const r = await fbCatalog.getDdl(db, { name: 'P', objectType: 'procedure' })
	assert.ok(r.ok)
	assert.ok(sqlLog[0]!.includes('p.RDB$PACKAGE_NAME IS NULL'))
	assert.ok(sqlLog[0]!.includes('p.RDB$PROCEDURE_NAME = :routine'))
})

test('meta DbMeta: getDdl сортирует по schema, затем name, table', async () => {
	const db = metaDb('pg', [[
		{ schema_name: 'b', name: 'z', table_name: null, definition: 'b1' },
		{ schema_name: 'a', name: 'z', table_name: 'T2', definition: 'a2' },
		{ schema_name: 'a', name: 'z', table_name: 'T1', definition: 'a1' },
		{ schema_name: 'a', name: 'a', table_name: null, definition: 'a0' },
	]])
	const m = new DbMeta(db)
	const r = await m.getDdl({ name: 'x', objectType: 'trigger' })
	assert.ok(r.ok)
	assert.deepEqual(r.result.map((d) => `${d.schema}:${d.name}:${d.table ?? ''}`), [
		'a:a:',
		'a:z:T1',
		'a:z:T2',
		'b:z:',
	])
})

test('meta DbMeta: getDdl tie-break по definition для перегрузок без сигнатуры', async () => {
	const db = metaDb('pg', [[
		{ schema_name: 'public', name: 'f', table_name: null, definition: 'B' },
		{ schema_name: 'public', name: 'f', table_name: null, definition: 'A' },
	]])
	const m = new DbMeta(db)
	const r = await m.getDdl({ name: 'f', objectType: 'function' })
	assert.ok(r.ok)
	assert.deepEqual(r.result.map((d) => d.definition), ['A', 'B'])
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

					// getDdl читает текст определения созданного триггера (фильтр table
					// изолирует одноимённые триггеры разных таблиц; fb без схем — schema=null).
					// Имя передаём каноническим из listTriggers: Oracle/FB хранят имена
					// триггеров в верхнем регистре, а getDdl сравнивает точно.
					const def = await db.meta.getDdl({
						name: trg.name,
						objectType: 'trigger',
						schema: found.schema ?? undefined,
						table: found.name,
					})
					assert.equal(def.ok, true, def.ok ? '' : def.error.message)
					if (def.ok) {
						const d = def.result.find((x) => x.name.toLowerCase() === triggerName.toLowerCase())
						assert.ok(d, 'trigger definition not found by name')
						if (d) {
							assert.ok((d.definition ?? '').length > 0, 'trigger definition text is empty')
							if (name === 'fb') assert.equal(d.schema, null)
						}
					}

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
						// Точный контракт email-индекса второй таблицы: уникальный индекс ровно на
						// колонке email. Проверка «есть ли какой-нибудь индекс с колонкой email»
						// засчитала бы ошибочный составной индекс (email, id2) или потерянный
						// признак уникальности.
						const emailIdx = idx2.result.find((i) => i.columns.some((c) => (c.name ?? '').toLowerCase() === 'email'))
						assert.ok(emailIdx, 'listIndexes must report the email index of the second table')
						assert.equal(emailIdx.unique, true, 'the email index must be unique')
						assert.deepEqual(emailIdx.columns.map((c) => (c.name ?? '').toLowerCase()), ['email'], 'the email index must cover exactly the email column')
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
