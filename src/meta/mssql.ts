import type { TDbParam } from '../db/types'
import type {
	CatalogAdapter,
	ColumnInfo,
	ConstraintInfo,
	DefinitionInfo,
	ForeignKey,
	IndexColumn,
	IndexInfo,
	ReferentialAction,
	RoutineRef,
	SequenceRef,
	TableDescription,
	TableRef,
	TriggerInfo,
} from './types'
import { baseTypeName, queryRows, typeCategory } from './common'

const p = (name: string, value: unknown): TDbParam => ({ name, value })
const S = (r: Record<string, unknown>, k: string): string | null => (r[k] == null ? null : String(r[k]))
const B = (r: Record<string, unknown>, k: string): boolean => r[k] === true || r[k] === 1 || r[k] === '1'
const N = (r: Record<string, unknown>, k: string): number | null => (r[k] == null ? null : Number(r[k]))

// Групповой ключ из нескольких идентификаторов. Склейка через '.' или '|' смешивала
// объекты, чьи quoted identifiers сами содержат этот символ; сериализованный кортеж
// различает любые значения.
const gkey = (...parts: Array<string | null>): string => JSON.stringify(parts)

const NON_SYSTEM = `(s.name NOT IN ('sys','INFORMATION_SCHEMA'))`

/** Длина строкового/бинарного столбца: null для LOB/max; для n*-типов — символы. */
function mssqlLength(dataType: string, maxLength: number | null): number | null {
	if (maxLength == null || maxLength === -1) return null
	if (['text', 'ntext', 'image'].includes(dataType)) return null
	if (dataType === 'nchar' || dataType === 'nvarchar') return Math.floor(maxLength / 2)
	return maxLength
}

function refAction(desc: string | null): ReferentialAction {
	switch (desc) {
		case 'CASCADE':
			return 'CASCADE'
		case 'SET_NULL':
			return 'SET NULL'
		case 'SET_DEFAULT':
			return 'SET DEFAULT'
		default:
			return 'NO ACTION'
	}
}

// Standalone DEFAULT (sp_bindefault) приходит из sys.sql_modules как полный
// `CREATE DEFAULT name AS <expr>`; встроенный DEFAULT (sys.default_constraints) — уже
// только выражение. Для standalone вырезаем всё после ключевого AS (вне кавычек и
// комментариев), чтобы `AS` внутри строкового литерала или quoted-имени не был принят
// за разделитель.
function defaultExpression(def: string): string {
	let i = 0
	const n = def.length
	const isWord = (ch: string | undefined): boolean => ch !== undefined && /[\p{L}\p{N}_$#@]/u.test(ch)
	while (i < n) {
		const ch = def[i]!
		if (ch === "'") {
			i++
			while (i < n) {
				if (def[i] === "'") {
					if (def[i + 1] === "'") { i += 2; continue }
					i++
					break
				}
				i++
			}
		} else if (ch === '[' || ch === '"') {
			const close = ch === '[' ? ']' : '"'
			i++
			while (i < n) {
				if (def[i] === close) {
					if (def[i + 1] === close) { i += 2; continue }
					i++
					break
				}
				i++
			}
		} else if (ch === '-' && def[i + 1] === '-') {
			while (i < n && def[i] !== '\n' && def[i] !== '\r') i++
		} else if (ch === '/' && def[i + 1] === '*') {
			i += 2
			let depth = 1
			while (i < n && depth > 0) {
				if (def[i] === '/' && def[i + 1] === '*') { depth++; i += 2 }
				else if (def[i] === '*' && def[i + 1] === '/') { depth--; i += 2 }
				else { i++ }
			}
		} else if ((ch === 'A' || ch === 'a') && def.slice(i, i + 2).toUpperCase() === 'AS' && !isWord(def[i - 1]) && !isWord(def[i + 2])) {
			// Только пробельный префикс после AS: хвост выражения сохраняется, чтобы
			// завершающий перевод строки после однострочного комментария («-- …») не был
			// срезан и следующий токен DDL не попал в комментарий.
			return stripTrailingSemicolon(def.slice(i + 2).trimStart())
		} else {
			i++
		}
	}
	return def
}

// Удаляет завершающий ';' — отдельный SQL-токен вне строк и комментариев. sys.sql_modules
// хранит определение `CREATE DEFAULT … AS <expr>;` вместе с терминатором, и при подстановке
// выражения в DEFAULT хвостовой ';' давал бы невалидный DDL. Сканируем весь хвост с учётом
// строковых литералов и комментариев, запоминаем последний ';' вне строк/комментариев и
// срезаем его, только если после него нет значимых токенов — пробелы, переводы строк и
// комментарии после ';' незначащи. Комментарии и переводы строк сохраняются: удаляется
// только сам терминатор (`42; /* пояснение */` → `42 /* пояснение */`). Однострочный
// комментарий, добежавший до конца текста без завершающего перевода строки, получает
// хвостовой '\n' — иначе следующий токен DDL попал бы в комментарий.
function stripTrailingSemicolon(expr: string): string {
	let i = 0
	const n = expr.length
	let lastSemi = -1
	// Значимый токен (строка/идентификатор/число/оператор) после последнего ';': тогда
	// этот ';' не терминатор, а часть выражения, и срезать его нельзя.
	let significantAfterSemi = false
	// Однострочный комментарий «--», добежавший до конца текста без завершающего перевода
	// строки: подставленный в DDL, он «съел» бы следующий токен строки (запятую/скобку).
	// К возвращаемому выражению тогда добавляем '\n'.
	let endsInLineComment = false
	while (i < n) {
		const ch = expr[i]!
		if (ch === "'") {
			significantAfterSemi = true
			i++
			while (i < n) {
				if (expr[i] === "'") {
					if (expr[i + 1] === "'") { i += 2; continue }
					i++
					break
				}
				i++
			}
		} else if (ch === '[' || ch === '"') {
			significantAfterSemi = true
			const close = ch === '[' ? ']' : '"'
			i++
			while (i < n) {
				if (expr[i] === close) {
					if (expr[i + 1] === close) { i += 2; continue }
					i++
					break
				}
				i++
			}
		} else if (ch === '-' && expr[i + 1] === '-') {
			while (i < n && expr[i] !== '\n' && expr[i] !== '\r') i++
			if (i >= n) endsInLineComment = true
		} else if (ch === '/' && expr[i + 1] === '*') {
			i += 2
			let depth = 1
			while (i < n && depth > 0) {
				if (expr[i] === '/' && expr[i + 1] === '*') { depth++; i += 2 }
				else if (expr[i] === '*' && expr[i + 1] === '/') { depth--; i += 2 }
				else { i++ }
			}
		} else if (ch === ';') {
			lastSemi = i
			significantAfterSemi = false
			i++
		} else if (!/\s/.test(ch)) {
			significantAfterSemi = true
			i++
		} else {
			i++
		}
	}
	if (lastSemi === -1) return endsInLineComment ? `${expr}\n` : expr
	// Терминатор — только если после последнего ';' идут одни пробелы и комментарии.
	if (!significantAfterSemi) {
		const result = expr.slice(0, lastSemi) + expr.slice(lastSemi + 1)
		return endsInLineComment ? `${result}\n` : result
	}
	return expr
}

function columnDefault(r: Record<string, unknown>): string | null {
	const inline = S(r, 'inline_default')
	if (inline != null) return inline
	const standalone = S(r, 'standalone_default')
	return standalone != null ? defaultExpression(standalone) : null
}

export const mssqlCatalog: CatalogAdapter = {
	async listSchemas(db, o) {
		const rows = await queryRows(
			db,
			`SELECT s.name AS name FROM sys.schemas s WHERE ${NON_SYSTEM} ORDER BY s.name`,
			[],
			o,
		)
		if (!rows.ok) return rows
		return { ok: true, result: rows.result.map((r) => String(r.name)) }
	},

	async listTables(db, o) {
		const schemaClause = o.schema !== undefined ? 'AND s.name = :schema' : `AND ${NON_SYSTEM}`
		const rows = await queryRows(
			db,
			`SELECT s.name AS schema_name, t.name AS name,
			        CAST(ep.value AS nvarchar(max)) AS comment
			 FROM sys.tables t
			 JOIN sys.schemas s ON s.schema_id = t.schema_id
			 LEFT JOIN sys.extended_properties ep
			   ON ep.major_id = t.object_id AND ep.minor_id = 0 AND ep.name = 'MS_Description' AND ep.class = 1
			 WHERE 1=1 ${schemaClause}`,
			o.schema !== undefined ? [p('schema', o.schema)] : [],
			o,
		)
		if (!rows.ok) return rows
		const out: TableRef[] = []
		for (const r of rows.result) out.push({ schema: S(r, 'schema_name'), name: String(r.name), comment: S(r, 'comment') })
		return { ok: true, result: out }
	},

	async listViews(db, o) {
		const schemaClause = o.schema !== undefined ? 'AND s.name = :schema' : `AND ${NON_SYSTEM}`
		const rows = await queryRows(
			db,
			`SELECT s.name AS schema_name, v.name AS name,
			        CAST(ep.value AS nvarchar(max)) AS comment
			 FROM sys.views v
			 JOIN sys.schemas s ON s.schema_id = v.schema_id
			 LEFT JOIN sys.extended_properties ep
			   ON ep.major_id = v.object_id AND ep.minor_id = 0 AND ep.name = 'MS_Description' AND ep.class = 1
			 WHERE 1=1 ${schemaClause}`,
			o.schema !== undefined ? [p('schema', o.schema)] : [],
			o,
		)
		if (!rows.ok) return rows
		const out: TableRef[] = []
		for (const r of rows.result) out.push({ schema: S(r, 'schema_name'), name: String(r.name), comment: S(r, 'comment') })
		return { ok: true, result: out }
	},

	async describeTable(db, o) {
		const schema = o.schema ?? 'dbo'
		// Сначала резолвим объект в один object_id (только описываемые типы U/V/ET), затем
		// читаем колонки и PK по этому object_id: если дочерние запросы фильтруют только по
		// name+type, они могут подобрать одноимённый объект другого namespace (например,
		// DML-триггер с тем же именем, что и таблица).
		const head = await queryRows(
			db,
			// Only the types this API actually describes: an unconstrained sys.objects
			// lookup reported a stored procedure (type 'P') as an existing table.
			`SELECT o.object_id AS object_id, o.type AS object_type, s.name AS schema_name, o.name AS object_name, CAST(ep.value AS nvarchar(max)) AS comment
			 FROM sys.objects o
			 JOIN sys.schemas s ON s.schema_id = o.schema_id
			 LEFT JOIN sys.extended_properties ep
			   ON ep.major_id = o.object_id AND ep.minor_id = 0 AND ep.name = 'MS_Description' AND ep.class = 1
			 WHERE o.name = :table AND s.name = :schema AND o.type IN ('U','V','ET')`,
			[p('table', o.table), p('schema', schema)],
			o,
		)
		if (!head.ok) return head

		// Пустой head — объекта в каталоге нет: { ok: true } с пустым columns молча
		// проглотил бы опечатку в имени схемы/таблицы.
		if (head.result.length === 0) {
			return { ok: false, error: { message: `no such object: ${schema}.${o.table}`, kind: 'query', code: 'NO_SUCH_TABLE' } }
		}
		const headRow = head.result[0]!
		const objectId = N(headRow, 'object_id')
		if (objectId == null) {
			return { ok: false, error: { message: `catalog row without object id: ${schema}.${o.table}`, kind: 'query', code: 'UNKNOWN' } }
		}

		// Скрытые столбцы (sys.columns.is_hidden, напр. PERIOD FOR SYSTEM_TIME HIDDEN) — не
		// видимые пользователю колонки, а ColumnInfo не может нести признак «скрытый» (паритет
		// vv-db-mcp/types.ts): columns описывает только видимые, поэтому скрытые исключаем из
		// выборки. is_hidden появился в sys.columns в SQL Server 2016 — на старых серверах
		// столбца нет, поэтому его наличие узнаём из каталога (COL_LENGTH), а не по версии.
		const hid = await queryRows(
			db,
			`SELECT CASE WHEN COL_LENGTH('sys.columns', 'is_hidden') IS NULL THEN 0 ELSE 1 END AS has_hidden`,
			[],
			o,
		)
		if (!hid.ok) return hid
		const hasHidden = Number(hid.result[0]?.has_hidden) === 1

		const [cols, pk] = await Promise.all([
			queryRows(
				db,
				`SELECT c.column_id AS position, c.name AS name, CASE WHEN ty.is_user_defined = 1 THEN QUOTENAME(SCHEMA_NAME(ty.schema_id)) + '.' + QUOTENAME(ty.name) ELSE ty.name END AS data_type,
				        ty.is_user_defined AS is_user_defined,
				        bt.name AS base_type_name,
				        c.max_length AS max_length, c.precision AS precision, c.scale AS scale,
				        c.is_nullable AS is_nullable, dc.definition AS inline_default, sm.definition AS standalone_default,
				        CAST(ep.value AS nvarchar(max)) AS comment
				 FROM sys.columns c
				 JOIN sys.types ty ON ty.user_type_id = c.user_type_id
				 LEFT JOIN sys.types bt ON bt.user_type_id = ty.system_type_id
				 -- Standalone DEFAULT (sp_bindefault) может быть привязан не к столбцу, а к его
				 -- пользовательскому alias-типу. Привязка типа через sp_bindefault с
				 -- @futureonly = 'futureonly' действует только на будущие столбцы и не описывает
				 -- действующий default существующего столбца — берём только c.default_object_id.
				 LEFT JOIN sys.default_constraints dc ON dc.object_id = NULLIF(c.default_object_id, 0)
				 LEFT JOIN sys.sql_modules sm ON sm.object_id = NULLIF(c.default_object_id, 0)
				 LEFT JOIN sys.extended_properties ep
				   ON ep.major_id = c.object_id AND ep.minor_id = c.column_id AND ep.name = 'MS_Description' AND ep.class = 1
				 WHERE c.object_id = :object_id ${hasHidden ? 'AND c.is_hidden = 0' : ''}
				 ORDER BY c.column_id`,
				[p('object_id', objectId)],
				o,
			),
			queryRows(
				db,
				`SELECT c.name AS name
				 FROM sys.index_columns ic
				 JOIN sys.indexes i ON i.object_id = ic.object_id AND i.index_id = ic.index_id
				 JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
				 WHERE i.is_primary_key = 1 AND ic.key_ordinal > 0 AND ic.object_id = :object_id
				 ORDER BY ic.key_ordinal`,
				[p('object_id', objectId)],
				o,
			),
		])
		if (!cols.ok) return cols
		if (!pk.ok) return pk

		const objectType: 'table' | 'view' = S(headRow, 'object_type')?.trim() === 'V' ? 'view' : 'table'
		const comment = S(headRow, 'comment')
		const pkNames = pk.result.map((r) => String(r.name))

		const columns: ColumnInfo[] = cols.result.map((r) => {
			// Объявленное имя типа как есть: alias-тип сохраняет регистр (при CS-сортировке
			// `Code` и `code` — разные типы); нормализация — только для baseType ниже.
			const dataType = String(r.data_type)
			// Категория и размеры — от базового системного типа: alias над nvarchar(50)
			// иначе потерял бы строковую категорию и длину (имя пользовательского типа).
			const baseType = baseTypeName(S(r, 'base_type_name') ?? String(r.data_type), !B(r, 'is_user_defined'))
			const cat = typeCategory('mssql', baseType)
			const isStrBin = cat === 'string' || cat === 'binary'
			return {
				position: N(r, 'position') ?? 0,
				name: String(r.name),
				dataType,
				typeCategory: cat,
				length: isStrBin ? mssqlLength(baseType, N(r, 'max_length')) : null,
				precision: cat === 'decimal' ? N(r, 'precision') : null,
				scale: cat === 'decimal' ? N(r, 'scale') : null,
				nullable: B(r, 'is_nullable'),
				defaultValue: columnDefault(r),
				isPrimaryKey: pkNames.includes(String(r.name)),
				comment: S(r, 'comment'),
			}
		})

		const desc: TableDescription = {
			// Возвращаем фактические schema/name из каталога (sys.schemas/sys.objects), а не
			// входные аргументы: при schema = null запрос читал 'dbo', и ответ не должен
			// говорить null или подставлять ненормализованное имя.
			schema: S(headRow, 'schema_name'),
			name: String(headRow.object_name),
			objectType,
			comment,
			columns,
			primaryKey: pkNames,
		}
		return { ok: true, result: desc }
	},

	async listForeignKeys(db, o) {
		const filters: string[] = []
		const params: TDbParam[] = []
		if (o.schema !== undefined && o.table !== undefined) {
			// Пара сторон: иначе FK для A.X вернёт и FK между B.X и A.Y (кросс-схемное ложное срабатывание).
			filters.push('((s1.name = :schema AND t1.name = :table) OR (s2.name = :schema AND t2.name = :table))')
			params.push(p('schema', o.schema), p('table', o.table))
		} else if (o.schema !== undefined) {
			filters.push('(s1.name = :schema OR s2.name = :schema)')
			params.push(p('schema', o.schema))
		} else if (o.table !== undefined) {
			filters.push('(t1.name = :table OR t2.name = :table)')
			params.push(p('table', o.table))
		}
		const where = filters.length > 0 ? `WHERE ${filters.join(' AND ')}` : ''

		const [meta, cols] = await Promise.all([
			queryRows(
				db,
				`SELECT fk.name AS name, s1.name AS schema_name, t1.name AS table_name,
				        s2.name AS referenced_schema, t2.name AS referenced_table,
				        fk.delete_referential_action_desc AS on_delete,
				        fk.update_referential_action_desc AS on_update
				 FROM sys.foreign_keys fk
				 JOIN sys.tables t1 ON t1.object_id = fk.parent_object_id
				 JOIN sys.schemas s1 ON s1.schema_id = t1.schema_id
				 LEFT JOIN sys.tables t2 ON t2.object_id = fk.referenced_object_id
				 LEFT JOIN sys.schemas s2 ON s2.schema_id = t2.schema_id
				 ${where}`,
				params,
				o,
			),
			queryRows(
				db,
				`SELECT fk.name AS name, s1.name AS schema_name, t1.name AS table_name,
				        pc.name AS column_name, rc.name AS referenced_column
				 FROM sys.foreign_key_columns fkc
				 JOIN sys.foreign_keys fk ON fk.object_id = fkc.constraint_object_id
				 JOIN sys.tables t1 ON t1.object_id = fkc.parent_object_id
				 JOIN sys.schemas s1 ON s1.schema_id = t1.schema_id
				 LEFT JOIN sys.tables t2 ON t2.object_id = fkc.referenced_object_id
				 LEFT JOIN sys.schemas s2 ON s2.schema_id = t2.schema_id
				 JOIN sys.columns pc ON pc.object_id = fkc.parent_object_id AND pc.column_id = fkc.parent_column_id
				 LEFT JOIN sys.columns rc ON rc.object_id = fkc.referenced_object_id AND rc.column_id = fkc.referenced_column_id
				 ${where}
				 ORDER BY fkc.constraint_column_id`,
				params,
				o,
			),
		])
		if (!meta.ok) return meta
		if (!cols.ok) return cols

		const colMap = new Map<string, { columns: string[]; referencedColumns: Array<string | null> }>()
		for (const r of cols.result) {
			const key = gkey(S(r, 'schema_name'), S(r, 'table_name'), S(r, 'name'))
			let e = colMap.get(key)
			if (!e) {
				e = { columns: [], referencedColumns: [] }
				colMap.set(key, e)
			}
			e.columns.push(String(r.column_name))
			e.referencedColumns.push(S(r, 'referenced_column'))
		}

		// LEFT JOIN на родителя (sys.tables/sys.columns t2, rc) сохраняет видимый FK даже без
		// прав на родительскую таблицу; тогда referenced_table/referenced_column = NULL. Такой
		// FK нельзя описать полностью — возвращаем явную ошибку неполных метаданных, а не
		// молча теряем ключ (INNER JOIN) и не выдаём «null» за имя таблицы/колонки.
		const out: ForeignKey[] = []
		for (const r of meta.result) {
			const name = String(r.name)
			const key = gkey(S(r, 'schema_name'), S(r, 'table_name'), name)
			const fkSchema = S(r, 'schema_name')
			const referencedSchema = S(r, 'referenced_schema')
			const referencedTable = S(r, 'referenced_table')
			const c = colMap.get(key)
			if (referencedSchema == null || referencedTable == null) {
				return {
					ok: false,
					error: {
						message: `incomplete foreign-key metadata: ${fkSchema}.${name} references a parent table that is not fully visible (missing privileges on the referenced table)`,
						kind: 'query',
					},
				}
			}
			if (!c || c.columns.length === 0) {
				return {
					ok: false,
					error: {
						message: `incomplete foreign-key metadata: ${fkSchema}.${name} has no visible column mapping`,
						kind: 'query',
					},
				}
			}
			if (c.referencedColumns.some((rc) => rc == null)) {
				return {
					ok: false,
					error: {
						message: `incomplete foreign-key metadata: ${fkSchema}.${name} references parent columns that are not fully visible (missing privileges on the referenced table)`,
						kind: 'query',
					},
				}
			}
			out.push({
				name,
				schema: fkSchema,
				table: String(r.table_name),
				columns: c.columns,
				referencedSchema,
				referencedTable,
				referencedColumns: c.referencedColumns as string[],
				onDelete: refAction(S(r, 'on_delete')),
				onUpdate: refAction(S(r, 'on_update')),
			})
		}
		return { ok: true, result: out }
	},

	async listIndexes(db, o) {
		const schema = o.schema ?? 'dbo'
		// column_store_order_ordinal появился в sys.index_columns только в SQL Server 2022:
		// на 2019 и ранее безусловная ссылка роняла бы listIndexes даже для B-tree. Поле нужно
		// лишь для сортировки ORDER(...) упорядоченного columnstore (в результат оно не
		// попадает), поэтому при его отсутствии подставляем константу — порядок тогда падает
		// на index_column_id. Наличие поля узнаём из каталога (COL_LENGTH возвращает NULL для
		// отсутствующей колонки), а не по версии сервера.
		const cs = await queryRows(
			db,
			`SELECT CASE WHEN COL_LENGTH('sys.index_columns', 'column_store_order_ordinal') IS NULL THEN 0 ELSE 1 END AS has_cs`,
			[],
			o,
		)
		if (!cs.ok) return cs
		const hasCsOrder = Number(cs.result[0]?.has_cs) === 1
		const csSelect = hasCsOrder
			? 'ic.column_store_order_ordinal AS cs_order_ordinal'
			: 'CAST(0 AS int) AS cs_order_ordinal'
		const rows = await queryRows(
			db,
			`SELECT s.name AS schema_name, i.name AS name, i.is_unique AS is_unique, i.is_primary_key AS is_primary,
			        c.name AS column_name, ic.is_descending_key AS is_descending,
			        i.type AS index_type, ic.key_ordinal AS key_ordinal, ic.index_column_id AS index_column_id,
			        i.has_filter AS has_filter, i.filter_definition AS filter_definition,
			        ${csSelect}
			 FROM sys.indexes i
			 JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id
			 LEFT JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
			 JOIN sys.objects o ON o.object_id = i.object_id
			 JOIN sys.schemas s ON s.schema_id = o.schema_id
			 WHERE o.name = :table AND s.name = :schema AND i.index_id > 0 AND i.is_disabled = 0 AND i.is_hypothetical = 0 AND (i.type IN (5, 6) OR (i.type IN (1, 2) AND ic.key_ordinal > 0) OR i.type IN (3, 4) OR (i.type NOT IN (1, 2, 3, 4, 5, 6) AND ic.is_included_column = 0))
			 ORDER BY i.name, ic.key_ordinal, ic.index_column_id`,
			[p('table', o.table), p('schema', schema)],
			o,
		)
		if (!rows.ok) return rows

		const map = new Map<string, { info: IndexInfo; indexType: number; rows: Array<{ name: string | null; descending: boolean; keyOrdinal: number; columnId: number; csOrder: number }> }>()
		for (const r of rows.result) {
			const name = String(r.name)
			let e = map.get(name)
			if (!e) {
				e = {
					info: {
						name,
						schema: S(r, 'schema_name'),
						unique: B(r, 'is_unique'),
						primary: B(r, 'is_primary'),
						columns: [],
						// Фильтрованный индекс (sys.indexes.has_filter): индексирует только строки,
						// удовлетворяющие WHERE-предикату. Признак хранится отдельно от выражения —
						// filter_definition может быть null даже при has_filter=1 (нет прав
						// VIEW DEFINITION на таблицу).
						filtered: B(r, 'has_filter'),
						filterDefinition: S(r, 'filter_definition'),
					},
					indexType: N(r, 'index_type') ?? 0,
					rows: [],
				}
				map.set(name, e)
			}
			e.rows.push({
				name: S(r, 'column_name'),
				descending: B(r, 'is_descending'),
				keyOrdinal: N(r, 'key_ordinal') ?? 0,
				columnId: N(r, 'index_column_id') ?? 0,
				csOrder: N(r, 'cs_order_ordinal') ?? 0,
			})
		}
		const out: IndexInfo[] = []
		for (const e of map.values()) {
			// Упорядоченный columnstore (type 5/6) хранит key_ordinal = 0 для всех колонок —
			// порядок ORDER(...) задаёт column_store_order_ordinal (0 — колонка вне ключа
			// сортировки). Ключевые колонки сортируем по column_store_order_ordinal, остальные
			// (и обычные индексы) — по key_ordinal / index_column_id.
			const isColumnstore = e.indexType === 5 || e.indexType === 6
			e.rows.sort((a, b) => {
				if (isColumnstore) {
					const ao = a.csOrder === 0 ? Number.MAX_SAFE_INTEGER : a.csOrder
					const bo = b.csOrder === 0 ? Number.MAX_SAFE_INTEGER : b.csOrder
					if (ao !== bo) return ao - bo
				} else if (a.keyOrdinal !== b.keyOrdinal) {
					return a.keyOrdinal - b.keyOrdinal
				}
				return a.columnId - b.columnId
			})
			e.info.columns = e.rows.map((r) => {
				const col: IndexColumn = { name: r.name, descending: r.descending }
				// Упорядоченный columnstore (ORDER (...)): порядковый номер ключевой колонки
				// сохраняем в результате — иначе упорядоченный и неупорядоченный columnstore
				// неразличимы (csOrder раньше использовался только для сортировки).
				if (isColumnstore && r.csOrder > 0) col.orderOrdinal = r.csOrder
				return col
			})
			out.push(e.info)
		}
		return { ok: true, result: out }
	},

	async listConstraints(db, o) {
		const schema = o.schema ?? 'dbo'
		const out: ConstraintInfo[] = []
		const want = o.type

		if (want === undefined || want === 'primary_key' || want === 'unique') {
			const rows = await queryRows(
				db,
				`SELECT kc.name AS name, kc.type AS type, c.name AS column_name, s.name AS schema_name
				 FROM sys.key_constraints kc
				 JOIN sys.index_columns ic ON ic.object_id = kc.parent_object_id AND ic.index_id = kc.unique_index_id
				 JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
				 JOIN sys.objects o ON o.object_id = kc.parent_object_id
				 JOIN sys.schemas s ON s.schema_id = o.schema_id
				 WHERE o.name = :table AND s.name = :schema AND kc.type IN ('PK','UQ') AND ic.key_ordinal > 0
				 ORDER BY kc.name, ic.key_ordinal`,
				[p('table', o.table), p('schema', schema)],
				o,
			)
			if (!rows.ok) return rows
			const map = new Map<string, ConstraintInfo>()
			for (const r of rows.result) {
				const name = String(r.name)
				const type = String(r.type) === 'PK' ? ('primary_key' as const) : ('unique' as const)
				// One query returns both kinds; a request for a single type must not leak the other.
				if (want !== undefined && want !== type) continue
				let c = map.get(name)
				if (!c) {
					c = { name, type, columns: [], expression: null, schema: S(r, 'schema_name') }
					map.set(name, c)
				}
				c.columns.push(String(r.column_name))
			}
			out.push(...map.values())
		}

		if (want === undefined || want === 'check') {
			const rows = await queryRows(
				db,
				`SELECT cc.name AS name, cc.definition AS expression, col.name AS column_name, s.name AS schema_name
				 FROM sys.check_constraints cc
				 JOIN sys.objects o ON o.object_id = cc.parent_object_id
				 JOIN sys.schemas s ON s.schema_id = o.schema_id
				 LEFT JOIN sys.columns col ON col.object_id = cc.parent_object_id AND col.column_id = cc.parent_column_id
				 WHERE o.name = :table AND s.name = :schema
				 ORDER BY cc.name`,
				[p('table', o.table), p('schema', schema)],
				o,
			)
			if (!rows.ok) return rows
			for (const r of rows.result) {
				const colName = S(r, 'column_name')
				out.push({
					name: String(r.name),
					type: 'check',
					columns: colName != null ? [colName] : [],
					expression: S(r, 'expression'),
					schema: S(r, 'schema_name'),
				})
			}
		}

		return { ok: true, result: out }
	},

	async listRoutines(db, o) {
		const kindClause =
			o.kind === 'procedure'
				? "AND o.type IN ('P','PC')"
				: o.kind === 'function'
					? "AND o.type IN ('FN','IF','TF','FS','FT','AF')"
					: "AND o.type IN ('P','PC','FN','IF','TF','FS','FT','AF')"
		const schemaClause = o.schema !== undefined ? 'AND s.name = :schema' : `AND ${NON_SYSTEM}`
		const rows = await queryRows(
			db,
			`SELECT s.name AS schema_name, o.name AS name, o.type AS type
			 FROM sys.objects o
			 JOIN sys.schemas s ON s.schema_id = o.schema_id
			 WHERE 1=1 ${kindClause} ${schemaClause} AND o.is_ms_shipped = 0`,
			o.schema !== undefined ? [p('schema', o.schema)] : [],
			o,
		)
		if (!rows.ok) return rows
		const out: RoutineRef[] = []
		for (const r of rows.result) {
			const type = String(r.type).trim()
			out.push({
				schema: S(r, 'schema_name'),
				name: String(r.name),
				kind: type === 'P' || type === 'PC' ? 'procedure' : 'function',
				// T-SQL не допускает перегрузку процедур/функций — сигнатура не нужна.
				argTypes: null,
			})
		}
		return { ok: true, result: out }
	},

	async listTriggers(db, o) {
		// o.schema/o.table фильтруют по таблице (родителю триггера): триггер — отдельный
		// объект схемы, и его собственная схема может отличаться от схемы таблицы.
		const schemaClause = o.schema !== undefined ? 'AND ps.name = :schema' : ''
		const tableClause = o.table !== undefined ? 'AND t.name = :table' : ''
		const params: TDbParam[] = []
		if (o.schema !== undefined) params.push(p('schema', o.schema))
		if (o.table !== undefined) params.push(p('table', o.table))

		const [meta, events] = await Promise.all([
			queryRows(
				db,
				// sys.objects, not sys.tables: an INSTEAD OF trigger lives on a view, and
				// joining only sys.tables silently dropped it. Схему берём у собственной
				// записи триггера (tro/ts), а не у родителя — она и есть schema триггера;
				// схему таблицы оставляем в tableSchema.
				`SELECT ts.name AS schema_name, tr.name AS name, t.name AS table_name,
				        ps.name AS table_schema,
				        tr.is_disabled AS is_disabled, tr.is_instead_of_trigger AS is_instead_of,
				        tr.object_id AS object_id
				 FROM sys.triggers tr
				 JOIN sys.objects tro ON tro.object_id = tr.object_id
				 JOIN sys.schemas ts ON ts.schema_id = tro.schema_id
				 JOIN sys.objects t ON t.object_id = tr.parent_id AND t.type IN ('U','V')
				 JOIN sys.schemas ps ON ps.schema_id = t.schema_id
				 WHERE 1=1 ${schemaClause} ${tableClause}`,
				params,
				o,
			),
			queryRows(
				db,
				`SELECT tr.object_id AS object_id, te.type_desc AS event_type
				 FROM sys.trigger_events te
				 JOIN sys.triggers tr ON tr.object_id = te.object_id
				 JOIN sys.objects t ON t.object_id = tr.parent_id AND t.type IN ('U','V')
				 JOIN sys.schemas ps ON ps.schema_id = t.schema_id
				 WHERE 1=1 ${schemaClause} ${tableClause}`,
				params,
				o,
			),
		])
		if (!meta.ok) return meta
		if (!events.ok) return events

		// События сопоставляются по object_id триггера: имя может повторяться в разных
		// схемах, а (schema, name) в двух запросах читалось бы из разных мест.
		const evMap = new Map<string, Array<'insert' | 'update' | 'delete'>>()
		for (const r of events.result) {
			const oid = N(r, 'object_id')
			if (oid == null) continue
			const key = String(oid)
			const t = String(r.event_type).toLowerCase()
			let arr = evMap.get(key)
			if (!arr) {
				arr = []
				evMap.set(key, arr)
			}
			if (t === 'insert') arr.push('insert')
			else if (t === 'update') arr.push('update')
			else if (t === 'delete') arr.push('delete')
		}

		const out: TriggerInfo[] = []
		for (const r of meta.result) {
			const oid = N(r, 'object_id')
			const name = String(r.name)
			out.push({
				schema: S(r, 'schema_name'),
				name,
				table: String(r.table_name),
				tableSchema: S(r, 'table_schema'),
				column: null,
				timing: B(r, 'is_instead_of') ? 'instead_of' : 'after',
				events: oid == null ? [] : evMap.get(String(oid)) ?? [],
				enabled: !B(r, 'is_disabled'),
			})
		}
		return { ok: true, result: out }
	},

	async listSequences(db, o) {
		const schemaClause = o.schema !== undefined ? 'AND s.name = :schema' : `AND ${NON_SYSTEM}`
		const rows = await queryRows(
			db,
			`SELECT s.name AS schema_name, seq.name AS name
			 FROM sys.sequences seq
			 JOIN sys.schemas s ON s.schema_id = seq.schema_id
			 WHERE 1=1 ${schemaClause}`,
			o.schema !== undefined ? [p('schema', o.schema)] : [],
			o,
		)
		if (!rows.ok) return rows
		const out: SequenceRef[] = []
		for (const r of rows.result) out.push({ schema: S(r, 'schema_name'), name: String(r.name) })
		return { ok: true, result: out }
	},

	async getDdl(db, o) {
		const typeClause: Record<DefinitionInfo['objectType'], string> = {
			view: "o.type = 'V'",
			// CLR-рутины (PC/FS/FT/AF) listRoutines возвращает; здесь включаем те же типы,
			// чтобы существующий объект не отвечал пустым списком (текст для них — null).
			procedure: "o.type IN ('P','PC')",
			function: "o.type IN ('FN','IF','TF','FS','FT','AF')",
			trigger: "o.type = 'TR'",
		}
		const tableClause = o.objectType === 'trigger' && o.table !== undefined ? 'AND t.name = :table' : ''
		const schemaClause = o.schema !== undefined ? 'AND s.name = :schema' : `AND ${NON_SYSTEM}`
		const params: TDbParam[] = [p('name', o.name)]
		if (o.schema !== undefined) params.push(p('schema', o.schema))
		if (o.objectType === 'trigger' && o.table !== undefined) params.push(p('table', o.table))

		const rows = await queryRows(
			db,
			`SELECT s.name AS schema_name, o.name AS name, o.type AS type,
			        m.definition AS definition, t.name AS table_name
			 FROM sys.objects o
			 JOIN sys.schemas s ON s.schema_id = o.schema_id
			 LEFT JOIN sys.sql_modules m ON m.object_id = o.object_id
			 LEFT JOIN sys.objects t ON t.object_id = o.parent_object_id AND t.type IN ('U','V')
			 WHERE ${typeClause[o.objectType]} AND o.name = :name ${schemaClause} ${tableClause}`,
			params,
			o,
		)
		if (!rows.ok) return rows
		const out: DefinitionInfo[] = []
		for (const r of rows.result) {
			out.push({
				schema: S(r, 'schema_name'),
				name: String(r.name),
				table: S(r, 'table_name'),
				objectType: o.objectType,
				definition: S(r, 'definition'),
				definitionKind: 'full',
			})
		}
		return { ok: true, result: out }
	},
}
