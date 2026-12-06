import type { DbConnection } from '../db'
import type { TDbParam, TResult, TDbError } from '../db/types'
import type {
	CatalogAdapter,
	ColumnInfo,
	ConstraintInfo,
	DefinitionInfo,
	ForeignKey,
	IndexInfo,
	MetaOpts,
	ReferentialAction,
	RoutineRef,
	SequenceRef,
	TableDescription,
	TableRef,
	TriggerInfo,
} from './types'
import { queryRows, pgCategoryByOid } from './common'

const p = (name: string, value: unknown): TDbParam => ({ name, value })
const S = (r: Record<string, unknown>, k: string): string | null => (r[k] == null ? null : String(r[k]))
const B = (r: Record<string, unknown>, k: string): boolean => r[k] === true || r[k] === 1 || r[k] === '1'
const N = (r: Record<string, unknown>, k: string): number | null => (r[k] == null ? null : Number(r[k]))

// Групповой ключ из нескольких идентификаторов: сериализованный кортеж не склеивает
// разные объекты, чьи quoted identifiers содержат '.' или '|'.
const gkey = (...parts: Array<string | null>): string => JSON.stringify(parts)

const NON_SYSTEM = `(n.nspname <> 'information_schema' AND NOT starts_with(n.nspname, 'pg_'))`

function refAction(code: string | null): ReferentialAction {
	switch (code) {
		case 'c':
			return 'CASCADE'
		case 'n':
			return 'SET NULL'
		case 'd':
			return 'SET DEFAULT'
		case 'r':
			return 'RESTRICT'
		default:
			return 'NO ACTION'
	}
}

/** Имя типа формируется в SQL: пользовательские типы и массивы квалифицируются по OID с
 * quote_ident (явная схема, не зависит от search_path), модификатор (typmod) выводится из
 * format_type, встроенные имена — целиком через format_type(). JS ничего не нормализует:
 * quoted identifier "Status"[] не должен терять регистр, поэтому нижний регистр здесь не
 * приводится. */
function pgDataType(dataType: string): string {
	return dataType
}

/** Старшая версия сервера из current_setting('server_version_num'): 15 и выше имеют
 * pg_constraint.confdelsetcols (список колонок в ON DELETE SET NULL (col)/SET DEFAULT
 * (col)); на 14 и раньше колонки нет, и ссылка на неё уронила бы любой listForeignKeys. */
async function pgServerMajor(db: DbConnection, o: MetaOpts): Promise<TResult<number, TDbError>> {
	const rows = await queryRows(db, `SELECT current_setting('server_version_num')::int AS version_num`, [], o)
	if (!rows.ok) return rows
	const raw = rows.result[0]?.version_num
	const v = raw == null ? 0 : Number(raw)
	// server_version_num = major*10000 + minor*100 + patch (150002 → major 15).
	return { ok: true, result: v >= 10000 ? Math.floor(v / 10000) : v }
}

export const pgCatalog: CatalogAdapter = {
	async listSchemas(db, o) {
		const rows = await queryRows(
			db,
			`SELECT n.nspname AS name FROM pg_namespace n WHERE ${NON_SYSTEM} ORDER BY n.nspname`,
			[],
			o,
		)
		if (!rows.ok) return rows
		return { ok: true, result: rows.result.map((r) => String(r.name)) }
	},

	async listTables(db, o) {
		const schemaClause = o.schema !== undefined ? 'AND n.nspname::text = :schema' : `AND ${NON_SYSTEM}`
		const rows = await queryRows(
			db,
			`SELECT n.nspname AS schema_name, c.relname AS name, obj_description(c.oid, 'pg_class') AS comment
			 FROM pg_class c
			 JOIN pg_namespace n ON n.oid = c.relnamespace
			 WHERE c.relkind IN ('r','p','f') ${schemaClause}`,
			o.schema !== undefined ? [p('schema', o.schema)] : [],
			o,
		)
		if (!rows.ok) return rows
		const out: TableRef[] = []
		for (const r of rows.result) out.push({ schema: S(r, 'schema_name'), name: String(r.name), comment: S(r, 'comment') })
		return { ok: true, result: out }
	},

	async listViews(db, o) {
		const schemaClause = o.schema !== undefined ? 'AND n.nspname::text = :schema' : `AND ${NON_SYSTEM}`
		const rows = await queryRows(
			db,
			`SELECT n.nspname AS schema_name, c.relname AS name, obj_description(c.oid, 'pg_class') AS comment
			 FROM pg_class c
			 JOIN pg_namespace n ON n.oid = c.relnamespace
			 WHERE c.relkind IN ('v','m') ${schemaClause}`,
			o.schema !== undefined ? [p('schema', o.schema)] : [],
			o,
		)
		if (!rows.ok) return rows
		const out: TableRef[] = []
		for (const r of rows.result) out.push({ schema: S(r, 'schema_name'), name: String(r.name), comment: S(r, 'comment') })
		return { ok: true, result: out }
	},

	async describeTable(db, o) {
		const schema = o.schema ?? 'public'
		// PostgreSQL 18 вводит временные PRIMARY KEY/UNIQUE (WITHOUT OVERLAPS) с
		// pg_constraint.conperiod = true: TableDescription/ColumnInfo не могут нести признак
		// PERIOD (паритет vv-db-mcp/types.ts), поэтому временный PK нельзя выдавать за обычный
		// первичный ключ — исключаем его из primaryKey на 18+. На старых версиях столбца
		// conperiod нет, и ссылка на него роняла бы любой describeTable.
		const ver = await pgServerMajor(db, o)
		if (!ver.ok) return ver
		const hasConperiod = ver.result >= 18
		// Описание читается несколькими запросами без общего снимка каталога: конкурентный
		// DDL между ними может «порвать» описание (чтение не атомарно).
		const [head, cols, pk] = await Promise.all([
			queryRows(
				db,
				// Only what this API describes: an unconstrained pg_class lookup reported a
				// sequence (relkind 'S') as an existing table.
				`SELECT c.relkind AS relkind, obj_description(c.oid, 'pg_class') AS comment
				 FROM pg_class c
				 JOIN pg_namespace n ON n.oid = c.relnamespace
				 WHERE c.relname::text = :table AND n.nspname::text = :schema AND c.relkind IN ('r','p','f','v','m')`,
				[p('table', o.table), p('schema', schema)],
				o,
			),
			queryRows(
				db,
				`SELECT a.attnum AS position, a.attname AS name,
				        CASE
				          -- Массивом считаем тип только если его OID совпадает с typarray элемента:
				          -- typcategory='A' можно задать и у обычного user-типа, а при наличии ELEMENT
				          -- имя не должно подменяться на «элемент[]».
				          WHEN t.typelem <> 0 AND et.typarray = t.oid THEN
				            CASE WHEN et.typnamespace <> 'pg_catalog'::regnamespace
				                 THEN quote_ident(en.nspname) || '.' || quote_ident(et.typname) ||
				                      -- Модификатор элемента (отдельного поля у массива нет): выводим
				                      -- его из format_type на элементе, суффикс [] идёт ПОСЛЕ модификатора.
				                      CASE WHEN a.atttypmod <> -1 THEN
				                        right(format_type(et.oid, a.atttypmod), char_length(format_type(et.oid, a.atttypmod)) - char_length(format_type(et.oid, NULL)))
				                      ELSE '' END || '[]'
				                 ELSE format_type(a.atttypid, a.atttypmod)
				            END
				          WHEN t.typnamespace <> 'pg_catalog'::regnamespace
				            OR t.typtype IN ('d', 'e') OR t.typcategory = 'C' THEN
				            quote_ident(tn.nspname) || '.' || quote_ident(t.typname) ||
				            -- Пользовательский тип с typmod (напр. geometry(Point,4326)): голое имя
				            -- теряло бы подтип/SRID. Модификатор — хвостовой суффикс format_type.
				            CASE WHEN a.atttypmod <> -1 THEN
				              right(format_type(t.oid, a.atttypmod), char_length(format_type(t.oid, a.atttypmod)) - char_length(format_type(t.oid, NULL)))
				            ELSE '' END
				          ELSE
				            -- Встроенный тип: format_type сохраняет модификаторы без отдельного поля
				            -- (bit(8), timestamp(6) without time zone, interval …), а «"char"» отдаёт
				            -- в кавычках.
				            format_type(a.atttypid, a.atttypmod)
				        END AS data_type,
				        bt.oid AS base_oid,
				        information_schema._pg_char_max_length(bt.oid, bt.eff_typmod) AS char_len,
				        information_schema._pg_numeric_precision(bt.oid, bt.eff_typmod) AS num_precision,
				        information_schema._pg_numeric_scale(bt.oid, bt.eff_typmod) AS num_scale,
				        -- Nullable определяется ТОЛЬКО собственным флагом a.attnotnull. NOT NULL
				        -- домена не гарантирует отсутствия NULL в колонке: значение уже доменного
				        -- типа (напр. NULL из скалярного подзапроса без строк) записывается без
				        -- повторной проверки домена, поэтому выдавать доменную гарантию нельзя.
				        CASE WHEN a.attnotnull THEN 'NO' ELSE 'YES' END AS is_nullable,
				        -- Домен с DEFAULT задаёт дефолт только у ТАБЛИЦЫ. Колонка представления/
				        -- materialized view без собственного DEFAULT должна остаться без дефолта:
				        -- подставлять доменный DEFAULT для 'v'/'m' нельзя.
			        CASE WHEN a.attgenerated = '' THEN COALESCE(pg_get_expr(d.adbin, d.adrelid),
			          CASE WHEN c.relkind NOT IN ('v','m') THEN bt.dom_default END) ELSE NULL END AS default_value,
				        col_description(a.attrelid, a.attnum) AS comment
				 FROM pg_attribute a
				 JOIN pg_class c ON c.oid = a.attrelid
				 JOIN pg_namespace n ON n.oid = c.relnamespace
				 JOIN pg_type t ON t.oid = a.atttypid
				 JOIN pg_namespace tn ON tn.oid = t.typnamespace
				 LEFT JOIN pg_type et ON et.oid = t.typelem
				 LEFT JOIN pg_namespace en ON en.oid = et.typnamespace
				 LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
				 LEFT JOIN LATERAL (
				   WITH RECURSIVE bt AS (
				     SELECT oid, typbasetype, typtype, typname, typtypmod, typdefaultbin, 0 AS lvl
				     FROM pg_type
				     WHERE oid = a.atttypid
				     UNION ALL
				     SELECT p.oid, p.typbasetype, p.typtype, p.typname, p.typtypmod, p.typdefaultbin, bt.lvl + 1
				     FROM pg_type p
				     JOIN bt ON p.oid = bt.typbasetype
				     WHERE bt.typtype = 'd'
				   )
				   SELECT b.oid, b.typname,
				          CASE WHEN a.atttypmod <> -1 THEN a.atttypmod ELSE COALESCE((SELECT m.typtypmod FROM bt m WHERE m.typtypmod <> -1 ORDER BY m.lvl LIMIT 1), -1) END AS eff_typmod,
				          (SELECT pg_get_expr(m.typdefaultbin, 0) FROM bt m WHERE m.lvl = 0 AND m.typtype = 'd' AND m.typdefaultbin IS NOT NULL) AS dom_default
				   FROM bt b WHERE b.typtype <> 'd' LIMIT 1
				 ) bt ON true
				 WHERE c.relname::text = :table AND n.nspname::text = :schema AND a.attnum > 0 AND NOT a.attisdropped
				 ORDER BY a.attnum`,
				[p('table', o.table), p('schema', schema)],
				o,
			),
			queryRows(
				db,
				`SELECT a.attname AS name
			 FROM pg_index i
			 JOIN pg_class c ON c.oid = i.indrelid
			 JOIN pg_namespace n ON n.oid = c.relnamespace
			 CROSS JOIN LATERAL unnest(i.indkey::int2[]) WITH ORDINALITY AS u(attnum, ord)
			 JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = u.attnum
			 WHERE c.relname::text = :table AND n.nspname::text = :schema AND i.indisprimary AND u.ord <= i.indnkeyatts
			   ${hasConperiod ? 'AND NOT EXISTS (SELECT 1 FROM pg_constraint pc WHERE pc.conindid = i.indexrelid AND pc.conperiod)' : ''}
			 ORDER BY u.ord`,
				[p('table', o.table), p('schema', schema)],
				o,
			),
		])
		if (!head.ok) return head
		if (!cols.ok) return cols
		if (!pk.ok) return pk

		// Пустой head — объекта в каталоге нет: { ok: true } с пустым columns молча
		// проглотил бы опечатку в имени схемы/таблицы.
		if (head.result.length === 0) {
			return { ok: false, error: { message: `no such object: ${schema}.${o.table}`, kind: 'query', code: 'NO_SUCH_TABLE' } }
		}

		const headRow = head.result[0]!
		const relkind = String(headRow.relkind)
		const objectType: 'table' | 'view' = relkind === 'v' || relkind === 'm' ? 'view' : 'table'
		const comment = S(headRow, 'comment')
		const pkNames = pk.result.map((r) => String(r.name))

		const columns: ColumnInfo[] = cols.result.map((r) => {
			const dataType = pgDataType(String(r.data_type))
			// Категория и размеры — от базового типа (у домена и его имени своих нет);
			// dataType при этом сохраняет объявленное имя (домен, quoted identifier).
			const cat = pgCategoryByOid(N(r, 'base_oid'))
			return {
				position: N(r, 'position') ?? 0,
				name: String(r.name),
				dataType,
				typeCategory: cat,
				length: cat === 'string' ? N(r, 'char_len') : null,
				precision: cat === 'decimal' ? N(r, 'num_precision') : null,
				scale: cat === 'decimal' ? N(r, 'num_scale') : null,
				nullable: String(r.is_nullable).toUpperCase() === 'YES',
				defaultValue: S(r, 'default_value'),
				isPrimaryKey: pkNames.includes(String(r.name)),
				comment: S(r, 'comment'),
			}
		})

		const desc: TableDescription = {
			// Фактически прочитанная схема (o.schema ?? 'public'), а не входной аргумент:
			// при schema = null запрос читал 'public', и ответ не должен говорить null.
			schema,
			name: o.table,
			objectType,
			comment,
			columns,
			primaryKey: pkNames,
		}
		return { ok: true, result: desc }
	},

	async listForeignKeys(db, o) {
		const ver = await pgServerMajor(db, o)
		if (!ver.ok) return ver
		const hasDelSetCols = ver.result >= 15
		// PostgreSQL 18 вводит временные внешние ключи (FK с PERIOD): у них pg_constraint.conperiod
		// = true, а ForeignKeyInfo не может нести признак PERIOD (паритет vv-db-mcp/types.ts) —
		// выдавать такие ключи как обычные нельзя, поэтому на 18+ исключаем их явно. На старых
		// версиях столбца conperiod нет, и ссылка на него роняла бы любой listForeignKeys.
		const hasConperiod = ver.result >= 18
		const filters: string[] = []
		const params: TDbParam[] = []
		if (o.schema !== undefined && o.table !== undefined) {
			// Пара сторон: иначе FK для A.X вернёт и FK между B.X и A.Y (кросс-схемное ложное срабатывание).
			filters.push('((n1.nspname::text = :schema AND c1.relname::text = :table) OR (n2.nspname::text = :schema AND c2.relname::text = :table))')
			params.push(p('schema', o.schema), p('table', o.table))
		} else if (o.schema !== undefined) {
			filters.push('(n1.nspname::text = :schema OR n2.nspname::text = :schema)')
			params.push(p('schema', o.schema))
		} else if (o.table !== undefined) {
			filters.push('(c1.relname::text = :table OR c2.relname::text = :table)')
			params.push(p('table', o.table))
		}
		// A partitioned referencing table clones the FK onto each child partition
		// (conparentid <> 0, same confrelid as the parent) - those clones are the real,
		// enforced key on the child and must be KEPT. A partitioned referenced table adds
		// per-partition "clone" constraints whose confrelid differs from the parent's: those
		// are catalog implementation details, not distinct user FKs, and must be EXCLUDED.
		// Distinguish by comparing confrelid with the parent constraint's confrelid;
		// relispartition alone cannot, since a source-side copy may also point at a leaf
		// partition and would then be wrongly dropped.
		const fkWhere = `con.contype = 'f' AND NOT EXISTS (SELECT 1 FROM pg_constraint p WHERE p.oid = con.conparentid AND p.confrelid <> con.confrelid)${hasConperiod ? ' AND NOT con.conperiod' : ''}${filters.length > 0 ? ` AND ${filters.join(' AND ')}` : ''}`

		// confdelsetcols (список колонок ON DELETE SET NULL/SET DEFAULT (col)) появился в
		// PostgreSQL 15: на 14 и раньше колонки нет, и безусловная ссылка роняла бы любой
		// listForeignKeys. На старых версиях on_delete_cols подменяем NULL. Агрегируем
		// a.attname::text (text[]) — name[] node-postgres со стандартными парсерами отдаёт
		// строкой, и список колонок потерялся бы при проверке Array.isArray().
		const delColsLateral = hasDelSetCols
			? `LEFT JOIN LATERAL (
			        SELECT array_agg(a.attname::text ORDER BY u.ord) AS del_cols
			        FROM unnest(con.confdelsetcols) WITH ORDINALITY AS u(attnum, ord)
			        JOIN pg_attribute a ON a.attrelid = con.conrelid AND a.attnum = u.attnum
			        ) dcols ON true`
			: ''
		const delColsSelect = hasDelSetCols ? 'dcols.del_cols AS on_delete_cols' : 'CAST(NULL AS text[]) AS on_delete_cols'

		// FK читаются двумя запросами без общего снимка каталога: конкурентный DDL между
		// ними может «порвать» описание (чтение не атомарно).
		const [meta, cols] = await Promise.all([
			queryRows(
				db,
				`SELECT con.conname AS name,
			        n1.nspname AS schema_name, c1.relname AS table_name,
			        n2.nspname AS referenced_schema, c2.relname AS referenced_table,
			        con.confdeltype AS on_delete, con.confupdtype AS on_update,
			        ${delColsSelect}
			        FROM pg_constraint con
			        JOIN pg_class c1 ON c1.oid = con.conrelid
			        JOIN pg_namespace n1 ON n1.oid = c1.relnamespace
			        JOIN pg_class c2 ON c2.oid = con.confrelid
			        JOIN pg_namespace n2 ON n2.oid = c2.relnamespace
			        ${delColsLateral}
			        WHERE ${fkWhere}`,
				params,
				o,
			),
			queryRows(
				db,
				`SELECT con.conname AS name, n1.nspname AS schema_name, c1.relname AS table_name,
				        a1.attname AS column_name, a2.attname AS referenced_column
				 FROM pg_constraint con
				 CROSS JOIN LATERAL unnest(con.conkey, con.confkey) WITH ORDINALITY AS u(col, refcol, ord)
				 JOIN pg_class c1 ON c1.oid = con.conrelid
				 JOIN pg_namespace n1 ON n1.oid = c1.relnamespace
				 JOIN pg_class c2 ON c2.oid = con.confrelid
				 JOIN pg_namespace n2 ON n2.oid = c2.relnamespace
				 JOIN pg_attribute a1 ON a1.attrelid = con.conrelid AND a1.attnum = u.col
				 JOIN pg_attribute a2 ON a2.attrelid = con.confrelid AND a2.attnum = u.refcol
				 WHERE ${fkWhere}
				 ORDER BY con.conname, u.ord`,
				params,
				o,
			),
		])
		if (!meta.ok) return meta
		if (!cols.ok) return cols

		const colMap = new Map<string, { columns: string[]; referencedColumns: string[] }>()
		for (const r of cols.result) {
			const key = gkey(S(r, 'schema_name'), S(r, 'table_name'), S(r, 'name'))
			let e = colMap.get(key)
			if (!e) {
				e = { columns: [], referencedColumns: [] }
				colMap.set(key, e)
			}
			e.columns.push(String(r.column_name))
			e.referencedColumns.push(String(r.referenced_column))
		}

		const out: ForeignKey[] = []
		for (const r of meta.result) {
			const name = String(r.name)
			const key = gkey(S(r, 'schema_name'), S(r, 'table_name'), name)
			const c = colMap.get(key) ?? { columns: [], referencedColumns: [] }
			// ON DELETE SET NULL (col)/SET DEFAULT (col): список дочерних колонок из
			// pg_constraint.confdelsetcols (номера атрибутов разрешены в имена в SQL).
			// null — правило без списка колонок; у остальных СУБД поля нет вовсе.
			const delCols = r.on_delete_cols
			out.push({
				name,
				schema: S(r, 'schema_name'),
				table: String(r.table_name),
				columns: c.columns,
				referencedSchema: S(r, 'referenced_schema'),
				referencedTable: String(r.referenced_table),
				referencedColumns: c.referencedColumns,
				onDelete: refAction(S(r, 'on_delete')),
				onUpdate: refAction(S(r, 'on_update')),
				onDeleteColumns: delCols == null ? null : Array.isArray(delCols) ? delCols.map((x) => String(x)) : null,
			})
		}
		return { ok: true, result: out }
	},

	async listIndexes(db, o) {
		const schema = o.schema ?? 'public'
		const rows = await queryRows(
			db,
			`SELECT i.relname AS name, ix.indisunique AS is_unique, ix.indisprimary AS is_primary,
			        a.attname AS column_name,
			        ((u.opt::int & 1) = 1) AS is_desc
			 FROM pg_index ix
			 JOIN pg_class i ON i.oid = ix.indexrelid
			 JOIN pg_class t ON t.oid = ix.indrelid
			 JOIN pg_namespace n ON n.oid = t.relnamespace
			 CROSS JOIN LATERAL unnest(ix.indkey::int2[], ix.indoption::int2[]) WITH ORDINALITY AS u(attnum, opt, ord)
			 LEFT JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = u.attnum
			 WHERE t.relname::text = :table AND n.nspname::text = :schema AND ix.indisvalid
			   AND ix.indpred IS NULL AND u.ord <= ix.indnkeyatts
			 ORDER BY i.relname, u.ord`,
			[p('table', o.table), p('schema', schema)],
			o,
		)
		if (!rows.ok) return rows

		const map = new Map<string, IndexInfo>()
		for (const r of rows.result) {
			const name = String(r.name)
			let idx = map.get(name)
			if (!idx) {
				idx = { name, unique: B(r, 'is_unique'), primary: B(r, 'is_primary'), columns: [] }
				map.set(name, idx)
			}
			idx.columns.push({ name: S(r, 'column_name'), descending: B(r, 'is_desc') })
		}
		return { ok: true, result: [...map.values()] }
	},

	async listConstraints(db, o) {
		const schema = o.schema ?? 'public'
		const out: ConstraintInfo[] = []
		const want = o.type

		if (want === undefined || want === 'primary_key' || want === 'unique') {
			// PostgreSQL 18 вводит временные PRIMARY KEY/UNIQUE (WITHOUT OVERLAPS) с
			// pg_constraint.conperiod = true: ConstraintInfo не может нести признак PERIOD
			// (паритет vv-db-mcp/types.ts), поэтому такое ограничение нельзя выдавать за обычное —
			// исключаем его на 18+. На старых версиях столбца conperiod нет, и ссылка на него
			// роняла бы listConstraints.
			const ver = await pgServerMajor(db, o)
			if (!ver.ok) return ver
			const hasConperiod = ver.result >= 18
			const rows = await queryRows(
				db,
				`SELECT con.conname AS name, con.contype AS type, a.attname AS column_name
			 FROM pg_constraint con
			 JOIN pg_class t ON t.oid = con.conrelid
			 JOIN pg_namespace n ON n.oid = t.relnamespace
			 JOIN pg_index i ON i.indexrelid = con.conindid
			 CROSS JOIN LATERAL unnest(con.conkey) WITH ORDINALITY AS u(col, ord)
			 JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = u.col
			 WHERE t.relname::text = :table AND n.nspname::text = :schema AND con.contype IN ('p','u')
			   AND u.ord <= i.indnkeyatts ${hasConperiod ? 'AND NOT con.conperiod' : ''}
			 ORDER BY con.conname, u.ord`,
				[p('table', o.table), p('schema', schema)],
				o,
			)
			if (!rows.ok) return rows
			const map = new Map<string, ConstraintInfo>()
			for (const r of rows.result) {
				const name = String(r.name)
				const type = String(r.type) === 'p' ? ('primary_key' as const) : ('unique' as const)
				// PK and UNIQUE share one query, so a request for a single type must not leak the other.
				if (want !== undefined && want !== type) continue
				let c = map.get(name)
				if (!c) {
					c = { name, type, columns: [], expression: null, schema }
					map.set(name, c)
				}
				c.columns.push(String(r.column_name))
			}
			out.push(...map.values())
		}

		if (want === undefined || want === 'check') {
			const rows = await queryRows(
				db,
				`SELECT con.conname AS name, pg_get_expr(con.conbin, con.conrelid) AS expression,
				        a.attname AS column_name
				 FROM pg_constraint con
				 JOIN pg_class t ON t.oid = con.conrelid
				 JOIN pg_namespace n ON n.oid = t.relnamespace
				 LEFT JOIN LATERAL unnest(con.conkey) WITH ORDINALITY AS u(attnum, ord) ON true
				 LEFT JOIN pg_attribute a ON a.attrelid = con.conrelid AND a.attnum = u.attnum
				 WHERE t.relname::text = :table AND n.nspname::text = :schema AND con.contype = 'c'
				 ORDER BY con.conname, u.ord`,
				[p('table', o.table), p('schema', schema)],
				o,
			)
			if (!rows.ok) return rows
			const map = new Map<string, ConstraintInfo>()
			for (const r of rows.result) {
				const name = String(r.name)
				let c = map.get(name)
				if (!c) {
					c = { name, type: 'check', columns: [], expression: S(r, 'expression'), schema }
					map.set(name, c)
				}
				// conkey пуст для CHECK без ссылки на колонки (напр. CHECK (true)):
				// тогда column_name = NULL и массив колонок остаётся пустым.
				const col = S(r, 'column_name')
				if (col != null) c.columns.push(col)
			}
			out.push(...map.values())
		}

		return { ok: true, result: out }
	},

	async listRoutines(db, o) {
		const kindClause =
			o.kind === 'procedure'
				? "AND p.prokind = 'p'"
				: o.kind === 'function'
					? "AND p.prokind IN ('f','w')"
					: "AND p.prokind IN ('p','f','w')"
		const schemaClause = o.schema !== undefined ? 'AND n.nspname::text = :schema' : `AND ${NON_SYSTEM}`
		const rows = await queryRows(
			db,
			`SELECT n.nspname AS schema_name, p.proname AS name, p.prokind AS prokind,
			        a.arg_types AS arg_types
			 FROM pg_proc p
			 JOIN pg_namespace n ON n.oid = p.pronamespace
			 LEFT JOIN LATERAL (
			     SELECT COALESCE(array_agg(
			         CASE
			           WHEN ty.typelem <> 0 AND et.typarray = ty.oid THEN
			             CASE WHEN et.typnamespace <> 'pg_catalog'::regnamespace
			                  THEN quote_ident(en.nspname) || '.' || quote_ident(et.typname) || '[]'
			                  ELSE format_type(ty.oid, NULL)
			             END
			           WHEN ty.typnamespace <> 'pg_catalog'::regnamespace
			             THEN quote_ident(ns.nspname) || '.' || quote_ident(ty.typname)
			           ELSE format_type(ty.oid, NULL)
			         END
			         ORDER BY t.ord), '{}') AS arg_types
			     FROM unnest(p.proargtypes::oid[]) WITH ORDINALITY AS t(oid, ord)
			     JOIN pg_type ty ON ty.oid = t.oid
			     JOIN pg_namespace ns ON ns.oid = ty.typnamespace
			     LEFT JOIN pg_type et ON et.oid = ty.typelem
			     LEFT JOIN pg_namespace en ON en.oid = et.typnamespace
			 ) a ON true
			 WHERE 1=1 ${kindClause} ${schemaClause}`,
			o.schema !== undefined ? [p('schema', o.schema)] : [],
			o,
		)
		if (!rows.ok) return rows
		const out: RoutineRef[] = []
		for (const r of rows.result) {
			// Перегрузки одного имени различимы по сигнатуре: identity-аргументы дают типы
			// входных (IN/INOUT) параметров без OUT/TABLE, в порядке объявления. Массив типов
			// формируется в SQL (format_type по каждому OID из proargtypes), поэтому имена
			// параметров и типы с запятой/пробелом («A, B», «x integer») не портят результат.
			// Пустая рутина без входных аргументов — пустой массив, не null. Дубликаты не
			// сливаются, т.к. сигнатуры перегрузок различны по построению.
			const rawArgs = r.arg_types
			const argTypes: string[] = Array.isArray(rawArgs) ? rawArgs.map((x) => String(x)) : []
			out.push({
				schema: S(r, 'schema_name'),
				name: String(r.name),
				kind: String(r.prokind) === 'p' ? 'procedure' : 'function',
				argTypes,
			})
		}
		return { ok: true, result: out }
	},

	async listTriggers(db, o) {
		const schemaClause = o.schema !== undefined ? 'AND n.nspname::text = :schema' : ''
		const tableClause = o.table !== undefined ? 'AND c.relname::text = :table' : ''
		const params: TDbParam[] = []
		if (o.schema !== undefined) params.push(p('schema', o.schema))
		if (o.table !== undefined) params.push(p('table', o.table))

		// Клон триггера на секции (tgparentid <> 0) — не самостоятельный объект DDL: в общем
		// списке (без фильтра table) исключаем его, иначе выгрузка схемы получила бы
		// конфликтующий CREATE TRIGGER на секции. При запросе триггеров КОНКРЕТНОЙ таблицы
		// (секции) клон — это триггер, реально срабатывающий на ней, поэтому включаем его,
		// иначе триггеры секции потерялись бы вовсе.
		const parentClause = o.table === undefined ? 'AND t.tgparentid = 0' : ''
		const rows = await queryRows(
			db,
			`SELECT n.nspname AS schema_name, t.tgname AS name, c.relname AS table_name,
			        t.tgtype AS tgtype, t.tgenabled AS tgenabled
			 FROM pg_trigger t
			 JOIN pg_class c ON c.oid = t.tgrelid
			 JOIN pg_namespace n ON n.oid = c.relnamespace
			 WHERE NOT t.tgisinternal ${parentClause} ${schemaClause} ${tableClause}`,
			params,
			o,
		)
		if (!rows.ok) return rows

		const out: TriggerInfo[] = []
		for (const r of rows.result) {
			const tg = Number(r.tgtype)
			const timing = (tg & 2) !== 0 ? ('before' as const) : (tg & 64) !== 0 ? ('instead_of' as const) : ('after' as const)
			const events: Array<'insert' | 'update' | 'delete' | 'truncate'> = []
			if ((tg & 4) !== 0) events.push('insert')
			if ((tg & 16) !== 0) events.push('update')
			if ((tg & 8) !== 0) events.push('delete')
			if ((tg & 32) !== 0) events.push('truncate')
			out.push({
				schema: S(r, 'schema_name'),
				name: String(r.name),
				table: String(r.table_name),
				tableSchema: S(r, 'schema_name'),
				column: null,
				timing,
				events,
				enabled: String(r.tgenabled) !== 'D',
			})
		}
		return { ok: true, result: out }
	},

	async listSequences(db, o) {
		const schemaClause = o.schema !== undefined ? 'AND n.nspname::text = :schema' : `AND ${NON_SYSTEM}`
		// GENERATED AS IDENTITY создаёт последовательность с внутренней зависимостью
		// (pg_depend deptype='i') от identity-столбца: отдельный CREATE SEQUENCE с тем же
		// именем падает. Исключаем такие; serial (deptype='a') остаётся — его воссоздание
		// отдельным CREATE SEQUENCE легально.
		const rows = await queryRows(
			db,
			`SELECT n.nspname AS schema_name, c.relname AS name
			 FROM pg_class c
			 JOIN pg_namespace n ON n.oid = c.relnamespace
			 WHERE c.relkind = 'S' ${schemaClause}
			   AND NOT EXISTS (
			     SELECT 1 FROM pg_depend d
			     WHERE d.classid = 'pg_class'::regclass AND d.objid = c.oid AND d.deptype = 'i'
			   )`,
			o.schema !== undefined ? [p('schema', o.schema)] : [],
			o,
		)
		if (!rows.ok) return rows
		const out: SequenceRef[] = []
		for (const r of rows.result) out.push({ schema: S(r, 'schema_name'), name: String(r.name) })
		return { ok: true, result: out }
	},

	async getDdl(db, o) {
		let sql: string
		const params: TDbParam[] = [p('name', o.name)]
		if (o.schema !== undefined) params.push(p('schema', o.schema))
		const schemaClause = o.schema !== undefined ? 'AND n.nspname::text = :schema' : `AND ${NON_SYSTEM}`

		switch (o.objectType) {
			case 'view':
				sql = `SELECT n.nspname AS schema_name, c.relname AS name, pg_get_viewdef(c.oid, true) AS definition
				       FROM pg_class c
				       JOIN pg_namespace n ON n.oid = c.relnamespace
				       WHERE c.relkind IN ('v','m') AND c.relname::text = :name ${schemaClause}`
				break
			case 'procedure':
			case 'function': {
				const kindClause = o.objectType === 'procedure' ? "p.prokind = 'p'" : "p.prokind IN ('f','w')"
				sql = `SELECT n.nspname AS schema_name, p.proname AS name, pg_get_functiondef(p.oid) AS definition
				       FROM pg_proc p
				       JOIN pg_namespace n ON n.oid = p.pronamespace
				       WHERE ${kindClause} AND p.proname::text = :name ${schemaClause}`
				break
			}
			case 'trigger': {
				const tableClause = o.table !== undefined ? 'AND c.relname::text = :table' : ''
				// Клоны триггеров на секциях (tgparentid <> 0) без фильтра table исключаем,
				// как в listTriggers, иначе выгрузка получила бы конфликтующий CREATE TRIGGER.
				const parentClause = o.table === undefined ? 'AND t.tgparentid = 0' : ''
				if (o.table !== undefined) params.push(p('table', o.table))
				sql = `SELECT n.nspname AS schema_name, t.tgname AS name, c.relname AS table_name,
				              pg_get_triggerdef(t.oid) AS definition
				       FROM pg_trigger t
				       JOIN pg_class c ON c.oid = t.tgrelid
				       JOIN pg_namespace n ON n.oid = c.relnamespace
				       WHERE NOT t.tgisinternal AND t.tgname::text = :name ${schemaClause} ${tableClause} ${parentClause}`
				break
			}
		}

		const rows = await queryRows(db, sql, params, o)
		if (!rows.ok) return rows
		const out: DefinitionInfo[] = []
		for (const r of rows.result) {
			out.push({
				schema: S(r, 'schema_name'),
				name: String(r.name),
				table: S(r, 'table_name'),
				objectType: o.objectType,
				definition: S(r, 'definition'),
				definitionKind: o.objectType === 'view' ? 'body' : 'full',
			})
		}
		return { ok: true, result: out }
	},
}
