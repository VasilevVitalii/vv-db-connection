import type { TDbError, TDbParam, TResult } from '../db/types'
import type { DbConnection } from '../db'
import type {
	CatalogAdapter,
	ColumnInfo,
	ConstraintInfo,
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
import { queryRows, typeCategory } from './common'

const p = (name: string, value: unknown): TDbParam => ({ name, value })
// oracledb возвращает имена колонок в верхнем регистре — поиск ключа без учёта регистра.
const ci = (r: Record<string, unknown>, k: string): unknown => r[k] ?? r[k.toUpperCase()] ?? r[k.toLowerCase()]
const S = (r: Record<string, unknown>, k: string): string | null => {
	const v = ci(r, k)
	return v == null ? null : String(v)
}
const N = (r: Record<string, unknown>, k: string): number | null => {
	const v = ci(r, k)
	return v == null ? null : Number(v)
}

// Групповой ключ из нескольких идентификаторов: сериализованный кортеж не смешивает
// объекты, чьи quoted identifiers содержат '.' или '|'.
const gkey = (...parts: Array<string | null>): string => JSON.stringify(parts)

const LOB = new Set(['clob', 'nclob', 'blob', 'bfile', 'long', 'long raw', 'xmltype'])

function refAction(rule: string | null): ReferentialAction {
	const r = (rule ?? '').trim().toUpperCase()
	if (r === 'CASCADE') return 'CASCADE'
	if (r === 'SET NULL') return 'SET NULL'
	return 'NO ACTION'
}

function oraLength(dataType: string, cat: string, charLen: number | null, dataLen: number | null): number | null {
	if (LOB.has(dataType)) return null
	if (cat === 'string') return charLen ?? dataLen
	if (cat === 'binary') return dataLen
	return null
}

// Resolves a schema+table (or table-only) request to exactly ONE catalog object: the
// exact passed name components first, a case-insensitive fallback only when the exact
// match is empty (quoted identifiers keep their case). The result is the resolved head
// row (schema_name/object_name/object_type/obj_comment), so callers query columns/indexes/
// constraints by the exact (owner, object_name) pair instead of a UPPER() match that could
// leak a sibling differing only in case, or mix owners when schema is null. A missing
// object is NO_SUCH_TABLE, several distinct ones AMBIGUOUS_OBJECT.
async function resolveOraObject(db: DbConnection, o: MetaOpts & { schema: string | null; table: string }): Promise<TResult<Record<string, unknown>, TDbError>> {
	const headExact = await queryRows(
		db,
		`SELECT o.owner AS schema_name, o.object_name AS object_name, o.object_type AS object_type, c.comments AS obj_comment
		 FROM all_objects o
		 LEFT JOIN all_tab_comments c ON c.owner = o.owner AND c.table_name = o.object_name
		 WHERE (o.owner = :schema OR :schema IS NULL) AND o.object_name = :table_name AND o.object_type IN ('TABLE','VIEW')`,
		[p('schema', o.schema ?? null), p('table_name', o.table)],
		o,
	)
	if (!headExact.ok) return headExact
	let head = headExact
	if (head.result.length === 0) {
		const ciRows = await queryRows(
			db,
			`SELECT o.owner AS schema_name, o.object_name AS object_name, o.object_type AS object_type, c.comments AS obj_comment
			 FROM all_objects o
			 LEFT JOIN all_tab_comments c ON c.owner = o.owner AND c.table_name = o.object_name
			 WHERE (UPPER(o.owner) = UPPER(:schema) OR :schema IS NULL) AND UPPER(o.object_name) = UPPER(:table_name) AND o.object_type IN ('TABLE','VIEW')`,
			[p('schema', o.schema ?? null), p('table_name', o.table)],
			o,
		)
		if (!ciRows.ok) return ciRows
		head = ciRows
	}
	// Пустой head — объекта в каталоге нет: { ok: true } с пустым columns молча
	// проглотил бы опечатку в имени.
	if (head.result.length === 0) {
		const name = o.schema ? `${o.schema}.${o.table}` : o.table
		return { ok: false, error: { message: `no such object: ${name}`, kind: 'query', code: 'NO_SUCH_TABLE' } }
	}
	// Неоднозначность — по точной паре (owner, object_name), а не по верхнему регистру
	// владельца: quoted identifiers с разным регистром у одного владельца — разные объекты.
	const distinct = new Map<string, string>()
	for (const r of head.result) {
		const schema = S(r, 'schema_name') ?? ''
		const obj = S(r, 'object_name') ?? ''
		distinct.set(gkey(schema, obj), schema ? `${schema}.${obj}` : obj)
	}
	if (distinct.size > 1) {
		return {
			ok: false,
			error: {
				message: `ambiguous object: ${o.table} matches ${distinct.size} distinct objects (${[...distinct.values()].join(', ')}); pass an explicit schema`,
				kind: 'query',
				code: 'AMBIGUOUS_OBJECT',
			},
		}
	}
	return { ok: true, result: head.result[0]! }
}

export const oraCatalog: CatalogAdapter = {
	async listSchemas(db, o) {
		const rows = await queryRows(
			db,
			`SELECT username AS name FROM all_users WHERE oracle_maintained = 'N' ORDER BY username`,
			[],
			o,
		)
		if (!rows.ok) return rows
		return { ok: true, result: rows.result.map((r) => S(r, 'name')!) }
	},

	async listTables(db, o) {
		const schemaClause = o.schema !== undefined ? 'AND UPPER(t.owner) = UPPER(:schema)' : ''
		const rows = await queryRows(
			db,
			`SELECT t.owner AS schema_name, t.table_name AS name, c.comments AS obj_comment
			 FROM all_tables t
			 JOIN all_users u ON u.username = t.owner AND u.oracle_maintained = 'N'
			 LEFT JOIN all_tab_comments c ON c.owner = t.owner AND c.table_name = t.table_name
			 WHERE 1=1 ${schemaClause}
			   AND t.dropped = 'NO'
			   AND NOT EXISTS (SELECT 1 FROM all_mviews m WHERE m.owner = t.owner AND m.mview_name = t.table_name)`,
			o.schema !== undefined ? [p('schema', o.schema)] : [],
			o,
		)
		if (!rows.ok) return rows
		const out: TableRef[] = []
		for (const r of rows.result) out.push({ schema: S(r, 'schema_name'), name: S(r, 'name')!, comment: S(r, 'obj_comment') })
		return { ok: true, result: out }
	},

	async listViews(db, o) {
		const schemaClause = o.schema !== undefined ? 'AND UPPER(v.owner) = UPPER(:schema)' : ''
		const rows = await queryRows(
			db,
			`SELECT v.owner AS schema_name, v.view_name AS name, c.comments AS obj_comment
			 FROM all_views v
			 JOIN all_users u ON u.username = v.owner AND u.oracle_maintained = 'N'
			 LEFT JOIN all_tab_comments c ON c.owner = v.owner AND c.table_name = v.view_name
			 WHERE 1=1 ${schemaClause}`,
			o.schema !== undefined ? [p('schema', o.schema)] : [],
			o,
		)
		if (!rows.ok) return rows
		const out: TableRef[] = []
		for (const r of rows.result) out.push({ schema: S(r, 'schema_name'), name: S(r, 'name')!, comment: S(r, 'obj_comment') })
		return { ok: true, result: out }
	},

	async describeTable(db, o) {
		// resolveOraObject resolves the name to ONE catalog object (exact name components
		// first, case-insensitive only when empty; NO_SUCH_TABLE/AMBIGUOUS_OBJECT otherwise)
		// and hands back its owner/object_name/object_type/comment, so columns and PK are
		// read from that one object instead of every UPPER() match.
		const head = await resolveOraObject(db, o)
		if (!head.ok) return head
		const owner = S(head.result, 'schema_name')
		const objectName = S(head.result, 'object_name')
		const [cols, pk] = await Promise.all([
			queryRows(
				db,
				`SELECT c.column_id AS position, c.column_name AS name,
				        c.data_type AS data_type, c.char_length AS char_len, c.data_length AS data_length,
				        c.data_precision AS num_precision, c.data_scale AS num_scale,
				        c.nullable AS nullable, c.data_default AS default_value,
				        cc.comments AS obj_comment
				 FROM all_tab_columns c
				 LEFT JOIN all_col_comments cc
				   ON cc.owner = c.owner AND cc.table_name = c.table_name AND cc.column_name = c.column_name
				 WHERE c.owner = :schema AND c.table_name = :table_name
				 ORDER BY c.column_id`,
				[p('schema', owner), p('table_name', objectName)],
				o,
			),
			queryRows(
				db,
				`SELECT col.column_name AS name
				 FROM all_constraints con
				 JOIN all_cons_columns col ON col.owner = con.owner AND col.constraint_name = con.constraint_name
				 WHERE con.owner = :schema AND con.table_name = :table_name AND con.constraint_type = 'P'
				 ORDER BY col.position`,
				[p('schema', owner), p('table_name', objectName)],
				o,
			),
		])
		if (!cols.ok) return cols
		if (!pk.ok) return pk

		const objectType: 'table' | 'view' = S(head.result, 'object_type') === 'VIEW' ? 'view' : 'table'
		const comment = S(head.result, 'obj_comment')
		const pkNames = pk.result.map((r) => S(r, 'name')!)

		const columns: ColumnInfo[] = cols.result.map((r) => {
			const dataType = (S(r, 'data_type') ?? '').toLowerCase()
			const scale = N(r, 'num_scale')
			const cat = typeCategory('ora', dataType, scale)
			return {
				position: N(r, 'position') ?? 0,
				name: S(r, 'name')!,
				dataType,
				typeCategory: cat,
				length: oraLength(dataType, cat, N(r, 'char_len'), N(r, 'data_length')),
				precision: cat === 'decimal' ? N(r, 'num_precision') : null,
				scale: cat === 'decimal' ? scale : null,
				nullable: S(r, 'nullable')!.toUpperCase() === 'Y',
				defaultValue: S(r, 'default_value')?.trimEnd() ?? null,
				isPrimaryKey: pkNames.includes(S(r, 'name')!),
				comment: S(r, 'obj_comment'),
			}
		})

		const desc: TableDescription = {
			// Oracle без schema читает всех владельцев — дефолтной схемы нет, поэтому
			// `null` возвращается честно (в отличие от mssql/pg с 'dbo'/'public').
			schema: o.schema,
			name: o.table,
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
			filters.push(
				'((UPPER(con.owner) = UPPER(:schema) AND UPPER(con.table_name) = UPPER(:table_name)) OR (UPPER(rcon.owner) = UPPER(:schema) AND UPPER(rcon.table_name) = UPPER(:table_name)))',
			)
			params.push(p('schema', o.schema), p('table_name', o.table))
		} else if (o.schema !== undefined) {
			filters.push('(UPPER(con.owner) = UPPER(:schema) OR UPPER(rcon.owner) = UPPER(:schema))')
			params.push(p('schema', o.schema))
		} else if (o.table !== undefined) {
			filters.push('(UPPER(con.table_name) = UPPER(:table_name) OR UPPER(rcon.table_name) = UPPER(:table_name))')
			params.push(p('table_name', o.table))
		}
		const where = filters.length > 0 ? `AND ${filters.join(' AND ')}` : ''

		const [meta, cols] = await Promise.all([
			queryRows(
				db,
				`SELECT con.constraint_name AS name, con.owner AS schema_name, con.table_name AS table_name,
				        rcon.owner AS referenced_schema, rcon.table_name AS referenced_table,
				        con.delete_rule AS on_delete
				 FROM all_constraints con
				 JOIN all_users u ON u.username = con.owner AND u.oracle_maintained = 'N'
				 JOIN all_constraints rcon ON rcon.owner = con.r_owner AND rcon.constraint_name = con.r_constraint_name
				 WHERE con.constraint_type = 'R' ${where}`,
				params,
				o,
			),
			queryRows(
				db,
				`SELECT con.constraint_name AS name, con.owner AS schema_name, con.table_name AS table_name,
				        cc.column_name AS column_name, rcc.column_name AS referenced_column
				 FROM all_constraints con
				 JOIN all_users u ON u.username = con.owner AND u.oracle_maintained = 'N'
				 JOIN all_constraints rcon ON rcon.owner = con.r_owner AND rcon.constraint_name = con.r_constraint_name
				 JOIN all_cons_columns cc ON cc.owner = con.owner AND cc.constraint_name = con.constraint_name
				 JOIN all_cons_columns rcc
				   ON rcc.owner = con.r_owner AND rcc.constraint_name = con.r_constraint_name AND rcc.position = cc.position
				 WHERE con.constraint_type = 'R' ${where}
				 ORDER BY con.constraint_name, cc.position`,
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
			e.columns.push(S(r, 'column_name')!)
			e.referencedColumns.push(S(r, 'referenced_column')!)
		}

		const out: ForeignKey[] = []
		for (const r of meta.result) {
			const name = S(r, 'name')!
			const key = gkey(S(r, 'schema_name'), S(r, 'table_name'), name)
			const c = colMap.get(key) ?? { columns: [], referencedColumns: [] }
			out.push({
				name,
				schema: S(r, 'schema_name'),
				table: S(r, 'table_name')!,
				columns: c.columns,
				referencedSchema: S(r, 'referenced_schema'),
				referencedTable: S(r, 'referenced_table')!,
				referencedColumns: c.referencedColumns,
				onDelete: refAction(S(r, 'on_delete')),
				onUpdate: 'NO ACTION',
			})
		}
		return { ok: true, result: out }
	},

	async listIndexes(db, o) {
		// Resolve the table to ONE object and query by the exact (owner, table_name) pair:
		// a UPPER() match could leak a sibling that differs only in case, and with
		// schema:null could mix indexes of several owners into one answer.
		const obj = await resolveOraObject(db, o)
		if (!obj.ok) return obj
		const owner = S(obj.result, 'schema_name')
		const tableName = S(obj.result, 'object_name')
		const [rows, pkIdx] = await Promise.all([
			queryRows(
				db,
				`SELECT i.owner AS owner, i.index_name AS name, i.uniqueness AS uniqueness,
				        ic.column_name AS column_name, ic.descend AS descend
				 FROM all_indexes i
				 JOIN all_ind_columns ic ON ic.index_owner = i.owner AND ic.index_name = i.index_name
				 WHERE i.table_owner = :owner AND i.table_name = :table_name
				 ORDER BY i.index_name, ic.column_position`,
				[p('owner', owner), p('table_name', tableName)],
				o,
			),
			queryRows(
				db,
				`SELECT c.index_owner AS owner, c.index_name AS index_name FROM all_constraints c
				 WHERE c.owner = :owner AND c.table_name = :table_name
				   AND c.constraint_type = 'P' AND c.index_name IS NOT NULL`,
				[p('owner', owner), p('table_name', tableName)],
				o,
			),
		])
		if (!rows.ok) return rows
		if (!pkIdx.ok) return pkIdx

		// Индекс и PK сопоставляются по владельцу индекса: у индекса это i.owner, у
		// ограничения — c.index_owner (а не c.owner/владелец таблицы). Индекс, обслуживающий
		// PK, может лежать в другой схеме, и имя индекса уникально только внутри владельца.
		// Ключ — сериализованный кортеж: quoted identifier может содержать '|'.
		const pkIndexes = new Set(pkIdx.result.map((r) => gkey(S(r, 'owner'), S(r, 'index_name'))))
		const map = new Map<string, IndexInfo>()
		for (const r of rows.result) {
			const name = S(r, 'name')!
			const key = gkey(S(r, 'owner'), name)
			let idx = map.get(key)
			if (!idx) {
				idx = {
					name,
					unique: S(r, 'uniqueness')!.toUpperCase() === 'UNIQUE',
					primary: pkIndexes.has(key),
					columns: [],
				}
				map.set(key, idx)
			}
			idx.columns.push({ name: S(r, 'column_name'), descending: S(r, 'descend')!.toUpperCase() === 'DESC' })
		}
		return { ok: true, result: [...map.values()] }
	},

	async listConstraints(db, o) {
		const obj = await resolveOraObject(db, o)
		if (!obj.ok) return obj
		const owner = S(obj.result, 'schema_name')
		const tableName = S(obj.result, 'object_name')
		const out: ConstraintInfo[] = []
		const want = o.type

		if (want === undefined || want === 'primary_key' || want === 'unique') {
			const rows = await queryRows(
				db,
				`SELECT con.owner AS owner, con.constraint_name AS name, con.constraint_type AS type, col.column_name AS column_name
				 FROM all_constraints con
				 JOIN all_cons_columns col ON col.owner = con.owner AND col.constraint_name = con.constraint_name
				 WHERE con.owner = :owner AND con.table_name = :table_name AND con.constraint_type IN ('P','U')
				 ORDER BY con.owner, con.constraint_name, col.position`,
				[p('owner', owner), p('table_name', tableName)],
				o,
			)
			if (!rows.ok) return rows
			// Ограничение группируется по (owner, name): имя уникально только внутри схемы.
			const map = new Map<string, ConstraintInfo>()
			for (const r of rows.result) {
				const name = S(r, 'name')!
				const key = gkey(S(r, 'owner'), name)
				const type = S(r, 'type')! === 'P' ? ('primary_key' as const) : ('unique' as const)
				// P and U come back from the one query: a request for a single type must not leak the other.
				if (want !== undefined && want !== type) continue
				let c = map.get(key)
				if (!c) {
					c = { name, type, columns: [], expression: null }
					map.set(key, c)
				}
				c.columns.push(S(r, 'column_name')!)
			}
			out.push(...map.values())
		}

		if (want === undefined || want === 'check') {
			const rows = await queryRows(
				db,
				`SELECT con.constraint_name AS name, con.search_condition AS expression, con.generated AS generated
				 FROM all_constraints con
				 WHERE con.owner = :owner AND con.table_name = :table_name AND con.constraint_type = 'C'
				 ORDER BY con.constraint_name`,
				[p('owner', owner), p('table_name', tableName)],
				o,
			)
			if (!rows.ok) return rows
			for (const r of rows.result) {
				const expr = S(r, 'expression') ?? ''
				// Отбрасываем только автоматически сгенерированные Oracle NOT NULL-чеки;
				// пользовательский CHECK "COL IS NOT NULL" (generated = 'USER NAME') сохраняем.
				if (S(r, 'generated') === 'GENERATED NAME' && /^\s*"?[A-Z0-9_$#]+"?\s+IS\s+NOT\s+NULL\s*$/i.test(expr)) continue
				out.push({ name: S(r, 'name')!, type: 'check', columns: [], expression: S(r, 'expression') })
			}
		}

		return { ok: true, result: out }
	},

	async listRoutines(db, o) {
		const kindClause =
			o.kind === 'procedure'
				? "AND o.object_type = 'PROCEDURE'"
				: o.kind === 'function'
					? "AND o.object_type = 'FUNCTION'"
					: "AND o.object_type IN ('PROCEDURE','FUNCTION')"
		const schemaClause = o.schema !== undefined ? 'AND UPPER(o.owner) = UPPER(:schema)' : ''
		const rows = await queryRows(
			db,
			`SELECT o.owner AS schema_name, o.object_name AS name, o.object_type AS object_type
			 FROM all_objects o
			 JOIN all_users u ON u.username = o.owner AND u.oracle_maintained = 'N'
			 WHERE 1=1 ${kindClause} ${schemaClause}`,
			o.schema !== undefined ? [p('schema', o.schema)] : [],
			o,
		)
		if (!rows.ok) return rows
		const out: RoutineRef[] = []
		for (const r of rows.result) {
			out.push({
				schema: S(r, 'schema_name'),
				name: S(r, 'name')!,
				kind: S(r, 'object_type')! === 'PROCEDURE' ? 'procedure' : 'function',
			})
		}
		return { ok: true, result: out }
	},

	async listTriggers(db, o) {
		// A trigger lives in the schema of its owner, but belongs to the table it fires
		// on. When filtering by a schema+table pair the schema is the TABLE's owner
		// (t.table_owner); only a schema-only filter matches the trigger's own owner.
		const schemaClause =
			o.schema !== undefined
				? o.table !== undefined
					? 'AND UPPER(t.table_owner) = UPPER(:schema)'
					: 'AND UPPER(t.owner) = UPPER(:schema)'
				: ''
		const tableClause = o.table !== undefined ? 'AND UPPER(t.table_name) = UPPER(:table_name)' : ''
		const params: TDbParam[] = []
		if (o.schema !== undefined) params.push(p('schema', o.schema))
		if (o.table !== undefined) params.push(p('table_name', o.table))

		const rows = await queryRows(
			db,
			`SELECT t.owner AS schema_name, t.trigger_name AS name, t.table_name AS table_name,
			        t.trigger_type AS trigger_type, t.status AS status, t.triggering_event AS triggering_event
			 FROM all_triggers t
			 JOIN all_users u ON u.username = t.owner AND u.oracle_maintained = 'N'
			 WHERE 1=1 AND t.table_name IS NOT NULL ${schemaClause} ${tableClause}`,
			params,
			o,
		)
		if (!rows.ok) return rows

		const out: TriggerInfo[] = []
		for (const r of rows.result) {
			const tt = S(r, 'trigger_type')!.toUpperCase()
			const timing = tt.startsWith('BEFORE')
				? ('before' as const)
				: tt.startsWith('INSTEAD')
					? ('instead_of' as const)
					: ('after' as const)
			const events = S(r, 'triggering_event')!
				.split(' OR ')
				.map((e) => e.trim().toLowerCase())
				.filter((e): e is 'insert' | 'update' | 'delete' => e === 'insert' || e === 'update' || e === 'delete')
			out.push({
				schema: S(r, 'schema_name'),
				name: S(r, 'name')!,
				table: S(r, 'table_name')!,
				timing,
				events,
				enabled: S(r, 'status')!.toUpperCase() === 'ENABLED',
			})
		}
		return { ok: true, result: out }
	},

	async listSequences(db, o) {
		const schemaClause = o.schema !== undefined ? 'AND UPPER(s.sequence_owner) = UPPER(:schema)' : ''
		const rows = await queryRows(
			db,
			`SELECT s.sequence_owner AS schema_name, s.sequence_name AS name
			 FROM all_sequences s
			 JOIN all_users u ON u.username = s.sequence_owner AND u.oracle_maintained = 'N'
			 WHERE 1=1 ${schemaClause}`,
			o.schema !== undefined ? [p('schema', o.schema)] : [],
			o,
		)
		if (!rows.ok) return rows
		const out: SequenceRef[] = []
		for (const r of rows.result) out.push({ schema: S(r, 'schema_name'), name: S(r, 'name')! })
		return { ok: true, result: out }
	},
}
