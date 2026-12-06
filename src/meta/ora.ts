import type { TDbError, TDbParam, TResult } from '../db/types'
import type { DbConnection } from '../db'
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

function oraLength(dataType: string, cat: string, charLen: number | null, dataLen: number | null, charUsed: string | null): number | null {
	if (LOB.has(dataType)) return null
	// BYTE-семантика (CHAR_USED='B'): длина в байтах, а не в символах — в многобайтовой
	// кодировке колонка вместит меньше символов, чем CHAR_LENGTH.
	if (cat === 'string') return charUsed === 'B' ? dataLen : (charLen ?? dataLen)
	if (cat === 'binary') return dataLen
	return null
}

// Бинарное сравнение идентификатора, независимое от NLS_COMP/NLS_SORT сессии: под
// LINGUISTIC/BINARY_CI оператор `=` сравнивает без учёта регистра, и «точный» поиск
// слил бы FOO и "Foo". NLSSORT с явным BINARY даёт побайтовое сравнение; резервные
// ветки тоже бинарно сравнивают результаты UPPER(x)/UPPER(:y) — без учёта регистра, но с учётом диакритики.
const bin = (col: string, bind: string): string => `NLSSORT(${col}, 'NLS_SORT=BINARY') = NLSSORT(${bind}, 'NLS_SORT=BINARY')`
// SQL-экранирование идентификатора Oracle: двойные кавычки с удвоением вложенных.
const qid = (id: string): string => `"${id.replace(/"/g, '""')}"`

// Собирает полный CREATE OR REPLACE из строк ALL_SOURCE (типы PROCEDURE/FUNCTION, только
// standalone): склеивает тело через \n (граница строк значима — без разделителя
// `PROCEDURE p IS` + `BEGIN` сливались бы в невалидный `ISBEGIN`) и квалифицирует имя в
// заголовке схемой владельца, иначе CREATE OR REPLACE создал бы рутину чужого владельца
// в текущей схеме вызывающего. Имя берём из каталога (канонический регистр), а остаток
// сигнатуры первой строки (IS/AS, аргументы, RETURN) сохраняем как есть. Если заголовок
// не удалось разобрать (или нет схемы) — возвращаем null, а не неквалифицированный DDL,
// который при выполнении создал бы объект в чужой схеме.
function oraRoutineDdl(schema: string | null, name: string, lines: string[]): string | null {
	const body = lines.join('\n')
	if (schema == null) return null
	const head = /^(PROCEDURE|FUNCTION)\s+("(?:[^"]|"")*"|[\p{L}][\p{L}\p{N}_$#]*)/iu.exec(body)
	if (!head) return null
	return `CREATE OR REPLACE ${head[1]} ${qid(schema)}.${qid(name)}${body.slice(head[0].length)}`
}

// ALL_TABLES содержит и служебные таблицы хранения: overflow-сегмент и mapping-таблицу
// индекс-организованной таблицы (IOT_TYPE IN ('IOT_OVERFLOW','IOT_MAPPING')), таблицу
// хранения вложенной коллекции (NESTED = 'YES') и вторичные таблицы доменного индекса
// (SECONDARY = 'Y', создаются ODCIIndexCreate). Сами индекс-организованные таблицы
// (IOT_TYPE = 'IOT') остаются.
const ORA_TABLE_FILTER = `(t.iot_type IS NULL OR t.iot_type NOT IN ('IOT_OVERFLOW','IOT_MAPPING')) AND (t.nested IS NULL OR t.nested = 'NO') AND (t.secondary IS NULL OR t.secondary = 'N')`

// ALL_TABLES.DROPPED не заполняется (NULL) для секционированных таблиц: фильтр
// `t.dropped = 'NO'` исключал бы их. Исключаем только явно DROPPED='YES', NULL сохраняем.
const ORA_DROPPED = `(t.dropped IS NULL OR t.dropped = 'NO')`

// Resolves a schema+table (or table-only) request to exactly ONE catalog object. An
// explicitly passed schema is resolved first (exact name, case-insensitive only when
// unambiguous), and both the exact and case-insensitive table searches are restricted to
// that owner: if schemas APP and "App" both exist and a table lives only in "App", a
// request for schema APP must not resolve the object to a different owner via a
// case-insensitive owner match. The result is the resolved head row
// (schema_name/object_name/object_type/obj_comment), so callers query columns/indexes/
// constraints by the exact (owner, object_name) pair. A missing object is NO_SUCH_TABLE,
// several distinct ones AMBIGUOUS_OBJECT.
async function resolveOraObject(db: DbConnection, o: MetaOpts & { schema: string | null; table: string }): Promise<TResult<Record<string, unknown>, TDbError>> {
	let owner: string | null = null
	if (o.schema != null) {
		const resolved = await resolveOraSchema(db, o, o.schema)
		if (!resolved.ok) return resolved
		owner = resolved.result
		if (owner === null) {
			const name = `${o.schema}.${o.table}`
			return { ok: false, error: { message: `no such object: ${name}`, kind: 'query', code: 'NO_SUCH_TABLE' } }
		}
	}
	const ownerPred = owner !== null ? bin('o.owner', ':owner') : ':owner IS NULL'
	const ownerParam = p('owner', owner)

	// Фильтр по владельцу (oracle_maintained='N') в ОБЕИХ ветках: иначе поиск без схемы
	// допускал бы служебных владельцев (ORACLE_MAINTAINED='Y'), которых явная ветка через
	// resolveOraSchema исключает, и describeTable мог бы вернуть пару schema+name, повторный
	// запрос по которой даёт NO_SUCH_TABLE.
	const headExact = await queryRows(
		db,
		`SELECT o.owner AS schema_name, o.object_name AS object_name, o.object_type AS object_type, c.comments AS obj_comment
		 FROM all_objects o
		 LEFT JOIN all_tab_comments c ON ${bin('c.owner', 'o.owner')} AND ${bin('c.table_name', 'o.object_name')}
		 WHERE ${ownerPred} AND ${bin('o.object_name', ':table_name')} AND o.object_type IN ('TABLE','VIEW')
		   AND NOT EXISTS (SELECT 1 FROM all_users u WHERE ${bin('u.username', 'o.owner')} AND u.oracle_maintained = 'Y')
		   AND NOT EXISTS (SELECT 1 FROM all_mviews m WHERE ${bin('m.owner', 'o.owner')} AND ${bin('m.container_name', 'o.object_name')})
		   AND NOT EXISTS (SELECT 1 FROM all_mview_logs ml WHERE ${bin('ml.log_owner', 'o.owner')} AND ${bin('ml.log_table', 'o.object_name')})
		   AND (o.object_type = 'VIEW' OR EXISTS (SELECT 1 FROM all_tables t WHERE ${bin('t.owner', 'o.owner')} AND ${bin('t.table_name', 'o.object_name')} AND ${ORA_DROPPED} AND ${ORA_TABLE_FILTER}))`,
		[ownerParam, p('table_name', o.table)],
		o,
	)
	if (!headExact.ok) return headExact
	let head = headExact
	if (head.result.length === 0) {
		const ciRows = await queryRows(
			db,
			`SELECT o.owner AS schema_name, o.object_name AS object_name, o.object_type AS object_type, c.comments AS obj_comment
			 FROM all_objects o
			 LEFT JOIN all_tab_comments c ON ${bin('c.owner', 'o.owner')} AND ${bin('c.table_name', 'o.object_name')}
			 WHERE ${ownerPred} AND ${bin('UPPER(o.object_name)', 'UPPER(:table_name)')} AND o.object_type IN ('TABLE','VIEW')
		   AND NOT EXISTS (SELECT 1 FROM all_users u WHERE ${bin('u.username', 'o.owner')} AND u.oracle_maintained = 'Y')
		   AND NOT EXISTS (SELECT 1 FROM all_mviews m WHERE ${bin('m.owner', 'o.owner')} AND ${bin('m.container_name', 'o.object_name')})
		   AND NOT EXISTS (SELECT 1 FROM all_mview_logs ml WHERE ${bin('ml.log_owner', 'o.owner')} AND ${bin('ml.log_table', 'o.object_name')})
		   AND (o.object_type = 'VIEW' OR EXISTS (SELECT 1 FROM all_tables t WHERE ${bin('t.owner', 'o.owner')} AND ${bin('t.table_name', 'o.object_name')} AND ${ORA_DROPPED} AND ${ORA_TABLE_FILTER}))`,
			[ownerParam, p('table_name', o.table)],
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
		// Совпали объекты с одним именем: если все они принадлежат одному владельцу
		// (APP.FOO vs APP."Foo"), уточнение схемы не поможет — различает их только точное
		// написание имени. Совет в сообщении строим по этому признаку.
		const owners = new Set<string>()
		for (const r of head.result) {
			const s = S(r, 'schema_name')
			if (s != null) owners.add(s)
		}
		const hint = owners.size <= 1 ? 'pass the exact spelling of the object name' : 'pass the exact schema and object name'
		return {
			ok: false,
			error: {
				message: `ambiguous object: ${o.schema ? `${o.schema}.${o.table}` : o.table} matches ${distinct.size} distinct objects (${[...distinct.values()].join(', ')}); ${hint}`,
				kind: 'query',
				code: 'AMBIGUOUS_OBJECT',
			},
		}
	}
	return { ok: true, result: head.result[0]! }
}

// Resolves a schema-only filter to ONE canonical owner name: the exact passed name first
// (quoted identifiers keep their case), a case-insensitive fallback only when the exact
// match is empty AND unambiguous. Callers then compare the owner with `=` (no UPPER()),
// so `APP` and `"App"` no longer merge when an exact name was passed. `null` means the
// schema does not exist — list methods answer with an empty result, matching mssql/pg.
async function resolveOraSchema(db: DbConnection, o: MetaOpts, schema: string): Promise<TResult<string | null, TDbError>> {
	const exact = await queryRows(
		db,
		`SELECT username AS name FROM all_users WHERE ${bin('username', ':schema')} AND oracle_maintained = 'N'`,
		[p('schema', schema)],
		o,
	)
	if (!exact.ok) return exact
	if (exact.result.length > 0) return { ok: true, result: S(exact.result[0]!, 'name') }
	const ciRows = await queryRows(
		db,
		`SELECT username AS name FROM all_users WHERE ${bin('UPPER(username)', 'UPPER(:schema)')} AND oracle_maintained = 'N'`,
		[p('schema', schema)],
		o,
	)
	if (!ciRows.ok) return ciRows
	const names = new Set(ciRows.result.map((r) => S(r, 'name')!))
	if (names.size === 0) return { ok: true, result: null }
	if (names.size > 1) {
		return {
			ok: false,
			error: {
				message: `ambiguous schema: ${schema} matches ${names.size} users (${[...names].join(', ')}); pass the exact name`,
				kind: 'query',
				code: 'AMBIGUOUS_OBJECT',
			},
		}
	}
	return { ok: true, result: [...names][0]! }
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
		let schemaClause = ''
		const params: TDbParam[] = []
		if (o.schema !== undefined) {
			const owner = await resolveOraSchema(db, o, o.schema)
			if (!owner.ok) return owner
			if (owner.result === null) return { ok: true, result: [] }
			schemaClause = `AND ${bin('t.owner', ':schema')}`
			params.push(p('schema', owner.result))
		}
		const rows = await queryRows(
			db,
			`SELECT t.owner AS schema_name, t.table_name AS name, c.comments AS obj_comment
			 FROM all_tables t
			 JOIN all_users u ON ${bin('u.username', 't.owner')} AND u.oracle_maintained = 'N'
			 LEFT JOIN all_tab_comments c ON ${bin('c.owner', 't.owner')} AND ${bin('c.table_name', 't.table_name')}
			 WHERE 1=1 ${schemaClause}
			   AND ${ORA_DROPPED}
			   AND ${ORA_TABLE_FILTER}
			   AND NOT EXISTS (SELECT 1 FROM all_mviews m WHERE ${bin('m.owner', 't.owner')} AND ${bin('m.container_name', 't.table_name')})
			   AND NOT EXISTS (SELECT 1 FROM all_mview_logs ml WHERE ${bin('ml.log_owner', 't.owner')} AND ${bin('ml.log_table', 't.table_name')})`,
			params,
			o,
		)
		if (!rows.ok) return rows
		const out: TableRef[] = []
		for (const r of rows.result) out.push({ schema: S(r, 'schema_name'), name: S(r, 'name')!, comment: S(r, 'obj_comment') })
		return { ok: true, result: out }
	},

	async listViews(db, o) {
		let schemaClause = ''
		const params: TDbParam[] = []
		if (o.schema !== undefined) {
			const owner = await resolveOraSchema(db, o, o.schema)
			if (!owner.ok) return owner
			if (owner.result === null) return { ok: true, result: [] }
			schemaClause = `AND ${bin('v.owner', ':schema')}`
			params.push(p('schema', owner.result))
		}
		const rows = await queryRows(
			db,
			`SELECT v.owner AS schema_name, v.view_name AS name, c.comments AS obj_comment
			 FROM all_views v
			 JOIN all_users u ON ${bin('u.username', 'v.owner')} AND u.oracle_maintained = 'N'
			 LEFT JOIN all_tab_comments c ON ${bin('c.owner', 'v.owner')} AND ${bin('c.table_name', 'v.view_name')}
			 WHERE 1=1 ${schemaClause}`,
			params,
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
				        c.data_type AS data_type, c.data_type_owner AS data_type_owner, c.data_type_mod AS data_type_mod, c.char_length AS char_len, c.char_used AS char_used, c.data_length AS data_length,
				        c.data_precision AS num_precision, c.data_scale AS num_scale,
				        c.nullable AS nullable, c.data_default AS default_value, c.virtual_column AS virtual_column,
				        c.identity_column AS identity_column,
				        cc.comments AS obj_comment
				 FROM all_tab_cols c
				 LEFT JOIN all_col_comments cc
				   ON ${bin('cc.owner', 'c.owner')} AND ${bin('cc.table_name', 'c.table_name')} AND ${bin('cc.column_name', 'c.column_name')}
				 WHERE ${bin('c.owner', ':schema')} AND ${bin('c.table_name', ':table_name')}
				   AND c.user_generated = 'YES'
				 ORDER BY c.column_id NULLS LAST, c.internal_column_id`,
				[p('schema', owner), p('table_name', objectName)],
				o,
			),
			queryRows(
				db,
				`SELECT col.column_name AS name
				 FROM all_constraints con
				 JOIN all_cons_columns col ON ${bin('col.owner', 'con.owner')} AND ${bin('col.constraint_name', 'con.constraint_name')}
				 WHERE ${bin('con.owner', ':schema')} AND ${bin('con.table_name', ':table_name')} AND con.constraint_type = 'P'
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

		// COLUMN_ID у невидимой колонки Oracle равен NULL: для видимых позиция берётся из
		// column_id, невидимым (их порядок задаёт internal_column_id в ORDER BY) присваиваем
		// последовательные позиции после последней видимой — иначе все они получили бы
		// position 0, дублировались и не отражали порядок результата.
		let nextPos = 0
		for (const r of cols.result) {
			const pos = N(r, 'position')
			if (pos != null && pos > nextPos) nextPos = pos
		}
		const columns: ColumnInfo[] = cols.result.map((r) => {
			const rawType = S(r, 'data_type') ?? ''
			const typeOwner = S(r, 'data_type_owner')
			// Пользовательский тип (DATA_TYPE_OWNER не NULL): квалифицируем владельца и имя
			// отдельным SQL-экранированием, чтобы "A.B"."C" и "A"."B.C" не сливались в один
			// A.B.C. Встроенный тип — в нижнем регистре; классификация ниже опирается на него.
			// Исключение: встроенный XMLTYPE принадлежит схеме SYS, но это не пользовательский
			// тип — точная пара SYS+XMLTYPE остаётся встроенной (xmltype), иначе dataType стал
			// бы "SYS"."XMLTYPE" и LOB/классификатор не узнали бы встроенный тип. Регистр важен:
			// встроенные имена всегда в верхнем регистре, поэтому "Sys"."XmlType" (пользовательский
			// тип) остаётся квалифицированным.
			const builtinXml = typeOwner === 'SYS' && rawType === 'XMLTYPE'
			const qualified = builtinXml ? rawType.toLowerCase() : typeOwner != null ? (typeOwner ? `${qid(typeOwner)}.${qid(rawType)}` : qid(rawType)) : rawType.toLowerCase()
			// Колонка REF хранит имя объектного типа в DATA_TYPE, а признак ссылки — отдельно
			// в DATA_TYPE_MOD ('REF'). Без префикса REF-колонка получила бы тот же dataType,
			// что и колонка, хранящая объект напрямую, поэтому добавляем REF перед именем типа.
			const dataType = S(r, 'data_type_mod')?.trim().toUpperCase() === 'REF' ? `REF ${qualified}` : qualified
			const scale = N(r, 'num_scale')
			const cat = typeCategory('ora', dataType, scale)
			const charUsed = S(r, 'char_used')
			const colPos = N(r, 'position')
			return {
				position: colPos ?? ++nextPos,
				name: S(r, 'name')!,
				dataType,
				typeCategory: cat,
				length: oraLength(dataType, cat, N(r, 'char_len'), N(r, 'data_length'), charUsed),
				charUsed: charUsed === 'B' || charUsed === 'C' ? charUsed : undefined,
				// precision/scale — только для встроенных NUMBER/FLOAT (DATA_TYPE_OWNER NULL),
				// независимо от категории: NUMBER(5,0) → integer сохраняет 5/0; FLOAT(p) — двоичную
				// точность p. Пользовательские типы и TIMESTAMP — null (Oracle заполняет DATA_SCALE
				// нулём и у нечисловых, TIMESTAMP хранит там дробные секунды).
				precision: typeOwner == null && (rawType === 'NUMBER' || rawType === 'FLOAT') ? N(r, 'num_precision') : null,
				scale: typeOwner == null && rawType === 'NUMBER' ? scale : null,
				nullable: S(r, 'nullable')!.toUpperCase() === 'Y',
				// DATA_DEFAULT хранит и выражение виртуальной колонки, и вызов NEXTVAL внутренней
				// последовательности identity-колонки (ISEQ$$_… для GENERATED AS IDENTITY) — ни то,
				// ни другое нельзя выдавать за DEFAULT. Для виртуальных и identity-колонок
				// defaultValue = null: перенос NEXTVAL привязал бы новую таблицу к последовательности
				// исходной, а воспроизвести identity-колонку из него нельзя. Хвост выражения не
				// обрезаем: если DEFAULT оканчивается однострочным комментарием «-- …»,
				// завершающий перевод строки обязан сохраниться, иначе следующий токен DDL
				// попадёт в комментарий.
				defaultValue:
					S(r, 'virtual_column')?.toUpperCase() === 'YES' || S(r, 'identity_column')?.toUpperCase() === 'YES'
						? null
						: S(r, 'default_value') ?? null,
				isPrimaryKey: pkNames.includes(S(r, 'name')!),
				comment: S(r, 'obj_comment'),
			}
		})

		const desc: TableDescription = {
			// Возвращаем точную пару из каталога: запрос app.foo мог прочитать APP.FOO,
			// и ответ должен нести фактическое написание, а не входное; поиск без схемы
			// отдаёт уже известного владельца, а не null.
			schema: owner,
			name: objectName!,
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
		if (o.table !== undefined) {
			// Точная пара (owner, table_name) на каждой стороне FK: resolveOraObject даёт
			// один объект (exact → CI-однозначный), поэтому `"Foo"` не сливается с `FOO`,
			// а поиск без схемы не смешивает одноимённые таблицы разных владельцев.
			const obj = await resolveOraObject(db, { signal: o.signal, schema: o.schema ?? null, table: o.table })
			if (!obj.ok) return obj
			const owner = S(obj.result, 'schema_name')!
			const tableName = S(obj.result, 'object_name')!
			filters.push(
				`((${bin('con.owner', ':owner')} AND ${bin('con.table_name', ':table_name')}) OR (${bin('rcon.owner', ':owner')} AND ${bin('rcon.table_name', ':table_name')}))`,
			)
			params.push(p('owner', owner), p('table_name', tableName))
		} else if (o.schema !== undefined) {
			const owner = await resolveOraSchema(db, o, o.schema)
			if (!owner.ok) return owner
			if (owner.result === null) return { ok: true, result: [] }
			filters.push(`(${bin('con.owner', ':owner')} OR ${bin('con.r_owner', ':owner')})`)
			params.push(p('owner', owner.result))
		}
		const where = filters.length > 0 ? `AND ${filters.join(' AND ')}` : ''

		const [meta, cols] = await Promise.all([
			queryRows(
				db,
				`SELECT con.constraint_name AS name, con.owner AS schema_name, con.table_name AS table_name,
				        con.r_owner AS referenced_schema, rcon.table_name AS referenced_table,
				        con.delete_rule AS on_delete
				 FROM all_constraints con
				 JOIN all_users u ON ${bin('u.username', 'con.owner')} AND u.oracle_maintained = 'N'
				 LEFT JOIN all_constraints rcon ON ${bin('rcon.owner', 'con.r_owner')} AND ${bin('rcon.constraint_name', 'con.r_constraint_name')}
				 WHERE con.constraint_type = 'R' ${where}`,
				params,
				o,
			),
			queryRows(
				db,
				`SELECT con.constraint_name AS name, con.owner AS schema_name, con.table_name AS table_name,
				        cc.column_name AS column_name, rcc.column_name AS referenced_column
				 FROM all_constraints con
				 JOIN all_users u ON ${bin('u.username', 'con.owner')} AND u.oracle_maintained = 'N'
				 LEFT JOIN all_constraints rcon ON ${bin('rcon.owner', 'con.r_owner')} AND ${bin('rcon.constraint_name', 'con.r_constraint_name')}
				 JOIN all_cons_columns cc ON ${bin('cc.owner', 'con.owner')} AND ${bin('cc.constraint_name', 'con.constraint_name')}
				 LEFT JOIN all_cons_columns rcc
				   ON ${bin('rcc.owner', 'con.r_owner')} AND ${bin('rcc.constraint_name', 'con.r_constraint_name')} AND rcc.position = cc.position
				 WHERE con.constraint_type = 'R' ${where}
				 ORDER BY con.constraint_name, cc.position`,
				params,
				o,
			),
		])
		if (!meta.ok) return meta
		if (!cols.ok) return cols

		// referencedColumns допускает null: LEFT JOIN по родительским колонкам сохраняет
		// каждую дочернюю позицию даже без парной родительской, а полноту проверяем ниже
		// явной ошибкой неполных метаданных.
		const colMap = new Map<string, { columns: string[]; referencedColumns: Array<string | null> }>()
		for (const r of cols.result) {
			const key = gkey(S(r, 'schema_name'), S(r, 'table_name'), S(r, 'name'))
			let e = colMap.get(key)
			if (!e) {
				e = { columns: [], referencedColumns: [] }
				colMap.set(key, e)
			}
			e.columns.push(S(r, 'column_name')!)
			e.referencedColumns.push(S(r, 'referenced_column'))
		}

		// FK с недоступным родительским ограничением (SELECT только на дочерней таблице)
		// не отбрасываем молча: полная цель ссылки обязательна в результате, поэтому
		// возвращаем явную ошибку неполных метаданных вместо частичной записи. LEFT JOIN по
		// родительским колонкам сохраняет каждую дочернюю позицию, но если парная
		// родительская колонка недоступна, referenced column остаётся NULL — это та же
		// неполнота метаданных, и её тоже нельзя молча проглотить.
		for (const r of meta.result) {
			const fkSchema = S(r, 'schema_name')
			const fkName = S(r, 'name')
			if (S(r, 'referenced_table') == null) {
				return {
					ok: false,
					error: {
						message: `incomplete foreign-key metadata: ${fkSchema}.${fkName} references a parent constraint in ${S(r, 'referenced_schema') ?? '?'} that is not visible (missing privileges on the referenced table)`,
						kind: 'query',
					},
				}
			}
			const fkCols = colMap.get(gkey(fkSchema, S(r, 'table_name'), fkName))
			// Видимое ограничение обязано иметь хотя бы одну строку в colMap: внешний ключ не
			// может быть пустым, и отсутствие колонок означает неполноту метаданных, а не
			// валидный FK с пустым списком.
			if (!fkCols) {
				return {
					ok: false,
					error: {
						message: `incomplete foreign-key metadata: ${fkSchema}.${fkName} has no visible column mapping (missing privileges on the referencing or referenced table)`,
						kind: 'query',
					},
				}
			}
			if (fkCols.referencedColumns.some((rc) => rc == null)) {
				return {
					ok: false,
					error: {
						message: `incomplete foreign-key metadata: ${fkSchema}.${fkName} references a parent constraint whose columns are not fully visible (missing privileges on the referenced table)`,
						kind: 'query',
					},
				}
			}
		}

		const out: ForeignKey[] = []
		for (const r of meta.result) {
			const name = S(r, 'name')!
			const key = gkey(S(r, 'schema_name'), S(r, 'table_name'), name)
			const c = colMap.get(key)!
			out.push({
				name,
				schema: S(r, 'schema_name'),
				table: S(r, 'table_name')!,
				columns: c.columns,
				referencedSchema: S(r, 'referenced_schema'),
				referencedTable: S(r, 'referenced_table')!,
				// Полнота проверена выше: null-ов в referencedColumns после LEFT JOIN не остаётся.
				referencedColumns: c.referencedColumns as string[],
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
		const [rows, pkIdx, cols] = await Promise.all([
			// LOB-индексы (INDEX_TYPE='LOB') — служебные индексы хранения LOB-колонок, а не
			// пользовательские индексы: исключаем их из выборки.
			queryRows(
				db,
				`SELECT i.owner AS owner, i.index_name AS name, i.uniqueness AS uniqueness,
			        ic.column_name AS column_name, ic.descend AS descend, ie.column_position AS expr_position, ie.column_expression AS column_expression,
			        ic.table_owner AS col_table_owner, ic.table_name AS col_table_name
			 FROM all_indexes i
			 JOIN all_ind_columns ic ON ${bin('ic.index_owner', 'i.owner')} AND ${bin('ic.index_name', 'i.index_name')}
			 LEFT JOIN all_ind_expressions ie
			   ON ${bin('ie.index_owner', 'i.owner')} AND ${bin('ie.index_name', 'i.index_name')} AND ie.column_position = ic.column_position
			 WHERE ${bin('i.table_owner', ':owner')} AND ${bin('i.table_name', ':table_name')} AND i.table_type = 'TABLE'
			   AND i.index_type <> 'LOB'
			 ORDER BY i.index_name, ic.column_position`,
				[p('owner', owner), p('table_name', tableName)],
				o,
			),
			queryRows(
				db,
				`SELECT c.index_owner AS owner, c.index_name AS index_name FROM all_constraints c
				 WHERE ${bin('c.owner', ':owner')} AND ${bin('c.table_name', ':table_name')}
				   AND c.constraint_type = 'P' AND c.index_name IS NOT NULL`,
				[p('owner', owner), p('table_name', tableName)],
				o,
			),
			queryRows(
				db,
				`SELECT col.column_name AS name
				 FROM all_tab_columns col
				 WHERE ${bin('col.owner', ':owner')} AND ${bin('col.table_name', ':table_name')}`,
				[p('owner', owner), p('table_name', tableName)],
				o,
			),
		])
		if (!rows.ok) return rows
		if (!pkIdx.ok) return pkIdx
		if (!cols.ok) return cols
		// Реальные колонки индексируемой таблицы: простой кавычечный идентификатор
		// нисходящего ключа проверяется против них, а не против ALL_IND_COLUMNS, где
		// соответствующая строка может указывать на служебную колонку SYS_NC…$.
		const tableColumns = new Set<string>()
		for (const c of cols.result) {
			const n = S(c, 'name')
			if (n != null) tableColumns.add(n)
		}

		// Индекс и PK сопоставляются по владельцу индекса: у индекса это i.owner, у
		// ограничения — c.index_owner (а не c.owner/владелец таблицы). Индекс, обслуживающий
		// PK, может лежать в другой схеме, и имя индекса уникально только внутри владельца.
		// Ключ — сериализованный кортеж: quoted identifier может содержать '|'.
		const pkIndexes = new Set(pkIdx.result.map((r) => gkey(S(r, 'owner'), S(r, 'index_name'))))
		const map = new Map<string, IndexInfo>()
		for (const r of rows.result) {
			const name = S(r, 'name')!
			const indexOwner = S(r, 'owner')
			const key = gkey(indexOwner, name)
			let idx = map.get(key)
			if (!idx) {
				idx = {
					// Индекс в Oracle может жить в схеме, отличной от схемы своей таблицы
					// (i.owner может отличаться от i.table_owner), а отдельного поля схемы в
					// IndexInfo нет; голое имя сделало бы одноимённые индексы из разных схем
					// неразличимыми, конкатенация owner.name вдобавок теряет границы quoted
					// identifiers ("A.B"."C" и "A"."B.C" слились бы в A.B.C и могли совпасть с
					// голым именем, содержащим точку). Поэтому имя возвращаем единообразно
					// квалифицированным, экранируя каждый компонент отдельно (qid): "A.B"."C"
					// и "A"."B.C" различимы.
					name: indexOwner != null ? `${qid(indexOwner)}.${qid(name)}` : qid(name),
					unique: S(r, 'uniqueness')!.toUpperCase() === 'UNIQUE',
					primary: pkIndexes.has(key),
					columns: [],
				}
				map.set(key, idx)
			}
			// Ключ функционального индекса — выражение (ALL_IND_EXPRESSIONS), а не колонка:
			// имя системной колонки не выдаём за колонку таблицы. Нисходящий ключ Oracle
			// кодирует как SYS_OP_DESCEND("col") — но в некоторых версиях/случаях каталог
			// возвращает вместо обёртки простой кавычечный идентификатор "col". Обе формы
			// по-прежнему обозначают колонку таблицы, поэтому имя восстанавливаем (а не
			// теряем как непрозрачное выражение); и простая, и обёрнутая форма засчитываются
			// только при реальном DESC и точном совпадении с реальной колонкой таблицы (не с
			// именем из ALL_IND_COLUMNS, которое для такого ключа указывает на SYS_NC…$).
			// Если колонку нельзя однозначно восстановить — name: null.
			const expr = S(r, 'column_expression')
			const exprTrim = expr?.trim() ?? ''
			const columnName = S(r, 'column_name')
			const isDesc = S(r, 'descend')!.toUpperCase() === 'DESC'
			const desc = /^SYS_OP_DESCEND\("([^"]+)"\)$/i.exec(exprTrim)
			const plainName = /^"([^"]+)"$/.exec(exprTrim)?.[1]
			const descColumn =
				(isDesc && desc?.[1] !== undefined && tableColumns.has(desc[1]) ? desc[1] : undefined) ??
				(isDesc && plainName !== undefined && tableColumns.has(plainName) ? plainName : undefined)
			// У bitmap join index ALL_IND_COLUMNS указывает на колонку присоединённой таблицы:
			// владелец/таблица колонки отличаются от индексируемой таблицы, и плоский список
			// локальных колонок IndexInfo не может её представить — name: null, как у выражения.
			const colTableOwner = S(r, 'col_table_owner')
			const colTableName = S(r, 'col_table_name')
			const foreignColumn =
				colTableOwner != null && colTableName != null && (colTableOwner !== owner || colTableName !== tableName)
			if ((N(r, 'expr_position') != null && descColumn === undefined) || foreignColumn) {
				idx.columns.push({ name: null, descending: isDesc })
			} else {
				idx.columns.push({ name: descColumn ?? columnName, descending: isDesc })
			}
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
				 JOIN all_cons_columns col ON ${bin('col.owner', 'con.owner')} AND ${bin('col.constraint_name', 'con.constraint_name')}
				 WHERE ${bin('con.owner', ':owner')} AND ${bin('con.table_name', ':table_name')} AND con.constraint_type IN ('P','U')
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
					c = { name, type, columns: [], expression: null, schema: owner }
					map.set(key, c)
				}
				c.columns.push(S(r, 'column_name')!)
			}
			out.push(...map.values())
		}

		if (want === undefined || want === 'check') {
			const rows = await queryRows(
				db,
				`SELECT con.constraint_name AS name, con.search_condition AS expression, col.column_name AS column_name
				 FROM all_constraints con
				 LEFT JOIN all_cons_columns col ON ${bin('col.owner', 'con.owner')} AND ${bin('col.constraint_name', 'con.constraint_name')}
				 WHERE ${bin('con.owner', ':owner')} AND ${bin('con.table_name', ':table_name')} AND con.constraint_type = 'C'
				 ORDER BY con.constraint_name, col.position`,
				[p('owner', owner), p('table_name', tableName)],
				o,
			)
			if (!rows.ok) return rows
			// CHECK-ограничение группируется по имени: зависимые колонки берём из
			// all_cons_columns; пустой columns остаётся, только когда каталог не указал колонок.
			const map = new Map<string, ConstraintInfo>()
			for (const r of rows.result) {
				const name = S(r, 'name')!
				let c = map.get(name)
				if (!c) {
					c = { name, type: 'check', columns: [], expression: S(r, 'expression'), schema: owner }
					map.set(name, c)
				}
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
				? "AND o.object_type = 'PROCEDURE'"
				: o.kind === 'function'
					? "AND o.object_type = 'FUNCTION'"
					: "AND o.object_type IN ('PROCEDURE','FUNCTION')"
		let schemaClause = ''
		const params: TDbParam[] = []
		if (o.schema !== undefined) {
			const owner = await resolveOraSchema(db, o, o.schema)
			if (!owner.ok) return owner
			if (owner.result === null) return { ok: true, result: [] }
			schemaClause = `AND ${bin('o.owner', ':schema')}`
			params.push(p('schema', owner.result))
		}
		const rows = await queryRows(
			db,
			`SELECT o.owner AS schema_name, o.object_name AS name, o.object_type AS object_type
			 FROM all_objects o
			 JOIN all_users u ON ${bin('u.username', 'o.owner')} AND u.oracle_maintained = 'N'
			 WHERE 1=1 ${kindClause} ${schemaClause}`,
			params,
			o,
		)
		if (!rows.ok) return rows
		const out: RoutineRef[] = []
		for (const r of rows.result) {
			out.push({
				schema: S(r, 'schema_name'),
				name: S(r, 'name')!,
				kind: S(r, 'object_type')! === 'PROCEDURE' ? 'procedure' : 'function',
				// standalone-рутины Oracle не перегружаются (перегрузка возможна только
				// внутри пакетов) — сигнатура не нужна. Запрос выбирает только самостоятельные
				// PROCEDURE/FUNCTION из all_objects (объекты PACKAGE/PACKAGE BODY там есть,
				// но подпрограммы внутри пакетов он не перечисляет).
				argTypes: null,
			})
		}
		return { ok: true, result: out }
	},

	async listTriggers(db, o) {
		// A trigger lives in the schema of its owner, but belongs to the table it fires
		// on. When filtering by a table the schema is the TABLE's owner (t.table_owner);
		// only a schema-only filter matches the trigger's own owner (t.owner).
		const filters: string[] = []
		const params: TDbParam[] = []
		if (o.table !== undefined) {
			const obj = await resolveOraObject(db, { signal: o.signal, schema: o.schema ?? null, table: o.table })
			if (!obj.ok) return obj
			filters.push(`${bin('t.table_owner', ':owner')} AND ${bin('t.table_name', ':table_name')}`)
			params.push(p('owner', S(obj.result, 'schema_name')!), p('table_name', S(obj.result, 'object_name')!))
		} else if (o.schema !== undefined) {
			const owner = await resolveOraSchema(db, o, o.schema)
			if (!owner.ok) return owner
			if (owner.result === null) return { ok: true, result: [] }
			filters.push(`${bin('t.owner', ':owner')}`)
			params.push(p('owner', owner.result))
		}
		const where = filters.length > 0 ? `AND ${filters.join(' AND ')}` : ''

		const rows = await queryRows(
			db,
			`SELECT t.owner AS schema_name, t.trigger_name AS name, t.table_name AS table_name, t.table_owner AS table_schema,
			        t.trigger_type AS trigger_type, t.status AS status, t.triggering_event AS triggering_event, t.column_name AS column_name
			 FROM all_triggers t
			 JOIN all_users u ON ${bin('u.username', 't.owner')} AND u.oracle_maintained = 'N'
			 WHERE 1=1 AND t.table_name IS NOT NULL ${where}`,
			params,
			o,
		)
		if (!rows.ok) return rows

		const out: TriggerInfo[] = []
		for (const r of rows.result) {
			const tt = S(r, 'trigger_type')!.toUpperCase()
			// COMPOUND-триггер не сводится к одной фазе (у него могут быть и BEFORE-, и
			// AFTER-секции) — отдаём отдельное значение, а не подменяем его 'after'.
			const timing =
				tt === 'COMPOUND'
					? ('compound' as const)
					: tt.startsWith('BEFORE')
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
				tableSchema: S(r, 'table_schema'),
				column: S(r, 'column_name'),
				timing,
				events,
				enabled: S(r, 'status')!.toUpperCase() === 'ENABLED',
			})
		}
		return { ok: true, result: out }
	},

	async listSequences(db, o) {
		let schemaClause = ''
		const params: TDbParam[] = []
		if (o.schema !== undefined) {
			const owner = await resolveOraSchema(db, o, o.schema)
			if (!owner.ok) return owner
			if (owner.result === null) return { ok: true, result: [] }
			schemaClause = `AND ${bin('s.sequence_owner', ':schema')}`
			params.push(p('schema', owner.result))
		}
		const rows = await queryRows(
			db,
			`SELECT s.sequence_owner AS schema_name, s.sequence_name AS name
		 FROM all_sequences s
		 JOIN all_users u ON ${bin('u.username', 's.sequence_owner')} AND u.oracle_maintained = 'N'
		 WHERE 1=1 ${schemaClause}
		   AND NOT EXISTS (
		     -- Identity-колонка (GENERATED AS IDENTITY) обслуживается внутренней
		     -- последовательностью, которая видна в all_sequences, но не является
		     -- самостоятельным объектом: её воссоздание отдельным CREATE SEQUENCE падает.
		     -- Исключаем по СВЯЗИ с каталогом identity-колонок (sequence_name), а не по
		     -- префиксу имени — тот скрыл бы пользовательскую последовательность.
		     SELECT 1 FROM all_tab_identity_cols tic
		     WHERE ${bin('tic.owner', 's.sequence_owner')} AND ${bin('tic.sequence_name', 's.sequence_name')}
		   )`,
			params,
			o,
		)
		if (!rows.ok) return rows
		const out: SequenceRef[] = []
		for (const r of rows.result) out.push({ schema: S(r, 'schema_name'), name: S(r, 'name')! })
		return { ok: true, result: out }
	},

	async getDdl(db, o) {
		const out: DefinitionInfo[] = []
		switch (o.objectType) {
			case 'view': {
				// Точное имя + resolveOraSchema, как в listViews/listRoutines: UPPER()
				// слил бы APP.FOO и APP."Foo".
				const params: TDbParam[] = [p('name', o.name)]
				let schemaClause = ''
				if (o.schema !== undefined) {
					const owner = await resolveOraSchema(db, o, o.schema)
					if (!owner.ok) return owner
					if (owner.result === null) return { ok: true, result: [] }
					schemaClause = `AND ${bin('v.owner', ':schema')}`
					params.push(p('schema', owner.result))
				}
				const rows = await queryRows(
					db,
					`SELECT v.owner AS schema_name, v.view_name AS name, v.text AS definition
					 FROM all_views v
					 WHERE ${bin('v.view_name', ':name')} ${schemaClause}`,
					params,
					o,
				)
				if (!rows.ok) return rows
				for (const r of rows.result) {
					out.push({
						schema: S(r, 'schema_name'),
						name: S(r, 'name')!,
						table: null,
						objectType: 'view',
						definition: S(r, 'definition'),
						definitionKind: 'body',
					})
				}
				break
			}
			case 'procedure':
			case 'function': {
				const type = o.objectType === 'procedure' ? 'PROCEDURE' : 'FUNCTION'
				const params: TDbParam[] = [p('name', o.name)]
				let schemaClause = ''
				if (o.schema !== undefined) {
					const owner = await resolveOraSchema(db, o, o.schema)
					if (!owner.ok) return owner
					if (owner.result === null) return { ok: true, result: [] }
					schemaClause = `AND ${bin('s.owner', ':schema')}`
					params.push(p('schema', owner.result))
				}
				const rows = await queryRows(
					db,
					`SELECT s.owner AS schema_name, s.name AS name, s.text AS text, s.line AS line
					 FROM all_source s
					 WHERE ${bin('s.name', ':name')} AND s.type = :src_type ${schemaClause}
					 ORDER BY s.line`,
					[...params, p('src_type', type)],
					o,
				)
				if (!rows.ok) return rows
				const byName = new Map<string, { schema: string | null; name: string; lines: string[] }>()
				for (const r of rows.result) {
					const schema = S(r, 'schema_name')
					const name = S(r, 'name')!
					const key = `${schema}\u0000${name}`
					let e = byName.get(key)
					if (!e) {
						e = { schema, name, lines: [] }
						byName.set(key, e)
					}
					e.lines.push(S(r, 'text')!)
				}
				for (const e of byName.values()) {
					out.push({
						schema: e.schema,
						name: e.name,
						table: null,
						objectType: o.objectType,
						definition: oraRoutineDdl(e.schema, e.name, e.lines),
						definitionKind: 'full',
					})
				}
				break
			}
			case 'trigger': {
				// Как listTriggers: при фильтре по таблице схема — владелец ТАБЛИЦЫ
				// (t.table_owner), без таблицы — владелец триггера (t.owner).
				const params: TDbParam[] = [p('name', o.name)]
				let filters = ''
				if (o.table !== undefined) {
					const obj = await resolveOraObject(db, { signal: o.signal, schema: o.schema ?? null, table: o.table })
					if (!obj.ok) return obj
					filters = `AND ${bin('t.table_owner', ':owner')} AND ${bin('t.table_name', ':table_name')}`
					params.push(p('owner', S(obj.result, 'schema_name')!), p('table_name', S(obj.result, 'object_name')!))
				} else if (o.schema !== undefined) {
					const owner = await resolveOraSchema(db, o, o.schema)
					if (!owner.ok) return owner
					if (owner.result === null) return { ok: true, result: [] }
					filters = `AND ${bin('t.owner', ':schema')}`
					params.push(p('schema', owner.result))
				}
				const rows = await queryRows(
					db,
					`SELECT t.owner AS schema_name, t.trigger_name AS name, t.table_name AS table_name,
					        t.trigger_body AS definition
					 FROM all_triggers t
					 WHERE ${bin('t.trigger_name', ':name')} ${filters}`,
					params,
					o,
				)
				if (!rows.ok) return rows
				for (const r of rows.result) {
					out.push({
						schema: S(r, 'schema_name'),
						name: S(r, 'name')!,
						table: S(r, 'table_name'),
						objectType: 'trigger',
						definition: S(r, 'definition'),
						definitionKind: 'body',
					})
				}
				break
			}
		}
		return { ok: true, result: out }
	},
}
