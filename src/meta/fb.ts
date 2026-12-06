import type { TDbParam, TResult, TDbError } from '../db/types'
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
// Значения RDB$ — CHAR с пробелами справа; обрезаем.
// Драйвер Firebird возвращает имена колонок в верхнем регистре, поэтому поиск ключа — без учёта регистра.
const ci = (r: Record<string, unknown>, k: string): unknown => r[k] ?? r[k.toUpperCase()] ?? r[k.toLowerCase()]
const FS = (r: Record<string, unknown>, k: string): string | null => {
	const v = ci(r, k)
	return v == null ? null : toText(v)?.trim() ?? null
}

// RDB$DESCRIPTION — текстовый BLOB, а не CHAR с заполнением: комментарий возвращаем
// как сохранён (без .trim()), иначе теряются значимые пробелы и переводы строк.
// Обрезку FS() оставляем полям каталога с заполнением (CHAR) и rule-значениям.
const FBComment = (r: Record<string, unknown>, k: string): string | null => {
	const v = ci(r, k)
	return v == null ? null : toText(v) ?? null
}
// Идентификатор объекта каталога (таблица, колонка, ограничение, рутина, триггер,
// последовательность): NULL и пустая строка — аномальная строка, а не значение. Вернём
// null, чтобы вызывающий отбросил строку, вместо non-null assertion, который протащил бы
// null в поле, типизированное как string (TableRef.name и т.п.).
const FSN = (r: Record<string, unknown>, k: string): string | null => {
	const v = ci(r, k)
	if (v == null) return null
	const t = toText(v)
	if (t == null) return null
	// Справа срезаем только пробелы заполнения CHAR: ведущие пробелы quoted identifier
	// (" foo") значимы и не должны теряться при декодировании.
	const s = t.replace(/ +$/, '')
	return s === '' ? null : s
}
const N = (r: Record<string, unknown>, k: string): number | null => {
	const v = ci(r, k)
	return v == null || v === '' ? null : Number(v)
}

/** DEFAULT_SOURCE хранит префикс `DEFAULT ` — срезаем. DEFAULT распознаём как отдельный
 * SQL-токен (по границе слова), поэтому срезается и префикс, за которым сразу начинается
 * комментарий, а не только пробел; следующий за DEFAULT комментарий сохраняется. */
const stripDefault = (s: string | null): string | null => {
	if (!s) return s
	const m = /^DEFAULT\b/i.exec(s)
	if (!m) return s
	let i = m[0].length
	while (i < s.length && /\s/.test(s[i]!)) i++
	return i < s.length ? s.slice(i) : s
}

function toText(v: unknown): string | null {
	if (v == null) return null
	if (typeof v === 'string') return v
	if (v instanceof Uint8Array) return Buffer.from(v).toString('utf8')
	return String(v)
}

// RDB$DEFAULT_SOURCE — не CHAR с заполнением: читаем как сохранено, НЕ срезая хвост
// (FS().trim() потерял бы завершающий перевод строки после однострочного комментария, и
// при подстановке в DDL следующий токен попал бы в комментарий). stripDefault снимает
// только префикс `DEFAULT ` и пробелы перед выражением.
const DS = (r: Record<string, unknown>, k: string): string | null => {
	const v = ci(r, k)
	if (v == null) return null
	const t = toText(v)
	return t == null ? null : stripDefault(t)
}

// Длина строки по code point'ам, а не UTF-16 code unit'ам: суррогатная пара (символ вне
// BMP) — один code point. Firebird считает длину CHAR-имён по символам, поэтому `.length`
// разошёлся бы с каталогом и дал бы ложное «другой объект» для имён с такими символами.
const cplen = (s: string): number => [...s].length

// Идентификатор пакета/рутины кодируем по правилам quoted identifiers: компонент, не
// являющийся обычным (невыделенным) идентификатором Firebird — с точкой, пробелом,
// строчными буквами, вложенными кавычками и т.п. — заключаем в двойные кавычки и
// удваиваем внутренние кавычки, чтобы «A.B».C, A.«B.C» и самостоятельная «A.B.C» не
// склеивались в один A.B.C (коллизия при поиске по имени). Обычный идентификатор
// состоит из заглавной ASCII-буквы, за которой следуют заглавные буквы, цифры, _ и $;
// имя в нижнем регистре в каталоге означает quoted identifier, чей регистр надо
// сохранить кавычками (иначе оно сложилось бы в верхний регистр и потеряло смысл).
const PLAIN_IDENT = /^[A-Z][A-Z0-9_$]*$/
// Firebird reserved words (полный список Firebird 3.0, Appendix C): обычное на вид имя
// вроде SELECT или BOOLEAN удовлетворяет PLAIN_IDENT, но как идентификатор в SQL без
// кавычек не работает. Кавычим зарезервированное слово, чтобы рутина/пакет с таким именем
// пережили round-trip, а не вернулись голым ключевым словом, которое потребитель не сможет
// использовать.
const FB_RESERVED = new Set(
	('ADD ADMIN ALL ALTER AND ANY AS ASC AT AUTO AVG BEGIN BETWEEN BIGINT BIT_LENGTH BLOB BOOLEAN BOTH BY CASE CAST CHAR CHARACTER CHARACTER_LENGTH CHAR_LENGTH CHECK CLOSE COLLATE COLUMN COMMIT CONNECT CONSTRAINT CORR COUNT COVAR_POP COVAR_SAMP CREATE CROSS CURRENT CURRENT_CONNECTION CURRENT_DATE CURRENT_ROLE CURRENT_TIME CURRENT_TIMESTAMP CURRENT_TRANSACTION CURRENT_USER CURSOR DATABASE DATE DAY DEC DECIMAL DECLARE DEFAULT DELETE DELETING DESC DETERMINISTIC DISCONNECT DISTINCT DO DOMAIN DOUBLE DROP ELSE END ESCAPE EXCEPT EXECUTE EXISTS EXTERNAL EXTRACT FALSE FETCH FILTER FIRST FLOAT FOR FOREIGN FROM FULL FUNCTION GDSCODE GENERATED GLOBAL GRANT GROUP HAVING HOUR IF IN INDEX INNER INSENSITIVE INSERT INSERTING INT INTEGER INTO IS JOIN KEY LAST LEADING LEFT LIKE LONG LOWER MATCHING MAX MERGE MIN MINUTE MONTH NATIONAL NATURAL NCHAR NO NOT NULL NUMERIC OCTET_LENGTH OF OFFSET ON ONLY OPEN OR ORDER OUTER OVER PARAMETER PLAN POSITION POST_EVENT PRECISION PRIMARY PROCEDURE RDB$DB_KEY RDB$RECORD_VERSION REAL RECORD_VERSION RECREATE RECURSIVE REFERENCES REGR_AVGX REGR_AVGY REGR_COUNT REGR_INTERCEPT REGR_R2 REGR_SLOPE REGR_SXX REGR_SXY REGR_SYY RELEASE RETURN RETURNING RETURNING_VALUES RETURNS REVOKE RIGHT ROLLBACK ROW ROWS ROW_COUNT SAVEPOINT SCROLL SECOND SELECT SENSITIVE SET SIMILAR SMALLINT SOME SQLCODE SQLSTATE START STDDEV_POP STDDEV_SAMP SUM TABLE THEN TIME TIMESTAMP TO TRAILING TRIGGER TRIM TRUE UNION UNIQUE UNKNOWN UPDATE UPDATING UPPER USER USING VALUE VALUES VARCHAR VARIABLE VARYING VAR_POP VAR_SAMP VIEW WHEN WHERE WHILE WITH YEAR').split(' '),
)
const qident = (id: string): string => (PLAIN_IDENT.test(id) && !FB_RESERVED.has(id) ? id : `"${id.replace(/"/g, '""')}"`)

// Разбирает имя рутины формата listRoutines (pkg.routine, где компоненты кодируются
// qident: обычные имена как есть, иначе в двойных кавычках с удвоением внутренних) в
// канонические компоненты. Возвращает 1 компонент (standalone) или 2 (пакетная рутина);
// незакрытая кавычка — невалидное имя, возвращаем пустой массив (результат пуст).
function splitRoutineIdent(ident: string): string[] {
	const parts: string[] = []
	let cur = ''
	let quoted = false
	for (let i = 0; i < ident.length; i++) {
		const ch = ident[i]!
		if (quoted) {
			if (ch === '"') {
				if (ident[i + 1] === '"') { cur += '"'; i++ }
				else quoted = false
			} else cur += ch
		} else if (ch === '"') {
			quoted = true
		} else if (ch === '.') {
			parts.push(cur)
			cur = ''
		} else {
			cur += ch
		}
	}
	if (quoted) return []
	parts.push(cur)
	return parts
}

// Колонки строки каталога RDB$RELATIONS, нужные вызывающим: имя (для фильтра и результата)
// и признак представления. Комментарий (RDB$DESCRIPTION — текстовый BLOB) читается только
// для describeTable: остальным методам нужно лишь имя, и лишняя выборка BLOB зря грузит
// комментарии всех совпавших объектов (при поиске без учёта регистра — всех кандидатов).
const RELATION_COLS =
	`r.RDB$RELATION_NAME AS relation_name, CASE WHEN r.RDB$VIEW_BLR IS NOT NULL THEN 1 ELSE 0 END AS is_view`
const RELATION_COMMENT_COL = `, r.RDB$DESCRIPTION AS comment`

// Выбирает одну строку каталога RDB$RELATIONS по имени таблицы: сначала точное совпадение
// (quoted identifiers сохраняют регистр), затем без учёта регистра — только если оно
// однозначно. Возвращает строку (relation_name, is_view и, при includeComment, comment);
// пустой или неоднозначный результат — ошибка. Методы с фильтром `table` запрашивают
// метаданные по найденному имени, чтобы UPPER() не сливал объекты, различающиеся только
// регистром (как уже делает describeTable).
async function resolveRelationRow(
	db: DbConnection,
	o: MetaOpts,
	table: string,
	includeComment = false,
): Promise<TResult<Record<string, unknown>, TDbError>> {
	const cols = RELATION_COLS + (includeComment ? RELATION_COMMENT_COL : '')
	const exact = await queryRows(
		db,
		`SELECT ${cols} FROM RDB$RELATIONS r WHERE r.RDB$RELATION_NAME = :table`,
		[p('table', table)],
		o,
	)
	if (!exact.ok) return exact
	let head = exact.result
	// Firebird `=` игнорирует конечные пробелы CHAR: входное `FOO ` совпало бы с `FOO`.
	// Точное совпадение требует той же длины после среза заполнения, иначе это не тот
	// объект — падаем в регистронезависимый поиск ниже.
	if (head.length > 0) {
		const name = FSN(head[0]!, 'relation_name')
		if (name === null || cplen(name) !== cplen(table)) head = []
	}
	if (head.length === 0) {
		const ciRows = await queryRows(
			db,
			`SELECT ${cols} FROM RDB$RELATIONS r WHERE UPPER(r.RDB$RELATION_NAME) = UPPER(:table)`,
			[p('table', table)],
			o,
		)
		if (!ciRows.ok) return ciRows
		// Тот же фильтр длины, что и в точном совпадении: `=`/UPPER() не различают
		// конечные пробелы, поэтому отбрасываем строки, чьё имя без заполнения имеет
		// другую длину, чем входной аргумент.
		head = ciRows.result.filter((r) => {
			const name = FSN(r, 'relation_name')
			return name !== null && cplen(name) === cplen(table)
		})
	}
	// Пустой head — в каталоге нет такой таблицы/представления: молчаливый ответ проглотил
	// бы опечатку в имени.
	if (head.length === 0) {
		return { ok: false, error: { message: `no such object: ${table}`, kind: 'query', code: 'NO_SUCH_TABLE' } }
	}
	// Несколько записей, различающихся регистром, — однозначного объекта нет.
	if (head.length > 1) {
		return {
			ok: false,
			error: {
				message: `ambiguous object: ${table} matches ${head.length} relations; pass the exact name as stored (case-sensitive), without SQL quotes`,
				kind: 'query',
				code: 'AMBIGUOUS_OBJECT',
			},
		}
	}
	return { ok: true, result: head[0]! }
}

// Разрешает имя таблицы до одной записи каталога (см. resolveRelationRow) и возвращает
// найденное имя.
async function resolveRelationName(db: DbConnection, o: MetaOpts, table: string): Promise<TResult<string, TDbError>> {
	const row = await resolveRelationRow(db, o, table)
	if (!row.ok) return row
	const name = FSN(row.result, 'relation_name')
	if (name === null) return { ok: false, error: { message: `catalog row without relation name: ${table}`, kind: 'query', code: 'UNKNOWN' } }
	return { ok: true, result: name }
}

function fbDataType(fieldType: number | null, subType: number | null): string {
	switch (fieldType) {
		case 7:
		case 8:
		case 16:
			if (subType === 1) return 'numeric'
			if (subType === 2) return 'decimal'
			return fieldType === 7 ? 'smallint' : fieldType === 8 ? 'integer' : 'bigint'
		case 10:
			return 'float'
		case 27:
			// Dialect 1 stores NUMERIC/DECIMAL (precision 10-18) as DOUBLE PRECISION (type
			// 27) while the subtype still marks numeric/decimal; honour it like the integer
			// storage codes above instead of reporting the declared decimal column as
			// double precision.
			if (subType === 1) return 'numeric'
			if (subType === 2) return 'decimal'
			return 'double precision'
		case 14:
			return 'char'
		case 37:
			return 'varchar'
		case 12:
			return 'date'
		case 13:
			return 'time'
		case 35:
			return 'timestamp'
		case 23:
			return 'boolean'
		case 26:
			if (subType === 1) return 'numeric'
			if (subType === 2) return 'decimal'
			return 'int128'
		case 28:
			return 'time with time zone'
		case 29:
			return 'timestamp with time zone'
		case 24:
			return 'decfloat16'
		case 25:
			return 'decfloat34'
		case 261:
			// BLOB: subtype 0 — binary, 1 — text; пользовательские (ненулевые, отличные от 1)
			// подтипы сохраняем числом, чтобы не терять семантику; без значения — blob.
			if (subType === 1) return 'blob sub_type text'
			if (subType === 0) return 'blob sub_type binary'
			if (subType == null) return 'blob'
			return `blob sub_type ${subType}`
		default:
			return fieldType == null ? 'unknown' : `type_${fieldType}`
	}
}

/**
 * Декодирует RDB$TRIGGER_TYPE по битовой схеме Firebird 3.0+ (universal_triggers.txt):
 * бит 0 — BEFORE(0)/AFTER(1), далее три слота событий по 2 бита (1=INSERT, 2=UPDATE,
 * 3=DELETE); значение = битовое поле − 1. Кодирование зависит от порядка событий
 * в DDL (BEFORE UPDATE OR INSERT ≠ BEFORE INSERT OR UPDATE), поэтому таблица не
 * покрывает все комбинации — декодируем по формуле.
 *
 * Экспортируется для unit-тестов: значения 11 (BEFORE UPDATE OR INSERT) и 17
 * (BEFORE INSERT OR UPDATE) различаются порядком событий, хотя состав совпадает.
 */
export function fbTrigger(type: number): { timing: 'before' | 'after'; events: Array<'insert' | 'update' | 'delete'> } {
	const v = type + 1
	const timing: 'before' | 'after' = (v & 1) === 0 ? 'before' : 'after'
	const ev = (slot: number): 'insert' | 'update' | 'delete' | null =>
		slot === 1 ? 'insert' : slot === 2 ? 'update' : slot === 3 ? 'delete' : null
	const events = [
		...new Set(
			[ev((v >> 1) & 3), ev((v >> 3) & 3), ev((v >> 5) & 3)].filter(
				(x): x is 'insert' | 'update' | 'delete' => x !== null,
			),
		),
	]
	return { timing, events }
}

function refAction(rule: string | null): ReferentialAction {
	const r = (rule ?? '').trim().toUpperCase()
	if (r === 'CASCADE') return 'CASCADE'
	if (r === 'SET NULL') return 'SET NULL'
	if (r === 'SET DEFAULT') return 'SET DEFAULT'
	if (r === 'RESTRICT') return 'RESTRICT'
	return 'NO ACTION'
}

// CHECK-ограничение хранится в RDB$TRIGGER_SOURCE как `CHECK (<predicate>)`. Отдаём
// только предикат, сохраняя вложенные скобки, строковые литералы ('' — экранированная
// кавычка) и комментарии (-- до конца строки, /* ... */).
function checkPredicate(source: string): string {
	const s = source.trim()
	const m = /^check\b/i.exec(s)
	if (!m) return s
	// Между CHECK и '(' допустимы пробелы и SQL-комментарии (-- до конца строки,
	// /* ... */, в т.ч. вложенные) — пропускаем их тем же лексическим разбором, что и
	// внутри предиката, иначе CHECK /* пояснение */ (x > 0) вернул бы всю конструкцию.
	let i = m.index + m[0].length
	for (;;) {
		while (i < s.length && /\s/.test(s[i]!)) i++
		if (s[i] === '-' && s[i + 1] === '-') {
			while (i < s.length && s[i] !== '\n' && s[i] !== '\r') i++
			continue
		}
		if (s[i] === '/' && s[i + 1] === '*') {
			i += 2
			let cdepth = 1
			while (i < s.length && cdepth > 0) {
				if (s[i] === '/' && s[i + 1] === '*') { cdepth++; i += 2 }
				else if (s[i] === '*' && s[i + 1] === '/') { cdepth--; i += 2 }
				else i++
			}
			continue
		}
		break
	}
	if (s[i] !== '(') return s
	const open = i
	i = open + 1
	let depth = 1
	while (i < s.length && depth > 0) {
		const ch = s[i]!
		if (ch === "'") {
			i++
			while (i < s.length) {
				if (s[i] === "'") {
					if (s[i + 1] === "'") { i += 2; continue }
					i++
					break
				}
				i++
			}
		} else if (ch === '"') {
			// Идентификатор в двойных кавычках: скобки внутри не меняют depth, "" — экранированная кавычка.
			i++
			while (i < s.length) {
				if (s[i] === '"') {
					if (s[i + 1] === '"') { i += 2; continue }
					i++
					break
				}
				i++
			}
		} else if ((ch === 'q' || ch === 'Q') && s[i + 1] === "'") {
			// Альтернативная строка Firebird q'...': разделитель — один символ или парная скобка.
			const d = s[i + 2]
			const close = d === '{' ? '}' : d === '[' ? ']' : d === '(' ? ')' : d === '<' ? '>' : d
			i += 3
			while (i < s.length && !(s[i] === close && s[i + 1] === "'")) i++
			if (i < s.length) i += 2
		} else if (ch === '-' && s[i + 1] === '-') {
			while (i < s.length && s[i] !== '\n' && s[i] !== '\r') i++
		} else if (ch === '/' && s[i + 1] === '*') {
			// Firebird поддерживает вложенные блочные комментарии: считаем глубину и
			// возобновляем разбор скобок только после закрытия внешнего комментария,
			// иначе «)» после внутреннего «*/» оборвала бы CHECK досрочно.
			i += 2
			let cdepth = 1
			while (i < s.length && cdepth > 0) {
				if (s[i] === '/' && s[i + 1] === '*') {
					cdepth++
					i += 2
				} else if (s[i] === '*' && s[i + 1] === '/') {
					cdepth--
					i += 2
				} else {
					i++
				}
			}
		} else if (ch === '(') {
			depth++
			i++
		} else if (ch === ')') {
			depth--
			i++
		} else {
			i++
		}
	}
	if (depth !== 0) return s
	// Содержимое между скобками возвращаем как есть: .trim() срезал бы перевод строки,
	// завершающий однострочный комментарий в конце предиката (`x > 0 -- пояс\n`), и при
	// подстановке в новый CHECK (...) закрывающая скобка попала бы в комментарий.
	return s.slice(open + 1, i - 1)
}

export const fbCatalog: CatalogAdapter = {
	async listSchemas() {
		return { ok: true, result: [] as string[] } // у Firebird схем нет (раздел 4.1 ТЗ)
	},

	async listTables(db, o) {
		const rows = await queryRows(
			db,
			`SELECT r.RDB$RELATION_NAME AS name, r.RDB$DESCRIPTION AS comment
			 FROM RDB$RELATIONS r
			 WHERE r.RDB$VIEW_BLR IS NULL AND (r.RDB$SYSTEM_FLAG IS NULL OR r.RDB$SYSTEM_FLAG = 0)`,
			[],
			o,
		)
		if (!rows.ok) return rows
		const out: TableRef[] = []
		for (const r of rows.result) {
			const name = FSN(r, 'name')
			if (name === null) continue
			out.push({ schema: null, name, comment: FBComment(r, 'comment') })
		}
		return { ok: true, result: out }
	},

	async listViews(db, o) {
		const rows = await queryRows(
			db,
			`SELECT r.RDB$RELATION_NAME AS name, r.RDB$DESCRIPTION AS comment
			 FROM RDB$RELATIONS r
			 WHERE r.RDB$VIEW_BLR IS NOT NULL AND (r.RDB$SYSTEM_FLAG IS NULL OR r.RDB$SYSTEM_FLAG = 0)`,
			[],
			o,
		)
		if (!rows.ok) return rows
		const out: TableRef[] = []
		for (const r of rows.result) {
			const name = FSN(r, 'name')
			if (name === null) continue
			out.push({ schema: null, name, comment: FBComment(r, 'comment') })
		}
		return { ok: true, result: out }
	},

	async describeTable(db, o) {
		// Разрешаем имя до одной записи каталога (см. resolveRelationRow). Дочерние запросы
		// идут по точному имени из каталога, чтобы UPPER() не сливал объекты, различающиеся
		// только регистром; признак представления и комментарий читаем из выбранной строки
		// без повторного запроса.
		const head = await resolveRelationRow(db, o, o.table, true)
		if (!head.ok) return head
		const relName = FSN(head.result, 'relation_name')
		if (relName === null) {
			return { ok: false, error: { message: `catalog row without relation name: ${o.table}`, kind: 'query', code: 'UNKNOWN' } }
		}
		const [cols, pk, dims] = await Promise.all([
			queryRows(
				db,
				`SELECT rf.RDB$FIELD_POSITION AS field_position, rf.RDB$FIELD_NAME AS name,
				        f.RDB$FIELD_TYPE AS field_type, f.RDB$FIELD_SUB_TYPE AS field_sub_type,
				        f.RDB$CHARACTER_LENGTH AS char_len, f.RDB$CHARACTER_SET_ID AS charset_id,
				        f.RDB$FIELD_PRECISION AS field_precision,
				        f.RDB$FIELD_SCALE AS scale, f.RDB$DIMENSIONS AS dimensions,
				        COALESCE(rf.RDB$NULL_FLAG, f.RDB$NULL_FLAG) AS null_flag,
				        rf.RDB$DEFAULT_SOURCE AS column_default_source,
			        f.RDB$DEFAULT_SOURCE AS domain_default_source,
				        rf.RDB$DESCRIPTION AS comment
				 FROM RDB$RELATION_FIELDS rf
				 JOIN RDB$FIELDS f ON f.RDB$FIELD_NAME = rf.RDB$FIELD_SOURCE
				 WHERE rf.RDB$RELATION_NAME = :table
				 ORDER BY rf.RDB$FIELD_POSITION`,
				[p('table', relName)],
				o,
			),
			queryRows(
				db,
				`SELECT iseg.RDB$FIELD_NAME AS name
				 FROM RDB$RELATION_CONSTRAINTS rc
				 JOIN RDB$INDEX_SEGMENTS iseg ON iseg.RDB$INDEX_NAME = rc.RDB$INDEX_NAME
				 WHERE rc.RDB$RELATION_NAME = :table AND rc.RDB$CONSTRAINT_TYPE = 'PRIMARY KEY'
				 ORDER BY iseg.RDB$FIELD_POSITION`,
				[p('table', relName)],
				o,
			),
			queryRows(
				db,
				`SELECT rf.RDB$FIELD_NAME AS name, fd.RDB$DIMENSION AS dimension,
				        fd.RDB$LOWER_BOUND AS lower_bound, fd.RDB$UPPER_BOUND AS upper_bound
				 FROM RDB$FIELD_DIMENSIONS fd
				 JOIN RDB$RELATION_FIELDS rf ON rf.RDB$FIELD_SOURCE = fd.RDB$FIELD_NAME
				 WHERE rf.RDB$RELATION_NAME = :table
				 ORDER BY rf.RDB$FIELD_NAME, fd.RDB$DIMENSION`,
				[p('table', relName)],
				o,
			),
		])
		if (!cols.ok) return cols
		if (!pk.ok) return pk
		if (!dims.ok) return dims

		// Границы измерений массива по порядку (RDB$FIELD_DIMENSIONS): INTEGER[0:9] и
		// INTEGER[1:10] — разные допустимые индексы, и их нельзя терять до «integer[]».
		// Ключ — имя колонки (rf.RDB$FIELD_NAME); несколько колонок могут ссылаться на один
		// source-массив, и строки границ приходят для каждой такой колонки.
		const dimMap = new Map<string, Array<{ lower: number; upper: number }>>()
		for (const r of dims.result) {
			const name = FSN(r, 'name')
			const lower = N(r, 'lower_bound')
			const upper = N(r, 'upper_bound')
			if (name === null) continue
			let arr = dimMap.get(name)
			if (!arr) {
				arr = []
				dimMap.set(name, arr)
			}
			if (lower != null && upper != null) arr.push({ lower, upper })
		}

		const objectType: 'table' | 'view' = N(head.result, 'is_view') === 1 ? 'view' : 'table'
		const comment = FBComment(head.result, 'comment')
		const pkNames: string[] = []
		for (const r of pk.result) {
			const name = FSN(r, 'name')
			if (name !== null) pkNames.push(name)
		}

		const columns: ColumnInfo[] = []
		for (const r of cols.result) {
			const name = FSN(r, 'name')
			if (name === null) continue
			// Элементный тип: категорию, длину и precision/scale считаем от него, а не от
			// полного имени с суффиксом массива — иначе char[1:10] потерял бы длину элемента,
			// а typeCategory('fb', 'integer[]') не распознал бы integer.
			const elemType = fbDataType(N(r, 'field_type'), N(r, 'field_sub_type'))
			// RDB$CHARACTER_SET_ID = 1 — OCTETS: CHAR/VARCHAR хранят байты, а не текст, и
			// потребитель не отличит двоичный столбец от текстового по голому имени типа.
			// Отражаем OCTETS в объявленном типе и двоичной категории, сохраняя длину.
			const isChar = elemType === 'char' || elemType === 'varchar'
			const isOctets = isChar && N(r, 'charset_id') === 1
			const declaredElem = isOctets ? `${elemType} octets` : elemType
			// Массив Firebird: границы измерений из RDB$FIELD_DIMENSIONS (по порядку
			// измерений). Если каталог сообщает RDB$DIMENSIONS > 0, но строк границ нет,
			// откатываемся к суффиксу «[]» без границ.
			const bounds = dimMap.get(name) ?? []
			const dimsCount = N(r, 'dimensions') ?? 0
			// Границы отдаём только когда каталог дал строку для КАЖДОГО из RDB$DIMENSIONS
			// измерений; частичный список не выдаём за полное описание (тогда откат к «[]»).
			// Границы нескольких измерений — через запятую внутри ОДНОЙ пары скобок (Firebird
			// integer[1:3,0:9]), а не цепочкой отдельных пар integer[1:3][0:9].
			const fullBounds = bounds.length > 0 && bounds.length === dimsCount
			const dataType =
				fullBounds
					? `${declaredElem}[${bounds.map((b) => `${b.lower}:${b.upper}`).join(',')}]`
					: declaredElem + (dimsCount > 0 ? '[]'.repeat(dimsCount) : '')
			const cat = isOctets ? ('binary' as const) : typeCategory('fb', elemType)
			const fieldScale = N(r, 'scale')
			const nullFlag = N(r, 'null_flag')
			const colDefault = DS(r, 'column_default_source')
			// DEFAULT домена (f.RDB$DEFAULT_SOURCE) действует только для таблиц: колонка
			// представления не имеет DEFAULT, и подставлять доменный DEFAULT для view нельзя.
			const domDefault = objectType === 'view' ? null : DS(r, 'domain_default_source')
			// Firebird не хранит признак NOT NULL у колонок представления: RDB$NULL_FLAG у
			// строки view всегда NULL, и COALESCE с доменом протащил бы NOT NULL исходной
			// колонки на колонку представления — а внешний JOIN (LEFT/RIGHT/FULL) может
			// вернуть NULL для строки без совпадения. Выходные метаданные запроса к
			// представлению тоже сообщают nullable, поэтому колонки view всегда nullable.
			columns.push({
				position: (N(r, 'field_position') ?? 0) + 1,
				name,
				dataType,
				typeCategory: cat,
				length: isChar ? N(r, 'char_len') : null,
				precision: cat === 'decimal' ? N(r, 'field_precision') : null,
				scale: cat === 'decimal' && fieldScale != null ? -fieldScale : null,
				nullable: objectType === 'view' ? true : nullFlag === null || nullFlag === 0,
				defaultValue: colDefault ?? domDefault,
				isPrimaryKey: pkNames.includes(name),
				comment: FBComment(r, 'comment'),
			})
		}

		const desc: TableDescription = {
			schema: null,
			name: relName,
			objectType,
			comment,
			columns,
			primaryKey: pkNames,
		}
		return { ok: true, result: desc }
	},

	async listForeignKeys(db, o) {
		let resolved: string | undefined
		if (o.table !== undefined) {
			const r = await resolveRelationName(db, o, o.table)
			if (!r.ok) return r
			resolved = r.result
		}
		const tableClause =
			resolved !== undefined ? 'AND (rc.RDB$RELATION_NAME = :table OR ref.RDB$RELATION_NAME = :table)' : ''
		const params: TDbParam[] = resolved !== undefined ? [p('table', resolved)] : []

		const [meta, cols, refs] = await Promise.all([
			queryRows(
				db,
				`SELECT rc.RDB$CONSTRAINT_NAME AS name, rc.RDB$RELATION_NAME AS table_name,
				        ref.RDB$RELATION_NAME AS referenced_table,
				        refc.RDB$DELETE_RULE AS delete_rule, refc.RDB$UPDATE_RULE AS update_rule
				 FROM RDB$RELATION_CONSTRAINTS rc
				 JOIN RDB$REF_CONSTRAINTS refc ON refc.RDB$CONSTRAINT_NAME = rc.RDB$CONSTRAINT_NAME
				 JOIN RDB$RELATION_CONSTRAINTS ref ON ref.RDB$CONSTRAINT_NAME = refc.RDB$CONST_NAME_UQ
				 WHERE rc.RDB$CONSTRAINT_TYPE = 'FOREIGN KEY' ${tableClause}`,
				params,
				o,
			),
			queryRows(
				db,
				`SELECT rc.RDB$CONSTRAINT_NAME AS name, iseg.RDB$FIELD_NAME AS column_name
				 FROM RDB$RELATION_CONSTRAINTS rc
				 JOIN RDB$REF_CONSTRAINTS refc ON refc.RDB$CONSTRAINT_NAME = rc.RDB$CONSTRAINT_NAME
				 JOIN RDB$RELATION_CONSTRAINTS ref ON ref.RDB$CONSTRAINT_NAME = refc.RDB$CONST_NAME_UQ
				 JOIN RDB$INDEX_SEGMENTS iseg ON iseg.RDB$INDEX_NAME = rc.RDB$INDEX_NAME
				 WHERE rc.RDB$CONSTRAINT_TYPE = 'FOREIGN KEY' ${tableClause}
				 ORDER BY rc.RDB$CONSTRAINT_NAME, iseg.RDB$FIELD_POSITION`,
				params,
				o,
			),
			queryRows(
				db,
				`SELECT refc.RDB$CONSTRAINT_NAME AS name, iseg.RDB$FIELD_NAME AS referenced_column
				 FROM RDB$REF_CONSTRAINTS refc
				 JOIN RDB$RELATION_CONSTRAINTS rc ON rc.RDB$CONSTRAINT_NAME = refc.RDB$CONSTRAINT_NAME
				 JOIN RDB$RELATION_CONSTRAINTS ref ON ref.RDB$CONSTRAINT_NAME = refc.RDB$CONST_NAME_UQ
				 JOIN RDB$INDEX_SEGMENTS iseg ON iseg.RDB$INDEX_NAME = ref.RDB$INDEX_NAME
				 WHERE rc.RDB$CONSTRAINT_TYPE = 'FOREIGN KEY' ${tableClause}
				 ORDER BY refc.RDB$CONSTRAINT_NAME, iseg.RDB$FIELD_POSITION`,
				params,
				o,
			),
		])
		if (!meta.ok) return meta
		if (!cols.ok) return cols
		if (!refs.ok) return refs

		const colMap = new Map<string, { columns: string[]; referencedColumns: string[] }>()
		for (const r of cols.result) {
			const name = FSN(r, 'name')
			const col = FSN(r, 'column_name')
			if (name === null || col === null) continue
			let e = colMap.get(name)
			if (!e) {
				e = { columns: [], referencedColumns: [] }
				colMap.set(name, e)
			}
			e.columns.push(col)
		}
		for (const r of refs.result) {
			const name = FSN(r, 'name')
			const ref = FSN(r, 'referenced_column')
			if (name === null || ref === null) continue
			let e = colMap.get(name)
			if (!e) {
				e = { columns: [], referencedColumns: [] }
				colMap.set(name, e)
			}
			e.referencedColumns.push(ref)
		}

		const out: ForeignKey[] = []
		for (const r of meta.result) {
			const name = FSN(r, 'name')
			const table = FSN(r, 'table_name')
			const referencedTable = FSN(r, 'referenced_table')
			if (name === null || table === null || referencedTable === null) continue
			const c = colMap.get(name) ?? { columns: [], referencedColumns: [] }
			out.push({
				name,
				schema: null,
				table,
				columns: c.columns,
				referencedSchema: null,
				referencedTable,
				referencedColumns: c.referencedColumns,
				onDelete: refAction(FS(r, 'delete_rule')),
				onUpdate: refAction(FS(r, 'update_rule')),
			})
		}
		return { ok: true, result: out }
	},

	async listIndexes(db, o) {
		const name = await resolveRelationName(db, o, o.table)
		if (!name.ok) return name
		// Неактивные индексы (RDB$INDEX_INACTIVE=1) не выдаём за обычные: как mssql/pg,
		// контракт описывает только действующие индексы, поэтому фильтруем их в SQL.
		// Вычисляемые индексы (RDB$EXPRESSION_SOURCE не NULL) тоже исключаем: IndexInfo не
		// может нести выражение ключа (паритет vv-db-mcp/types.ts), а выдача их с пустым
		// columns выдала бы индекс без ключа за обычный.
		const [rows, pkIdx] = await Promise.all([
			queryRows(
				db,
				`SELECT idx.RDB$INDEX_NAME AS name, idx.RDB$UNIQUE_FLAG AS unique_flag,
				        idx.RDB$INDEX_TYPE AS index_type,
				        iseg.RDB$FIELD_NAME AS column_name
				 FROM RDB$INDICES idx
				 LEFT JOIN RDB$INDEX_SEGMENTS iseg ON iseg.RDB$INDEX_NAME = idx.RDB$INDEX_NAME
				 WHERE idx.RDB$RELATION_NAME = :table
				   AND (idx.RDB$INDEX_INACTIVE IS NULL OR idx.RDB$INDEX_INACTIVE = 0)
				   AND idx.RDB$EXPRESSION_SOURCE IS NULL
				 ORDER BY idx.RDB$INDEX_NAME, iseg.RDB$FIELD_POSITION`,
				[p('table', name.result)],
				o,
			),
			queryRows(
				db,
				`SELECT rc.RDB$INDEX_NAME AS index_name
				 FROM RDB$RELATION_CONSTRAINTS rc
				 WHERE rc.RDB$RELATION_NAME = :table AND rc.RDB$CONSTRAINT_TYPE = 'PRIMARY KEY'`,
				[p('table', name.result)],
				o,
			),
		])
		if (!rows.ok) return rows
		if (!pkIdx.ok) return pkIdx

		const pkIndexes = new Set<string>()
		for (const r of pkIdx.result) {
			const indexName = FSN(r, 'index_name')
			if (indexName !== null) pkIndexes.add(indexName)
		}
		const map = new Map<string, IndexInfo>()
		const descending = new Map<string, boolean>()
		for (const r of rows.result) {
			const name = FSN(r, 'name')
			if (name === null) continue
			let idx = map.get(name)
			if (!idx) {
				idx = { name, schema: null, unique: N(r, 'unique_flag') === 1, primary: pkIndexes.has(name), columns: [] }
				map.set(name, idx)
				// Направление задаётся для всего индекса — читаем один раз при создании записи.
				descending.set(name, N(r, 'index_type') === 1)
			}
			const col = FSN(r, 'column_name')
			// Вычисляемый индекс (по выражению) даёт сегмент с NULL-именем поля; контракт
			// IndexColumn не имеет поля для выражения — не выдаём NULL за имя колонки.
			if (col !== null) idx.columns.push({ name: col, descending: descending.get(name) ?? false })
		}
		return { ok: true, result: [...map.values()] }
	},

	async listConstraints(db, o) {
		const resolved = await resolveRelationName(db, o, o.table)
		if (!resolved.ok) return resolved
		const out: ConstraintInfo[] = []
		const want = o.type

		if (want === undefined || want === 'primary_key' || want === 'unique') {
			const rows = await queryRows(
				db,
				`SELECT rc.RDB$CONSTRAINT_NAME AS name, rc.RDB$CONSTRAINT_TYPE AS type,
				        iseg.RDB$FIELD_NAME AS column_name
				 FROM RDB$RELATION_CONSTRAINTS rc
				 JOIN RDB$INDEX_SEGMENTS iseg ON iseg.RDB$INDEX_NAME = rc.RDB$INDEX_NAME
				 WHERE rc.RDB$RELATION_NAME = :table AND rc.RDB$CONSTRAINT_TYPE IN ('PRIMARY KEY','UNIQUE')
				 ORDER BY rc.RDB$CONSTRAINT_NAME, iseg.RDB$FIELD_POSITION`,
				[p('table', resolved.result)],
				o,
			)
			if (!rows.ok) return rows
			const map = new Map<string, ConstraintInfo>()
			for (const r of rows.result) {
				const name = FSN(r, 'name')
				const col = FSN(r, 'column_name')
				if (name === null || col === null) continue
				const type = FS(r, 'type') === 'PRIMARY KEY' ? ('primary_key' as const) : ('unique' as const)
				// Both kinds come back from the one query, so a request for a single type must
				// not leak the other one.
				if (want !== undefined && want !== type) continue
				let c = map.get(name)
				if (!c) {
					c = { name, type, columns: [], expression: null }
					map.set(name, c)
				}
				c.columns.push(col)
			}
			out.push(...map.values())
		}

		if (want === undefined || want === 'check') {
			const rows = await queryRows(
				db,
				`SELECT rc.RDB$CONSTRAINT_NAME AS name, tr.RDB$TRIGGER_SOURCE AS expression
				 FROM RDB$RELATION_CONSTRAINTS rc
				 JOIN RDB$CHECK_CONSTRAINTS cc ON cc.RDB$CONSTRAINT_NAME = rc.RDB$CONSTRAINT_NAME
				 JOIN RDB$TRIGGERS tr ON tr.RDB$TRIGGER_NAME = cc.RDB$TRIGGER_NAME
				 WHERE rc.RDB$RELATION_NAME = :table AND rc.RDB$CONSTRAINT_TYPE = 'CHECK'`,
				[p('table', resolved.result)],
				o,
			)
			if (!rows.ok) return rows
			// A CHECK constraint is implemented as one trigger per DML event (BEFORE
			// INSERT/UPDATE/DELETE), so the join above yields several rows per constraint.
			// Dedupe by constraint name, not trigger name.
			const seen = new Set<string>()
			for (const r of rows.result) {
				const name = FSN(r, 'name')
				if (name === null || seen.has(name)) continue
				seen.add(name)
				const expression = FS(r, 'expression')
				out.push({ name, type: 'check', columns: [], expression: expression === null ? null : checkPredicate(expression) })
			}
		}

		return { ok: true, result: out }
	},

	async listRoutines(db, o) {
		const out: RoutineRef[] = []
		// Публичные рутины пользовательских пакетов (RDB$PACKAGE_NAME не пусто) тоже
		// возвращаем; имя пакета сохраняем в идентификаторе (package.routine), чтобы
		// одноимённые рутины из разных пакетов различались. Приватные рутины пакетов
		// (RDB$PRIVATE_FLAG = 1) — внутренняя реализация пакета — не возвращаем.
		if (o.kind === undefined || o.kind === 'procedure') {
			const rows = await queryRows(
				db,
				`SELECT p.RDB$PROCEDURE_NAME AS name, p.RDB$PACKAGE_NAME AS package_name FROM RDB$PROCEDURES p
				 WHERE (p.RDB$PRIVATE_FLAG IS NULL OR p.RDB$PRIVATE_FLAG = 0)
				   AND (p.RDB$SYSTEM_FLAG IS NULL OR p.RDB$SYSTEM_FLAG = 0)`,
				[],
				o,
			)
			if (!rows.ok) return rows
			for (const r of rows.result) {
				const name = FSN(r, 'name')
				if (name === null) continue
				const pkg = FSN(r, 'package_name')
				out.push({ schema: null, name: pkg !== null ? `${qident(pkg)}.${qident(name)}` : qident(name), kind: 'procedure', argTypes: null })
			}
		}
		if (o.kind === undefined || o.kind === 'function') {
			const rows = await queryRows(
				db,
				`SELECT f.RDB$FUNCTION_NAME AS name, f.RDB$PACKAGE_NAME AS package_name FROM RDB$FUNCTIONS f
				 WHERE (f.RDB$PRIVATE_FLAG IS NULL OR f.RDB$PRIVATE_FLAG = 0)
				   AND (f.RDB$SYSTEM_FLAG IS NULL OR f.RDB$SYSTEM_FLAG = 0)`,
				[],
				o,
			)
			if (!rows.ok) return rows
			for (const r of rows.result) {
				const name = FSN(r, 'name')
				if (name === null) continue
				const pkg = FSN(r, 'package_name')
				out.push({ schema: null, name: pkg !== null ? `${qident(pkg)}.${qident(name)}` : qident(name), kind: 'function', argTypes: null })
			}
		}
		return { ok: true, result: out }
	},

	async listTriggers(db, o) {
		let resolved: string | undefined
		if (o.table !== undefined) {
			const r = await resolveRelationName(db, o, o.table)
			if (!r.ok) return r
			resolved = r.result
		}
		const tableClause = resolved !== undefined ? 'AND t.RDB$RELATION_NAME = :table' : ''
		const rows = await queryRows(
			db,
			`SELECT t.RDB$TRIGGER_NAME AS name, t.RDB$RELATION_NAME AS table_name,
			        t.RDB$TRIGGER_TYPE AS trigger_type, t.RDB$TRIGGER_INACTIVE AS inactive
			 FROM RDB$TRIGGERS t
			 WHERE t.RDB$RELATION_NAME IS NOT NULL
			   AND (t.RDB$SYSTEM_FLAG IS NULL OR t.RDB$SYSTEM_FLAG = 0) ${tableClause}`,
			resolved !== undefined ? [p('table', resolved)] : [],
			o,
		)
		if (!rows.ok) return rows

		const out: TriggerInfo[] = []
		for (const r of rows.result) {
			const name = FSN(r, 'name')
			const table = FSN(r, 'table_name')
			if (name === null || table === null) continue
			const t = N(r, 'trigger_type') ?? 0
			const spec = fbTrigger(t)
			out.push({
				schema: null,
				name,
				table,
				tableSchema: null,
				column: null,
				timing: spec.timing,
				events: spec.events,
				enabled: N(r, 'inactive') === null || N(r, 'inactive') === 0,
			})
		}
		return { ok: true, result: out }
	},

	async listSequences(db, o) {
		const rows = await queryRows(
			db,
			`SELECT g.RDB$GENERATOR_NAME AS name FROM RDB$GENERATORS g
			 WHERE g.RDB$SYSTEM_FLAG IS NULL OR g.RDB$SYSTEM_FLAG = 0`,
			[],
			o,
		)
		if (!rows.ok) return rows
		const out: SequenceRef[] = []
		for (const r of rows.result) {
			const name = FSN(r, 'name')
			if (name !== null) out.push({ schema: null, name })
		}
		return { ok: true, result: out }
	},

	async getDdl(db, o) {
		let params: TDbParam[] = [p('name', o.name)]
		let sql: string
		switch (o.objectType) {
			case 'view':
				// Точное имя, как в listViews: UPPER() слил бы REPORT и "Report".
				sql = `SELECT r.RDB$RELATION_NAME AS name, r.RDB$VIEW_SOURCE AS definition
				       FROM RDB$RELATIONS r WHERE r.RDB$RELATION_NAME = :name AND r.RDB$VIEW_BLR IS NOT NULL`
				break
			case 'procedure': {
				// Имя из listRoutines — `pkg.routine` (пакетная) или `routine` (standalone,
				// возможно quoted): разбираем на компоненты и ищем точно. UPPER(:name) не
				// отличил бы пакетную рутину от standalone и слил бы quoted-регистр.
				const parts = splitRoutineIdent(o.name)
				if (parts.length === 2) {
					params = [p('routine', parts[1]!), p('pkg', parts[0]!)]
					sql = `SELECT p.RDB$PROCEDURE_NAME AS name, p.RDB$PACKAGE_NAME AS package_name,
					              p.RDB$PROCEDURE_SOURCE AS definition
					       FROM RDB$PROCEDURES p
					       WHERE p.RDB$PACKAGE_NAME = :pkg AND p.RDB$PROCEDURE_NAME = :routine
					         AND (p.RDB$SYSTEM_FLAG IS NULL OR p.RDB$SYSTEM_FLAG = 0)`
				} else if (parts.length === 1) {
					params = [p('routine', parts[0]!)]
					sql = `SELECT p.RDB$PROCEDURE_NAME AS name, p.RDB$PROCEDURE_SOURCE AS definition
					       FROM RDB$PROCEDURES p
					       WHERE p.RDB$PROCEDURE_NAME = :routine AND p.RDB$PACKAGE_NAME IS NULL
					         AND (p.RDB$SYSTEM_FLAG IS NULL OR p.RDB$SYSTEM_FLAG = 0)`
				} else {
					// Невалидное имя (незакрытая кавычка) — не ищем.
					params = []
					sql = `SELECT p.RDB$PROCEDURE_NAME AS name, p.RDB$PROCEDURE_SOURCE AS definition
					       FROM RDB$PROCEDURES p WHERE 1 = 0`
				}
				break
			}
			case 'function': {
				const parts = splitRoutineIdent(o.name)
				if (parts.length === 2) {
					params = [p('routine', parts[1]!), p('pkg', parts[0]!)]
					sql = `SELECT f.RDB$FUNCTION_NAME AS name, f.RDB$PACKAGE_NAME AS package_name,
					              f.RDB$FUNCTION_SOURCE AS definition
					       FROM RDB$FUNCTIONS f
					       WHERE f.RDB$PACKAGE_NAME = :pkg AND f.RDB$FUNCTION_NAME = :routine
					         AND (f.RDB$SYSTEM_FLAG IS NULL OR f.RDB$SYSTEM_FLAG = 0)`
				} else if (parts.length === 1) {
					params = [p('routine', parts[0]!)]
					sql = `SELECT f.RDB$FUNCTION_NAME AS name, f.RDB$FUNCTION_SOURCE AS definition
					       FROM RDB$FUNCTIONS f
					       WHERE f.RDB$FUNCTION_NAME = :routine AND f.RDB$PACKAGE_NAME IS NULL
					         AND f.RDB$MODULE_NAME IS NULL
					         AND (f.RDB$SYSTEM_FLAG IS NULL OR f.RDB$SYSTEM_FLAG = 0)`
				} else {
					params = []
					sql = `SELECT f.RDB$FUNCTION_NAME AS name, f.RDB$FUNCTION_SOURCE AS definition
					       FROM RDB$FUNCTIONS f WHERE 1 = 0`
				}
				break
			}
			case 'trigger': {
				// Точное разрешение имени таблицы, как в listTriggers: UPPER() слил бы объекты,
				// различающиеся только регистром (quoted identifiers сохраняют регистр).
				let resolved: string | undefined
				if (o.table !== undefined) {
					const r = await resolveRelationName(db, o, o.table)
					if (!r.ok) return r
					resolved = r.result
				}
				const tableClause = resolved !== undefined ? 'AND t.RDB$RELATION_NAME = :table' : ''
				if (resolved !== undefined) params.push(p('table', resolved))
				sql = `SELECT t.RDB$TRIGGER_NAME AS name, t.RDB$RELATION_NAME AS table_name,
				              t.RDB$TRIGGER_SOURCE AS definition
				       FROM RDB$TRIGGERS t
				       WHERE t.RDB$TRIGGER_NAME = :name
				         AND t.RDB$RELATION_NAME IS NOT NULL
				         AND (t.RDB$SYSTEM_FLAG IS NULL OR t.RDB$SYSTEM_FLAG = 0) ${tableClause}`
				break
			}
		}

		const rows = await queryRows(db, sql, params, o)
		if (!rows.ok) return rows
		const out: DefinitionInfo[] = []
		for (const r of rows.result) {
			const name = FSN(r, 'name')
			if (name === null) continue
			// Пакетную рутину возвращаем с квалификатором пакета, как listRoutines,
			// иначе PKG_A.RUN и PKG_B.RUN получили бы одинаковый идентификатор RUN.
			const pkg = FSN(r, 'package_name')
			out.push({
				schema: null,
				name: pkg !== null ? `${qident(pkg)}.${qident(name)}` : name,
				table: FSN(r, 'table_name'),
				objectType: o.objectType,
				definition: toText(ci(r, 'definition')),
				definitionKind: 'body',
			})
		}
		return { ok: true, result: out }
	},
}
