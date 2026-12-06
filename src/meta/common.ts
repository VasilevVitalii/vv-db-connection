import type { DbConnection } from '../db'
import type { TDbKind } from '../db/connection'
import type { TDbParam, TResult, TDbError } from '../db/types'
import type { MetaOpts, TypeCategory } from './types'
import { toDbError } from '../db/helpers'

/** Выполняет SELECT каталога и возвращает строки первого набора (или ошибку). */
export async function queryRows(
	db: DbConnection,
	sql: string,
	params: TDbParam[],
	o: MetaOpts,
): Promise<TResult<Record<string, unknown>[], TDbError>> {
	// db.exec отвечает TResult и не бросает для ошибок запроса, но валидация аргументов
	// (TypeError до запроса) и прочие отклонения возможны — фасад отвечает TResult, а
	// не отдаёт rejection наружу.
	let r: Awaited<ReturnType<DbConnection['exec']>>
	try {
		r = await db.exec(sql, params, { signal: o.signal })
	} catch (err) {
		return { ok: false, error: toDbError(err, 'query') }
	}
	if (!r.ok) return r
	return { ok: true, result: r.result[0]?.rows ?? [] }
}
/** Родное имя типа: обрезка пробелов, нижний регистр. Модификатор длины/точности
 * срезается только у встроенных системных типов; имя пользовательского alias-типа
 * может само оканчиваться на числовой суффикс в скобках (Code(20)) и сохраняется
 * целиком. Встроенность определяется по метаданным каталога (sys.types.is_user_defined),
 * а не по совпадению префикса имени — alias-тип «varchar(20)» не должен стать «varchar». */
export function baseTypeName(raw: string, isSystem = true): string {
	const t = raw.trim().toLowerCase()
	if (!isSystem) return t
	return t.replace(/\(\s*(?:\d+(?:\s*,\s*\d+)?|max)\s*\)$/, '').trim()
}

/** Единая классификация типов. */
export function typeCategory(kind: TDbKind, dataType: string, scale?: number | null): TypeCategory {
	switch (kind) {
		case 'mssql':
			return mssqlCategory(dataType.trim().toLowerCase())
		case 'pg':
			// pg не приводит имя к нижнему регистру целиком: quoted identifier ("CHAR")
			// сохраняет регистр и может быть пользовательским типом, а не встроенным
			// "char" (OID 18); регистр учитывается внутри pgCategory.
			return pgCategory(dataType)
		case 'ora':
			return oraCategory(dataType.trim().toLowerCase(), scale)
		case 'fb':
			return fbCategory(dataType.trim().toLowerCase())
		// Неизвестный kind возможен только на рантайме (DbConnection принимает такой
		// объект), и каталог для него отвечает ошибкой раньше, чем сюда попадут колонки.
		// Всё равно возвращаем типобезопасный 'other' вместо undefined.
		default:
			return 'other'
	}
}

function mssqlCategory(t: string): TypeCategory {
	if (['tinyint', 'smallint', 'int', 'bigint'].includes(t)) return 'integer'
	if (['decimal', 'numeric', 'money', 'smallmoney'].includes(t)) return 'decimal'
	if (['float', 'real'].includes(t)) return 'float'
	if (['char', 'varchar', 'nchar', 'nvarchar', 'text', 'ntext', 'xml'].includes(t)) return 'string'
	// rowversion и его синоним timestamp — восьмибайтовые двоичные значения, а не время.
	if (['binary', 'varbinary', 'image', 'rowversion', 'timestamp'].includes(t)) return 'binary'
	if (t === 'bit') return 'boolean'
	if (t === 'date') return 'date'
	if (t === 'time') return 'time'
	if (['datetime', 'datetime2', 'smalldatetime', 'datetimeoffset'].includes(t)) return 'timestamp'
	return 'other'
}

function pgCategory(t: string): TypeCategory {
	// Суффикс массива снимается первым: quoted-имя «"char"(3)[]» остаётся quoted и
	// проверяется ниже ДО удаления модификатора — иначе «"char"(3)» (пользовательский
	// тип, имя которого содержит «(3)») превратился бы во встроенный «"char"» и получил
	// бы string вместо other.
	const base = t.replace(/\[\]$/, '')
	// Регистр внутри двойных кавычек значим: «"char"» — точное написание внутреннего
	// однобайтового типа (OID 18), а «"CHAR"» / «"Char"» / «"char"(3)» — пользовательские
	// quoted-типы, категорию которых по имени определить нельзя (нужен OID). Поэтому
	// quoted-имя не приводится к нижнему регистру, а модификатор внутри кавычек — часть
	// имени и не срезается; любой quoted identifier, кроме точного «"char"», → 'other'.
	if (base === '"char"') return 'string'
	if (base.startsWith('"')) return 'other'
	// Встроенное имя: снимаем модификатор и схлопываем пробелы. Модификатор может нести
	// отрицательный scale (numeric(10,-2)) и пробелы, оба не должны мешать снятию; схлопывание
	// пробелов превращает `timestamp (3) with time zone` в `timestamp with time zone`,
	// которое распознаётся ниже.
	const lower = base.replace(/\(\s*\d+(\s*,\s*-?\d+)?\s*\)/, '').replace(/\s+/g, ' ').trim().toLowerCase()
	if (['smallint', 'integer', 'bigint'].includes(lower)) return 'integer'
	if (['numeric', 'money'].includes(lower)) return 'decimal'
	if (['real', 'double precision'].includes(lower)) return 'float'
	// bpchar — внутреннее имя типа «character» (OID 1042): format_type() может вернуть его
	// без модификатора длины (bpchar) вместо character(n). Суффикс массива срезается выше,
	// поэтому bpchar[] тоже попадает сюда; классификация по имени должна совпадать с
	// классификацией по OID (1042 → string).
	if (['char', 'character', 'character varying', 'varchar', 'bpchar', 'text', 'name'].includes(lower)) return 'string'
	if (lower === 'bytea') return 'binary'
	if (lower === 'boolean') return 'boolean'
	if (lower === 'date') return 'date'
	if (lower === 'time' || lower === 'time without time zone' || lower === 'time with time zone') return 'time'
	if (lower === 'timestamp' || lower === 'timestamp without time zone' || lower === 'timestamp with time zone')
		return 'timestamp'
	return 'other'
}

function oraCategory(t: string, scale?: number | null): TypeCategory {
	if (t === 'number') return scale == null ? 'decimal' : scale <= 0 ? 'integer' : 'decimal'
	if (['float', 'binary_float', 'binary_double'].includes(t)) return 'float'
	if (['char', 'varchar2', 'nchar', 'nvarchar2', 'clob', 'nclob', 'long'].includes(t)) return 'string'
	if (['raw', 'blob', 'bfile', 'long raw'].includes(t)) return 'binary'
	if (t === 'boolean') return 'boolean'
	// Oracle DATE содержит время; INTERVAL описывает длительность, а не момент времени.
	if (t === 'date' || /^timestamp(?:\s*\(\d+\))?(?:\s+with(?:\s+local)?\s+time\s+zone)?$/.test(t)) return 'timestamp'
	return 'other'
}

function fbCategory(t: string): TypeCategory {
	if (['smallint', 'integer', 'bigint', 'int128'].includes(t)) return 'integer'
	if (['numeric', 'decimal'].includes(t)) return 'decimal'
	// DECFLOAT без указания точности — допустимое объявление (точность 34 по умолчанию).
	if (['float', 'double precision', 'decfloat', 'decfloat16', 'decfloat34', 'decfloat(16)', 'decfloat(34)'].includes(t)) return 'float'
	if (['char', 'varchar', 'blob sub_type text'].includes(t)) return 'string'
	if (t === 'blob sub_type binary') return 'binary'
	if (t === 'boolean') return 'boolean'
	if (t === 'date') return 'date'
	if (['time', 'time with time zone'].includes(t)) return 'time'
	if (['timestamp', 'timestamp with time zone'].includes(t)) return 'timestamp'
	return 'other'
}

// Классификация pg-типа по OID базового типа (после разворачивания домена). Имя из
// format_type() зависит от search_path и может выдать встроенное имя (text) для
// пользовательского типа (app.text), поэтому классификация по имени неоднозначна.
// Реализация сопоставляет конкретные фиксированные OID встроенных типов, а НЕ
// определяет встроенность по диапазону: пользовательские OID могут оказаться ниже
// 16384 (например, после pg_upgrade), и граница 16384 не является признаком
// встроенности.
const PG_TYPE_OID: Readonly<Partial<Record<number, TypeCategory>>> = {
	16: 'boolean', // bool
	17: 'binary', // bytea
	18: 'string', // "char" (внутренний однобайтовый char, OID 18; массив — 1002)
	19: 'string', // name (внутренний тип имён объектов, OID 19; массив — 1003)
	20: 'integer', // int8
	21: 'integer', // int2
	23: 'integer', // int4
	25: 'string', // text
	700: 'float', // float4 / real
	701: 'float', // float8 / double precision
	790: 'decimal', // money
	1042: 'string', // bpchar / char(n)
	1043: 'string', // varchar
	1082: 'date',
	1083: 'time',
	1114: 'timestamp',
	1184: 'timestamp', // timestamptz
	1266: 'time', // timetz
	1700: 'decimal', // numeric
	// Массивы встроенных типов.
	1000: 'boolean', 1001: 'binary', 1002: 'string', 1003: 'string', 1005: 'integer', 1007: 'integer', 1009: 'string',
	1014: 'string', 1015: 'string', 1016: 'integer', 1021: 'float', 1022: 'float',
	1115: 'timestamp', 1182: 'date', 1183: 'time', 1185: 'timestamp', 1231: 'decimal',
	1270: 'time', 791: 'decimal',
}
export function pgCategoryByOid(oid: number | null | undefined): TypeCategory {
	return oid == null ? 'other' : PG_TYPE_OID[oid] ?? 'other'
}
