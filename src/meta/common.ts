import type { DbConnection } from '../db'
import type { TDbKind } from '../db/connection'
import type { TDbParam, TResult, TDbError } from '../db/types'
import type { MetaOpts, TypeCategory } from './types'

/** Выполняет SELECT каталога и возвращает строки первого набора (или ошибку). */
export async function queryRows(
	db: DbConnection,
	sql: string,
	params: TDbParam[],
	o: MetaOpts,
): Promise<TResult<Record<string, unknown>[], TDbError>> {
	const r = await db.exec(sql, params, { signal: o.signal })
	if (!r.ok) return r
	return { ok: true, result: r.result[0]?.rows ?? [] }
}
/** Родное имя типа: обрезка пробелов, нижний регистр и срез хвоста длины `(n)`/`(n,m)`. */
export function baseTypeName(raw: string): string {
	return raw.trim().toLowerCase().replace(/\([^)]*\)$/, '')
}

/** Единая классификация типов. */
export function typeCategory(kind: TDbKind, dataType: string, scale?: number | null): TypeCategory {
	const t = dataType.trim().toLowerCase()

	switch (kind) {
		case 'mssql':
			return mssqlCategory(t)
		case 'pg':
			return pgCategory(t)
		case 'ora':
			return oraCategory(t, scale)
		case 'fb':
			return fbCategory(t)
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
	if (['binary', 'varbinary', 'image'].includes(t)) return 'binary'
	if (t === 'bit') return 'boolean'
	if (t === 'date') return 'date'
	if (t === 'time') return 'time'
	if (['datetime', 'datetime2', 'smalldatetime', 'datetimeoffset'].includes(t)) return 'timestamp'
	return 'other'
}

function pgCategory(t: string): TypeCategory {
	// Strip the array suffix and the type modifier. The modifier may carry a negative
	// scale (numeric(10,-2)) and whitespace, both of which must not defeat the strip.
	const base = t.replace(/\[\]$/, '').replace(/\(\s*\d+(\s*,\s*-?\d+)?\s*\)/, '')
	if (['smallint', 'integer', 'bigint'].includes(base)) return 'integer'
	if (['numeric', 'money'].includes(base)) return 'decimal'
	if (['real', 'double precision'].includes(base)) return 'float'
	if (['char', 'character', 'character varying', 'varchar', 'text'].includes(base)) return 'string'
	if (base === 'bytea') return 'binary'
	if (base === 'boolean') return 'boolean'
	if (base === 'date') return 'date'
	if (base === 'time' || base === 'time without time zone' || base === 'time with time zone') return 'time'
	if (base === 'timestamp' || base === 'timestamp without time zone' || base === 'timestamp with time zone')
		return 'timestamp'
	return 'other'
}

function oraCategory(t: string, scale?: number | null): TypeCategory {
	if (t === 'number') return scale == null ? 'decimal' : scale <= 0 ? 'integer' : 'decimal'
	if (['float', 'binary_float', 'binary_double'].includes(t)) return 'float'
	if (['char', 'varchar2', 'nchar', 'nvarchar2', 'clob', 'nclob', 'long'].includes(t)) return 'string'
	if (['raw', 'blob', 'bfile', 'long raw'].includes(t)) return 'binary'
	if (t === 'boolean') return 'boolean'
	// Oracle DATE содержит время
	if (t === 'date' || t.startsWith('timestamp') || t.startsWith('interval')) return 'timestamp'
	return 'other'
}

function fbCategory(t: string): TypeCategory {
	if (['smallint', 'integer', 'bigint', 'int128'].includes(t)) return 'integer'
	if (['numeric', 'decimal'].includes(t)) return 'decimal'
	if (['float', 'double precision', 'decfloat16', 'decfloat34'].includes(t)) return 'float'
	if (['char', 'varchar', 'blob sub_type text'].includes(t)) return 'string'
	if (t === 'blob sub_type binary') return 'binary'
	if (t === 'boolean') return 'boolean'
	if (t === 'date') return 'date'
	if (['time', 'time with time zone'].includes(t)) return 'time'
	if (['timestamp', 'timestamp with time zone'].includes(t)) return 'timestamp'
	return 'other'
}
