import type { DbConnection } from '../db'
import type { TDbKind } from '../db/connection'
import type { TResult, TDbError } from '../db/types'
import type {
	CatalogAdapter,
	ConstraintInfo,
	DefinitionInfo,
	ForeignKey,
	IndexInfo,
	MetaOpts,
	RoutineRef,
	SequenceRef,
	TableDescription,
	TableRef,
	TriggerInfo,
} from './types'
import { mssqlCatalog } from './mssql'
import { pgCatalog } from './pg'
import { oraCatalog } from './ora'
import { fbCatalog } from './fb'

export type {
	MetaOpts,
	TableRef,
	TypeCategory,
	ColumnInfo,
	TableDescription,
	ReferentialAction,
	ForeignKey,
	IndexColumn,
	IndexInfo,
	ConstraintInfo,
	RoutineRef,
	TriggerInfo,
	SequenceRef,
	DefinitionInfo,
} from './types'

const catalogs: Record<TDbKind, CatalogAdapter> = {
	mssql: mssqlCatalog,
	pg: pgCatalog,
	ora: oraCatalog,
	fb: fbCatalog,
}

// A connection with an unknown kind is accepted at runtime (see dbTitle's default branch
// in db/connection.ts and test/connection-fallback.test.ts). There is no catalog for it,
// and db.meta.* must answer through the same TResult contract that exec/version/ping use
// for such a connection - { ok: false, error: { kind: 'connect' } } - instead of throwing
// a TypeError out of the catalog lookup.
function unsupportedCatalog(kind: TDbKind): CatalogAdapter {
	// Диагностика форматируется через JSON.stringify только после проверки typeof ниже:
	// нестроковое значение (bigint/object/symbol) заменяется на '<non-string>' и до
	// JSON.stringify не доходит, поэтому исключение оттуда невозможно. Любой неизвестный
	// kind отвечает TResult, не бросает.
	const label = typeof kind === 'string' ? JSON.stringify(kind) : '<non-string>'
	const fail = <T>(): Promise<TResult<T, TDbError>> => Promise.resolve({
		ok: false,
		error: { message: `unsupported db kind: ${label}`, kind: 'connect' },
	})
	return {
		listSchemas: fail,
		listTables: fail,
		listViews: fail,
		describeTable: fail,
		listForeignKeys: fail,
		listIndexes: fail,
		listConstraints: fail,
		listRoutines: fail,
		listTriggers: fail,
		listSequences: fail,
		getDdl: fail,
	}
}

// Модульный (не экспортируемый): каталоги — общие синглтоны, мутация любого из них
// затронула бы все экземпляры DbMeta для этого kind, поэтому наружу они не отдаются.
function getCatalog(kind: TDbKind): CatalogAdapter {
	// Own-property check: a plain lookup like catalogs['constructor'] finds
	// Object.prototype's member and would return it as if it were a catalog, so an unknown
	// kind named after a prototype member threw a TypeError instead of answering TResult.
	// String guard: adapters are keyed by string kind only, so non-string kinds are
	// rejected up front. Property-key coercion is not side-effect-free — an object
	// coerces via Symbol.toPrimitive/toString/valueOf (which may throw) and a bigint
	// stringifies — so the guard keeps such coercion off the lookup path. (A Symbol is
	// a legal property key in JS, including in Object.hasOwn; it is an unsupported kind
	// here, not a thrower.) JSON.stringify in unsupportedCatalog below is not a thrower
	// either: that function has its own typeof check, so only a string ever reaches
	// JSON.stringify there.
	const catalog = typeof kind === 'string' && Object.hasOwn(catalogs, kind)
		? (catalogs as Record<string, CatalogAdapter | undefined>)[kind]
		: undefined
	return catalog ?? unsupportedCatalog(kind)
}

// Детерминированный порядок вывода: схема → имя либо имя → схема, где имя — основной
// ключ, а schema разрешает совпадения. SQL адаптеров местами не сортирует списки, а
// Firebird строит их из Map в порядке вставки — без сортировки фасада порядок зависел
// бы от драйвера.
// Одноимённые индексы и ограничения по голому имени неразличимы — tie-break по schema
// (null/undefined трактуются одинаково), как у bySchemaName.
const byNameSchema = <T extends { name: string; schema?: string | null }>(a: T, b: T): number => {
	if (a.name !== b.name) return a.name < b.name ? -1 : 1
	const sa = a.schema ?? ''
	const sb = b.schema ?? ''
	return sa === sb ? 0 : sa < sb ? -1 : 1
}
const bySchemaName = <T extends { schema: string | null; name: string }>(a: T, b: T): number => {
	const sa = a.schema ?? ''
	const sb = b.schema ?? ''
	if (sa !== sb) return sa < sb ? -1 : 1
	return a.name < b.name ? -1 : a.name > b.name ? 1 : 0
}
// Одноимённые внешние ключи на разных таблицах до сортировки стояли бы в произвольном
// порядке драйвера — tie-break по таблице делает вывод детерминированным.
const bySchemaNameTable = <T extends { schema: string | null; name: string; table: string }>(a: T, b: T): number => {
	const base = bySchemaName(a, b)
	return base !== 0 ? base : a.table < b.table ? -1 : a.table > b.table ? 1 : 0
}
// Триггеры различаются ещё и схемой таблицы: у Oracle владелец триггера (schema) может
// отличаться от владельца таблицы (tableSchema). Без tie-break по tableSchema пары с
// одинаковыми schema/name/table, но разными tableSchema сравнивались бы как равные, и их
// взаимный порядок зависел бы от драйвера.
const bySchemaNameTableSchema = <
	T extends { schema: string | null; name: string; table: string; tableSchema: string | null },
>(a: T, b: T): number => {
	const base = bySchemaNameTable(a, b)
	if (base !== 0) return base
	const ta = a.tableSchema ?? ''
	const tb = b.tableSchema ?? ''
	return ta === tb ? 0 : ta < tb ? -1 : 1
}
const bySchemaNameKind = <T extends { schema: string | null; name: string; kind: string; argTypes?: string[] | null }>(a: T, b: T): number => {
	const base = bySchemaName(a, b)
	if (base !== 0) return base
	if (a.kind !== b.kind) return a.kind < b.kind ? -1 : 1
	// Перегрузки одного имени и вида (pg: f(integer) vs f(text)) различимы по сигнатуре
	// аргументов — tie-break по ней (null трактуется как пустая) делает порядок
	// детерминированным и держит перегрузки рядом.
	const aa = a.argTypes ?? []
	const ab = b.argTypes ?? []
	const n = Math.min(aa.length, ab.length)
	for (let i = 0; i < n; i++) {
		const x = aa[i]!
		const y = ab[i]!
		if (x !== y) return x < y ? -1 : 1
	}
	return aa.length < ab.length ? -1 : aa.length > ab.length ? 1 : 0
}
// Определения объектов: tie-break по table (одноимённые триггеры разных таблиц), а затем
// по тексту определения — DefinitionInfo не несёт сигнатуру аргументов, поэтому
// перегрузки функций pg по (schema, name) неразличимы, и без tie-break по тексту их
// взаимный порядок зависел бы от драйвера.
const bySchemaNameTableDef = <
	T extends { schema: string | null; name: string; table: string | null; definition: string | null },
>(a: T, b: T): number => {
	const base = bySchemaName(a, b)
	if (base !== 0) return base
	const ta = a.table ?? ''
	const tb = b.table ?? ''
	if (ta !== tb) return ta < tb ? -1 : 1
	const da = a.definition ?? ''
	const db = b.definition ?? ''
	return da === db ? 0 : da < db ? -1 : 1
}

// Обязательный аргумент `table` у describeTable/listIndexes/listConstraints проверяется
// на уровне фасада, до обращения к адаптеру: резервный адаптер для подключения с
// неизвестным kind не смотрит на аргументы и вернул бы ошибку connect вместо обещанного
// TypeError за пропущенный/неверный обязательный аргумент.
// Читает `table` один раз, валидирует и возвращает проверенную строку, которую фасад
// передаёт адаптеру явно, не копируя исходный объект опций. Повторное чтение `o.table`
// или спред `{ ...o }` дали бы адаптеру значение, отличное от валидированного:
// собственный геттер может вернуть другое значение при втором обращении, а
// унаследованный геттер спред не переносит (свойства прототипа в копию не попадают).
// Единственное чтение + явная передача проверенной строки исключает оба сценария.
function requireTable(o: { table?: unknown } | undefined): string {
	const table = o?.table
	if (typeof table !== 'string') {
		const got = table === null ? 'null' : typeof table
		throw new TypeError(`meta: 'table' is required and must be a string, got ${got}`)
	}
	return table
}

/**
 * Каталог метаданных, привязанный к одному DbConnection. Методы повторяют API каталога
 * из vv-db-mcp (без resolveName/nameContains/limit), возвращают TResult — ошибка
 * выполнения каталога не бросается, а приходит как `{ ok: false, error: TDbError }`,
 * консистентно с exec. TResult покрывает только ошибки выполнения: неверный или
 * отсутствующий обязательный аргумент `table` отклоняет промис с TypeError до отправки
 * запроса (методы объявлены async — синхронного броска не происходит).
 */
export class DbMeta {
	private readonly _db: DbConnection
	readonly #catalog: CatalogAdapter

	constructor(db: DbConnection) {
		this._db = db
		this.#catalog = getCatalog(db.kind())
	}

	async listSchemas(o: MetaOpts = {}): Promise<TResult<string[], TDbError>> {
		const r = await this.#catalog.listSchemas(this._db, o)
		return r.ok ? { ok: true, result: [...r.result].sort() } : r
	}

	async listTables(o: MetaOpts & { schema?: string | null } = {}): Promise<TResult<TableRef[], TDbError>> {
		const r = await this.#catalog.listTables(this._db, { signal: o.signal, schema: o.schema ?? undefined })
		return r.ok ? { ok: true, result: [...r.result].sort(bySchemaName) } : r
	}

	async listViews(o: MetaOpts & { schema?: string | null } = {}): Promise<TResult<TableRef[], TDbError>> {
		const r = await this.#catalog.listViews(this._db, { signal: o.signal, schema: o.schema ?? undefined })
		return r.ok ? { ok: true, result: [...r.result].sort(bySchemaName) } : r
	}

	async describeTable(o: MetaOpts & { schema?: string | null; table: string }): Promise<TResult<TableDescription, TDbError>> {
		const table = requireTable(o)
		return this.#catalog.describeTable(this._db, { signal: o.signal, schema: o.schema ?? null, table })
	}

	async listForeignKeys(o: MetaOpts & { schema?: string | null; table?: string } = {}): Promise<TResult<ForeignKey[], TDbError>> {
		const r = await this.#catalog.listForeignKeys(this._db, { signal: o.signal, schema: o.schema ?? undefined, table: o.table })
		return r.ok ? { ok: true, result: [...r.result].sort(bySchemaNameTable) } : r
	}

	async listIndexes(o: MetaOpts & { schema?: string | null; table: string }): Promise<TResult<IndexInfo[], TDbError>> {
		const table = requireTable(o)
		const r = await this.#catalog.listIndexes(this._db, { signal: o.signal, schema: o.schema ?? null, table })
		return r.ok ? { ok: true, result: [...r.result].sort(byNameSchema) } : r
	}

	async listConstraints(
		o: MetaOpts & { schema?: string | null; table: string; type?: 'primary_key' | 'unique' | 'check' },
	): Promise<TResult<ConstraintInfo[], TDbError>> {
		const table = requireTable(o)
		const r = await this.#catalog.listConstraints(this._db, {
			signal: o.signal,
			schema: o.schema ?? null,
			table,
			type: o.type,
		})
		return r.ok ? { ok: true, result: [...r.result].sort(byNameSchema) } : r
	}

	async listRoutines(
		o: MetaOpts & { schema?: string | null; kind?: 'procedure' | 'function' } = {},
	): Promise<TResult<RoutineRef[], TDbError>> {
		const r = await this.#catalog.listRoutines(this._db, { signal: o.signal, schema: o.schema ?? undefined, kind: o.kind })
		return r.ok ? { ok: true, result: [...r.result].sort(bySchemaNameKind) } : r
	}

	async listTriggers(o: MetaOpts & { schema?: string | null; table?: string } = {}): Promise<TResult<TriggerInfo[], TDbError>> {
		const r = await this.#catalog.listTriggers(this._db, { signal: o.signal, schema: o.schema ?? undefined, table: o.table })
		return r.ok ? { ok: true, result: [...r.result].sort(bySchemaNameTableSchema) } : r
	}

	async listSequences(o: MetaOpts & { schema?: string | null } = {}): Promise<TResult<SequenceRef[], TDbError>> {
		const r = await this.#catalog.listSequences(this._db, { signal: o.signal, schema: o.schema ?? undefined })
		return r.ok ? { ok: true, result: [...r.result].sort(bySchemaName) } : r
	}

	async getDdl(
		o: MetaOpts & { schema?: string | null; name: string; objectType: 'view' | 'procedure' | 'function' | 'trigger'; table?: string },
	): Promise<TResult<DefinitionInfo[], TDbError>> {
		const r = await this.#catalog.getDdl(this._db, {
			signal: o.signal,
			schema: o.schema ?? undefined,
			name: o.name,
			objectType: o.objectType,
			table: o.table,
		})
		return r.ok ? { ok: true, result: [...r.result].sort(bySchemaNameTableDef) } : r
	}
}
