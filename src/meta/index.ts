import type { DbConnection } from '../db'
import type { TDbKind } from '../db/connection'
import type { TResult, TDbError } from '../db/types'
import type {
	CatalogAdapter,
	ConstraintInfo,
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
	CatalogAdapter,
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
	const fail = <T>(): Promise<TResult<T, TDbError>> => Promise.resolve({
		ok: false,
		error: { message: `unsupported db kind: ${JSON.stringify(kind)}`, kind: 'connect' },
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
	}
}

export function getCatalog(kind: TDbKind): CatalogAdapter {
	// Own-property check: a plain lookup like catalogs['constructor'] finds
	// Object.prototype's member and would return it as if it were a catalog, so an unknown
	// kind named after a prototype member threw a TypeError instead of answering TResult.
	const catalog = Object.hasOwn(catalogs, kind)
		? (catalogs as Record<string, CatalogAdapter | undefined>)[kind]
		: undefined
	return catalog ?? unsupportedCatalog(kind)
}

// Детерминированный порядок вывода: имя (для типов без схемы) и схема → имя (для
// остальных). SQL адаптеров местами не сортирует списки, а Firebird строит их из Map
// в порядке вставки — без сортировки фасада порядок зависел бы от драйвера.
const byName = <T extends { name: string }>(a: T, b: T): number => (a.name < b.name ? -1 : a.name > b.name ? 1 : 0)
const bySchemaName = <T extends { schema: string | null; name: string }>(a: T, b: T): number => {
	const sa = a.schema ?? ''
	const sb = b.schema ?? ''
	if (sa !== sb) return sa < sb ? -1 : 1
	return a.name < b.name ? -1 : a.name > b.name ? 1 : 0
}

/**
 * Каталог метаданных, привязанный к одному DbConnection. Методы повторяют API каталога
 * из vv-db-mcp (без resolveName/nameContains/limit), возвращают TResult — ошибка не
 * бросается, а приходит как `{ ok: false, error: TDbError }`, консистентно с exec.
 */
export class DbMeta {
	private readonly _db: DbConnection
	private readonly _catalog: CatalogAdapter

	constructor(db: DbConnection) {
		this._db = db
		this._catalog = getCatalog(db.kind())
	}

	async listSchemas(o: MetaOpts = {}): Promise<TResult<string[], TDbError>> {
		const r = await this._catalog.listSchemas(this._db, o)
		return r.ok ? { ok: true, result: [...r.result].sort() } : r
	}

	async listTables(o: MetaOpts & { schema?: string } = {}): Promise<TResult<TableRef[], TDbError>> {
		const r = await this._catalog.listTables(this._db, o)
		return r.ok ? { ok: true, result: [...r.result].sort(bySchemaName) } : r
	}

	async listViews(o: MetaOpts & { schema?: string } = {}): Promise<TResult<TableRef[], TDbError>> {
		const r = await this._catalog.listViews(this._db, o)
		return r.ok ? { ok: true, result: [...r.result].sort(bySchemaName) } : r
	}

	async describeTable(o: MetaOpts & { schema?: string | null; table: string }): Promise<TResult<TableDescription, TDbError>> {
		const r = await this._catalog.describeTable(this._db, { ...o, schema: o.schema ?? null })
		return r
	}

	async listForeignKeys(o: MetaOpts & { schema?: string; table?: string } = {}): Promise<TResult<ForeignKey[], TDbError>> {
		const r = await this._catalog.listForeignKeys(this._db, o)
		return r.ok ? { ok: true, result: [...r.result].sort(bySchemaName) } : r
	}

	async listIndexes(o: MetaOpts & { schema?: string | null; table: string }): Promise<TResult<IndexInfo[], TDbError>> {
		const r = await this._catalog.listIndexes(this._db, { ...o, schema: o.schema ?? null })
		return r.ok ? { ok: true, result: [...r.result].sort(byName) } : r
	}

	async listConstraints(
		o: MetaOpts & { schema?: string | null; table: string; type?: 'primary_key' | 'unique' | 'check' },
	): Promise<TResult<ConstraintInfo[], TDbError>> {
		const r = await this._catalog.listConstraints(this._db, { ...o, schema: o.schema ?? null })
		return r.ok ? { ok: true, result: [...r.result].sort(byName) } : r
	}

	async listRoutines(
		o: MetaOpts & { schema?: string; kind?: 'procedure' | 'function' } = {},
	): Promise<TResult<RoutineRef[], TDbError>> {
		const r = await this._catalog.listRoutines(this._db, o)
		return r.ok ? { ok: true, result: [...r.result].sort(bySchemaName) } : r
	}

	async listTriggers(o: MetaOpts & { schema?: string; table?: string } = {}): Promise<TResult<TriggerInfo[], TDbError>> {
		const r = await this._catalog.listTriggers(this._db, o)
		return r.ok ? { ok: true, result: [...r.result].sort(bySchemaName) } : r
	}

	async listSequences(o: MetaOpts & { schema?: string } = {}): Promise<TResult<SequenceRef[], TDbError>> {
		const r = await this._catalog.listSequences(this._db, o)
		return r.ok ? { ok: true, result: [...r.result].sort(bySchemaName) } : r
	}
}
