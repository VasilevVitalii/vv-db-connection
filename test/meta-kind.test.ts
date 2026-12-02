import { test } from 'node:test'
import assert from 'node:assert/strict'
import { DbConnection } from '../src/index'
import { baseTypeName, typeCategory } from '../src/meta/common'
import type { TConnectionParam, TDbKind } from '../src/db/connection'
import type { TDbError, TResult } from '../src/db/types'

const unsupported = { kind: 'unknown' } as unknown as TConnectionParam
const assertConnect = (r: TResult<unknown, TDbError>): void => {
	assert.equal(r.ok, false)
	if (!r.ok) assert.equal(r.error.kind, 'connect')
}

// review: DbConnection accepts a connection with an unknown kind at runtime, and the
// catalog lookup has no entry for it. db.meta.* must answer through the same TResult
// contract as exec/version/ping ({ ok: false, kind: 'connect' }) instead of throwing a
// TypeError out of the lookup. Every method of CatalogAdapter is checked here, so the
// unsupportedCatalog stub cannot drift from the interface when a method is added.
test('meta: an unknown connection kind answers through TResult instead of throwing', async () => {
	const db = new DbConnection(unsupported)
	assertConnect(await db.meta.listSchemas())
	assertConnect(await db.meta.listTables())
	assertConnect(await db.meta.listViews())
	assertConnect(await db.meta.describeTable({ table: 't' }))
	assertConnect(await db.meta.listForeignKeys())
	assertConnect(await db.meta.listIndexes({ table: 't' }))
	assertConnect(await db.meta.listConstraints({ table: 't' }))
	assertConnect(await db.meta.listRoutines())
	assertConnect(await db.meta.listTriggers())
	assertConnect(await db.meta.listSequences())
})

// Same class as the catalog lookup: an unknown kind must not make the classifier return
// undefined (a column's typeCategory is typed, never optional).
test('typeCategory: an unknown kind answers other, not undefined', () => {
	assert.equal(typeCategory('unknown' as unknown as TDbKind, 'int4'), 'other')
})

// The comment promised "lower-cased name without the length"; the implementation used to
// keep "(20)" and the comment, not the code, told the truth.
test('baseTypeName: lower-cases the base name and drops the length suffix', () => {
	assert.equal(baseTypeName(' NVARCHAR(20) '), 'nvarchar')
	assert.equal(baseTypeName('Numeric(10,2)'), 'numeric')
	assert.equal(baseTypeName('INT'), 'int')
})
