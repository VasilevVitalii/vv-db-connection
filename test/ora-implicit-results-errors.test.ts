import { test } from 'node:test'
import assert from 'node:assert/strict'
import oracledb from 'oracledb'
import { OraAdapter } from '../src/db/adapters/ora'
import type { TConnOra } from '../src/db/connection'

// review: the failure branch of readImplicitResults (getRows()/close() throwing mid-way)
// had no test at all - only the happy path and the abort branch closing res.resultSet were
// covered. A failure while reading one implicit ResultSet must close that set AND every set
// still open behind it (an unclosed ResultSet keeps its cursor and the connection busy),
// and the original fetch error must surface instead of being replaced by a close() error.
test('ora: a failing implicit-ResultSet fetch closes every set and keeps the original error', async (t) => {
	const closed: number[] = []
	const items = [
		{
			metaData: [{ name: 'A', dbTypeName: 'NUMBER' }],
			getRows: async (): Promise<unknown[]> => { throw new Error('fetch boom') },
			close: async (): Promise<void> => { closed.push(0) },
		},
		{
			metaData: [{ name: 'B', dbTypeName: 'NUMBER' }],
			getRows: async (): Promise<unknown[]> => [{ B: 1 }],
			// A throwing close() must not mask the original fetch error.
			close: async (): Promise<void> => { closed.push(1); throw new Error('close boom') },
		},
		{
			metaData: [{ name: 'C', dbTypeName: 'NUMBER' }],
			getRows: async (): Promise<unknown[]> => [{ C: 1 }],
			close: async (): Promise<void> => { closed.push(2) },
		},
	]
	const fakeConn = {
		break: () => Promise.resolve(),
		close: () => Promise.resolve(),
		queryStream: () => { throw new Error('not a row query') },
		execute: async () => ({ rowsAffected: 0, implicitResults: items, outBinds: undefined }),
	}
	t.mock.method(oracledb, 'createPool', () => Promise.resolve({ getConnection: async () => fakeConn, close: async () => {} }))

	const adapter = new OraAdapter({ kind: 'ora', host: 'h', port: 1521, service: 's', user: 'u', password: 'p' } as TConnOra)
	const events: { kind: string; error?: { kind?: string; message?: string } }[] = []
	await adapter.execStream('BEGIN NULL; END;', [], (e) => events.push(e))

	assert.deepEqual(closed, [0, 1, 2], 'the failing set and every set behind it must be closed')
	const fin = events.find((e) => e.kind === 'finish')
	assert.ok(fin, 'the call must still end with exactly one finish')
	assert.equal(events.filter((e) => e.kind === 'finish').length, 1)
	assert.equal(fin.error?.kind, 'query')
	assert.equal(fin.error?.message, 'fetch boom', 'the original fetch error must not be replaced by a close() error')
})
