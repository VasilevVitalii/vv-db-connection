import { test } from 'node:test'
import assert from 'node:assert/strict'
import oracledb from 'oracledb'
import { OraAdapter } from '../src/db/adapters/ora'
import type { TConnOra } from '../src/db/connection'

// Bound the wait for execStream() to settle. Both scenarios exercise failure branches of
// the stream (a throwing fetch / a throwing close), so an adapter regression that leaves
// the stream promise unsettled must fail with a clear message instead of hanging the suite.
async function within(p: Promise<unknown>, ms: number, what: string): Promise<void> {
	let timer: ReturnType<typeof setTimeout> | undefined
	try {
		await Promise.race([
			p,
			new Promise<never>((_, reject) => {
				timer = setTimeout(() => reject(new Error(`timed out waiting for ${what}`)), ms)
			}),
		])
	} finally {
		if (timer) clearTimeout(timer)
	}
}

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
	await within(adapter.execStream('BEGIN NULL; END;', [], (e) => events.push(e)), 5_000, 'execStream to settle after a failing fetch')

	assert.deepEqual(closed, [0, 1, 2], 'the failing set and every set behind it must be closed')
	const fin = events.find((e) => e.kind === 'finish')
	assert.ok(fin, 'the call must still end with exactly one finish')
	assert.equal(events.filter((e) => e.kind === 'finish').length, 1)
	assert.equal(fin.error?.kind, 'query')
	assert.equal(fin.error?.message, 'fetch boom', 'the original fetch error must not be replaced by a close() error')
})

// A close() that rejects AFTER a successful getRows() is a different failure branch than
// the getRows() throw above: the rows were read fine, but the cursor could not be closed.
// That close error must surface as the single finish (not be swallowed by the safety-net
// cleanup of the sets still open behind it), and every remaining set must still get its
// close() attempt so no cursor leaks.
test('ora: a close() rejection after a successful fetch becomes the single finish and closes the remaining sets', async (t) => {
	const closed: number[] = []
	const items = [
		{
			metaData: [{ name: 'A', dbTypeName: 'NUMBER' }],
			getRows: async (): Promise<unknown[]> => [],
			// The first set's close() rejects: the failure must become the finish error,
			// not be masked by the best-effort cleanup of the sets behind it.
			close: async (): Promise<void> => { closed.push(0); throw new Error('close boom') },
		},
		{
			metaData: [{ name: 'B', dbTypeName: 'NUMBER' }],
			getRows: async (): Promise<unknown[]> => [],
			close: async (): Promise<void> => { closed.push(1) },
		},
		{
			metaData: [{ name: 'C', dbTypeName: 'NUMBER' }],
			getRows: async (): Promise<unknown[]> => [],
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
	await within(adapter.execStream('BEGIN NULL; END;', [], (e) => events.push(e)), 5_000, 'execStream to settle after a failing close')

	// The remaining sets (1 and 2) must each get a close attempt; the failing set 0 is
	// closed here and once more by the safety net (it never entered the closed-cursor set).
	assert.ok(closed.includes(1), 'the second set must still get a close() attempt')
	assert.ok(closed.includes(2), 'the third set must still get a close() attempt')
	const fin = events.find((e) => e.kind === 'finish')
	assert.ok(fin, 'the call must still end with exactly one finish')
	assert.equal(events.filter((e) => e.kind === 'finish').length, 1)
	assert.equal(fin.error?.kind, 'query')
	assert.equal(fin.error?.message, 'close boom', 'the close() error must become the finish, not be replaced or swallowed')
})
