import { test } from 'node:test'
import type { TestContext } from 'node:test'
import assert from 'node:assert/strict'
import { EventEmitter } from 'node:events'
import { Pool, Query, type PoolClient } from 'pg'
import { PgAdapter } from '../src/db/adapters/pg'
import type { TConnPg } from '../src/db/connection'

type Ssl = { rejectUnauthorized?: boolean; ca?: string } | undefined

const base = (): TConnPg => ({ kind: 'pg', host: 'h', database: 'd', user: 'u', password: 'p' })

// The observable contract is the ssl object handed to the driver pool, not the private
// _sslConfig(): a test that reads the private method still passes if _clientConfig()
// stops forwarding its result to `new Pool(...)`, and breaks on a harmless rename.
// Capture the field the pool actually receives through a public execStream() call.
async function sslOf(t: TestContext, cfg: TConnPg): Promise<Ssl> {
	let captured: Ssl = undefined
	t.mock.method(Pool.prototype, 'connect', function (this: Pool) {
		captured = (this as unknown as { options: { ssl: Ssl } }).options.ssl
		const fakeClient = Object.assign(new EventEmitter(), {
			release: (): void => {},
			query: (arg: unknown): unknown => {
				if (arg instanceof Query) {
					queueMicrotask(() => arg.emit('end', { fields: [], rowCount: null, command: 'SELECT' }))
					return arg
				}
				return Promise.resolve({ fields: [], rows: [], rowCount: null })
			},
		})
		return Promise.resolve(fakeClient as unknown as PoolClient)
	})
	const adapter = new PgAdapter(cfg)
	await adapter.execStream('SELECT 1', [], () => {})
	return captured
}

// review: _sslConfig had no unit test; a flipped rejectUnauthorized silently changes the
// TLS protection level (ssl: true must skip verification, while an explicit
// trustServerCertificate: false must verify), and a dropped ca silently un-pins the CA.
test('pg: ssl true disables certificate verification', async (t) => {
	assert.deepEqual(await sslOf(t, { ...base(), ssl: true }), { rejectUnauthorized: false })
})

test('pg: trustServerCertificate inverts into rejectUnauthorized and ca is passed through', async (t) => {
	assert.deepEqual(await sslOf(t, { ...base(), ssl: { trustServerCertificate: true } }), { rejectUnauthorized: false })
	assert.deepEqual(
		await sslOf(t, { ...base(), ssl: { trustServerCertificate: false, ca: 'PEM' } }),
		{ rejectUnauthorized: true, ca: 'PEM' },
	)
	// No trustServerCertificate flag at all means "verify" (the safe default of the map).
	assert.deepEqual(await sslOf(t, { ...base(), ssl: { ca: 'PEM' } }), { rejectUnauthorized: true, ca: 'PEM' })
})

test('pg: no ssl means no ssl config', async (t) => {
	assert.equal(await sslOf(t, base()), undefined)
})
