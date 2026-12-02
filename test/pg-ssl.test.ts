import { test } from 'node:test'
import assert from 'node:assert/strict'
import { PgAdapter } from '../src/db/adapters/pg'
import type { TConnPg } from '../src/db/connection'

type Ssl = { rejectUnauthorized?: boolean; ca?: string } | undefined
const sslOf = (cfg: TConnPg): Ssl =>
	(new PgAdapter(cfg) as unknown as { _sslConfig: () => Ssl })._sslConfig()

const base = (): TConnPg => ({ kind: 'pg', host: 'h', database: 'd', user: 'u', password: 'p' })

// review: _sslConfig had no unit test; a flipped rejectUnauthorized silently changes the
// TLS protection level (ssl: true must skip verification, while an explicit
// trustServerCertificate: false must verify), and a dropped ca silently un-pins the CA.
test('pg: ssl true disables certificate verification', () => {
	assert.deepEqual(sslOf({ ...base(), ssl: true }), { rejectUnauthorized: false })
})

test('pg: trustServerCertificate inverts into rejectUnauthorized and ca is passed through', () => {
	assert.deepEqual(sslOf({ ...base(), ssl: { trustServerCertificate: true } }), { rejectUnauthorized: false })
	assert.deepEqual(
		sslOf({ ...base(), ssl: { trustServerCertificate: false, ca: 'PEM' } }),
		{ rejectUnauthorized: true, ca: 'PEM' },
	)
	// No trustServerCertificate flag at all means "verify" (the safe default of the map).
	assert.deepEqual(sslOf({ ...base(), ssl: { ca: 'PEM' } }), { rejectUnauthorized: true, ca: 'PEM' })
})

test('pg: no ssl means no ssl config', () => {
	assert.equal(sslOf(base()), undefined)
})
