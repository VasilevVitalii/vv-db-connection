import { test } from 'node:test'
import type { TestContext } from 'node:test'
import assert from 'node:assert/strict'
import { EventEmitter } from 'node:events'
import { Pool, Query, type PoolClient } from 'pg'
import { PgAdapter } from '../src/db/adapters/pg'
import type { TConnPg } from '../src/db/connection'

type Ssl = { rejectUnauthorized?: boolean; ca?: string } | undefined

interface SslProbe {
	captured: Ssl
	connects: number
	successfulFinishes: number
}

const base = (): TConnPg => ({ kind: 'pg', host: 'h', database: 'd', user: 'u', password: 'p' })

// The observable contract is the ssl object handed to the driver pool, not the private
// _sslConfig(): a test that reads the private method still passes if _clientConfig()
// stops forwarding its result to `new Pool(...)`, and breaks on a harmless rename.
// Capture the field the pool actually receives through a public execStream() call. The
// probe also records how many times connect() ran and whether the run completed with a
// successful finish, so a test can tell "no ssl" apart from "the flow never reached
// Pool.connect()" and confirm the capture came from a real, completed run.
async function sslOf(t: TestContext, cfg: TConnPg): Promise<SslProbe> {
	let captured: Ssl = undefined
	let connects = 0
	let successfulFinishes = 0
	t.mock.method(Pool.prototype, 'connect', function (this: Pool) {
		connects += 1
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
	await adapter.execStream('SELECT 1', [], (e) => { if (e.kind === 'finish' && !e.error) successfulFinishes += 1 })
	return { captured, connects, successfulFinishes }
}

// Verify the capture is trustworthy before asserting on it: connect() ran exactly once
// and the run produced exactly one successful finish. Otherwise `captured === undefined`
// could just mean the flow never reached the pool (a false pass for "no ssl").
function assertSslProbe(probe: SslProbe, expected: Ssl): void {
	assert.equal(probe.connects, 1, 'connect() must be called exactly once')
	assert.equal(probe.successfulFinishes, 1, 'exactly one successful finish must be emitted')
	assert.deepEqual(probe.captured, expected)
}

// review: _sslConfig had no unit test; a flipped rejectUnauthorized silently changes the
// TLS protection level (ssl: true must skip verification, while an explicit
// trustServerCertificate: false must verify), and a dropped ca silently un-pins the CA.
test('pg: ssl true disables certificate verification', async (t) => {
	assertSslProbe(await sslOf(t, { ...base(), ssl: true }), { rejectUnauthorized: false })
})

test('pg: trustServerCertificate inverts into rejectUnauthorized and ca is passed through', async (t) => {
	assertSslProbe(await sslOf(t, { ...base(), ssl: { trustServerCertificate: true } }), { rejectUnauthorized: false })
	assertSslProbe(await sslOf(t, { ...base(), ssl: { trustServerCertificate: false, ca: 'PEM' } }), { rejectUnauthorized: true, ca: 'PEM' })
	// No trustServerCertificate flag at all means "verify" (the safe default of the map).
	assertSslProbe(await sslOf(t, { ...base(), ssl: { ca: 'PEM' } }), { rejectUnauthorized: true, ca: 'PEM' })
})

test('pg: no ssl means no ssl config', async (t) => {
	assertSslProbe(await sslOf(t, base()), undefined)
})
