import { test } from 'node:test'
import assert from 'node:assert/strict'
import { buildPoolConfig, MssqlAdapter } from '../src/db/adapters/mssql'

type Opts = { encrypt?: boolean; trustServerCertificate?: boolean; cryptoCredentialsDetails?: { ca?: string } }
const optsOf = (cfg: ReturnType<typeof buildPoolConfig>): Opts => (cfg.options ?? {}) as unknown as Opts

// review: buildPoolConfig had no unit test. A wrong key here (a forgotten requestTimeout: 0,
// a mistyped ntlm option, a dropped ca) breaks every query and is invisible without a
// database, so the object itself is pinned.
test('mssql: buildPoolConfig disables the driver timeout and keeps TLS off by default', () => {
	const cfg = buildPoolConfig({ kind: 'mssql', server: 'srv', auth: { kind: 'mssql', user: 'u', password: 'p' } })
	assert.equal(cfg.server, 'srv')
	// port is left to tedious's own default (1433) and omitted so a named instance in
	// server (host/instance) is not broken: tedious throws when both port and
	// instanceName are set.
	assert.equal(cfg.port, undefined)
	assert.equal(cfg.database, undefined)
	assert.equal(cfg.user, 'u')
	assert.equal(cfg.password, 'p')
	assert.equal(cfg.requestTimeout, 0, 'the silence deadlines own the timeouts, not the driver')
	assert.equal(cfg.connectionTimeout, undefined)
	assert.equal(cfg.pool, undefined)
	assert.equal(optsOf(cfg).encrypt, false)
	assert.equal(optsOf(cfg).trustServerCertificate, false)
	assert.equal(optsOf(cfg).cryptoCredentialsDetails, undefined)
	assert.equal((cfg as { authentication?: unknown }).authentication, undefined)
})

test('mssql: buildPoolConfig maps connectTimeout, ca and the TLS flags', () => {
	const cfg = buildPoolConfig({
		kind: 'mssql',
		server: 'srv',
		database: 'd',
		connectTimeout: 5000,
		trustServerCertificate: true,
		encrypt: true,
		ca: 'PEM',
		auth: { kind: 'mssql', user: 'u', password: 'p' },
	})
	assert.equal(cfg.database, 'd')
	assert.equal(cfg.connectionTimeout, 5000)
	assert.deepEqual(cfg.pool, { acquireTimeoutMillis: 5000, createTimeoutMillis: 5000 })
	assert.equal(optsOf(cfg).encrypt, true)
	assert.equal(optsOf(cfg).trustServerCertificate, true)
	assert.equal(optsOf(cfg).cryptoCredentialsDetails?.ca, 'PEM')
})

test('mssql: buildPoolConfig uses the ntlm authentication block, not user/password', () => {
	const cfg = buildPoolConfig({ kind: 'mssql', server: 'srv', auth: { kind: 'ntlm', domain: 'DOM', user: 'u', password: 'p' } })
	const auth = (cfg as { authentication?: { type?: string; options?: Record<string, string> } }).authentication
	assert.equal(auth?.type, 'ntlm')
	assert.deepEqual(auth?.options, { domain: 'DOM', userName: 'u', password: 'p' })
	assert.equal(cfg.user, undefined)
	assert.equal(cfg.password, undefined)
})

// #8: a named instance resolves its own port via SQL Browser, so an explicit port
// alongside it is contradictory. tedious would throw 'Port and instanceName are mutually
// exclusive' (or silently drop the port) — the adapter rejects it up front with a clear
// TypeError, before any driver code runs.
test('mssql: buildPoolConfig rejects a named instance combined with an explicit port', () => {
	assert.throws(
		() => buildPoolConfig({ kind: 'mssql', server: 'host\\inst', port: 1433, auth: { kind: 'mssql', user: 'u', password: 'p' } }),
		/cannot be combined with an explicit port/,
	)
	// A plain host with a port, and a named instance without one, are both fine.
	assert.doesNotThrow(() => buildPoolConfig({ kind: 'mssql', server: 'host', port: 1433, auth: { kind: 'mssql', user: 'u', password: 'p' } }))
	assert.doesNotThrow(() => buildPoolConfig({ kind: 'mssql', server: 'host\\inst', auth: { kind: 'mssql', user: 'u', password: 'p' } }))
})

test('mssql: the adapter rejects a named instance + port at construction', () => {
	assert.throws(
		() => new MssqlAdapter({ kind: 'mssql', server: 'host\\inst', port: 1433, auth: { kind: 'mssql', user: 'u', password: 'p' } }),
		/cannot be combined with an explicit port/,
	)
})
