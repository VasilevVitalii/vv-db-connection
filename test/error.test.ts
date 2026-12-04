import { test } from 'node:test'
import assert from 'node:assert/strict'
import sql from 'mssql'
import { DbConnection } from '../src/index'
import { toDbError, isDbError, abortError, StreamAbort } from '../src/db/helpers'
import type { TConnMssql } from '../src/db/connection'
import type { TDbError } from '../src/db/types'

// A connection that is never actually opened: the cases below end before the adapter
// touches the network, so the fields only need to satisfy the type.
const mssql: TConnMssql = {
	kind: 'mssql',
	server: '127.0.0.1',
	auth: { kind: 'mssql', user: 'u', password: 'p' },
}

test('toDbError keeps the driver code (code / number / sqlState) and the kind', () => {
	assert.deepEqual(
		toDbError({ message: 'boom', code: '23505' }, 'query'),
		{ message: 'boom', code: '23505', kind: 'query' },
	)
	assert.deepEqual(
		toDbError({ message: 'deadlock', number: 1205 }, 'query'),
		{ message: 'deadlock', code: '1205', kind: 'query' },
	)
	assert.deepEqual(
		toDbError({ message: 'ora', sqlState: '72000' }, 'query'),
		{ message: 'ora', code: '72000', kind: 'query' },
	)
})

test('toDbError prefers the SQL Server number over the mssql driver class code', () => {
	assert.deepEqual(
		toDbError({ message: 'deadlock', code: 'EREQUEST', number: 1205 }, 'query'),
		{ message: 'deadlock', code: '1205', kind: 'query' },
	)
	assert.deepEqual(
		toDbError({ message: 'unique violation', code: 'EREQUEST', number: 2627 }, 'query'),
		{ message: 'unique violation', code: '2627', kind: 'query' },
	)
})

test('toDbError keeps the mssql driver code when there is no number (connection error)', () => {
	assert.deepEqual(
		toDbError({ message: 'timeout', code: 'ETIMEOUT' }, 'connect'),
		{ message: 'timeout', code: 'ETIMEOUT', kind: 'connect' },
	)
})

test('toDbError keeps the Firebird gdscode', () => {
	assert.deepEqual(
		toDbError({ message: 'Dynamic SQL Error', gdscode: 335544569 }, 'query'),
		{ message: 'Dynamic SQL Error', code: '335544569', kind: 'query' },
	)
})

test('toDbError falls back to String(err) and a synthetic code when there is no message', () => {
	assert.deepEqual(
		toDbError('plain string', 'connect'),
		{ message: 'plain string', kind: 'connect', code: 'UNKNOWN' },
	)
	assert.deepEqual(
		toDbError(undefined, 'connect'),
		{ message: 'undefined', kind: 'connect', code: 'UNKNOWN' },
	)
})

test('a code-less toDbError result is still recognized as a TDbError', () => {
	// A driver that throws a bare string/object yields no code and no stack; the synthetic
	// code keeps isDbError() from re-labelling the query error as a user throw when it
	// bubbles through the transaction callback.
	const r = toDbError('bare string', 'query')
	assert.equal(isDbError(r), true)
	assert.equal(r.kind, 'query')
})

test('exec with an already-aborted signal ends as aborted without touching the database', async (t) => {
	let connects = 0
	t.mock.method(sql.ConnectionPool.prototype, 'connect', function (this: sql.ConnectionPool) {
		connects += 1
		return Promise.resolve(this)
	})
	const db = new DbConnection(mssql)
	const controller = new AbortController()
	controller.abort(new Error('caller cancelled'))
	const r = await db.exec('SELECT 1', [], { signal: controller.signal })
	assert.equal(r.ok, false)
	if (!r.ok) {
		assert.equal(r.error.kind, 'aborted')
		assert.equal(r.error.message, 'caller cancelled')
	}
	assert.equal(connects, 0, 'an already-aborted exec must not start a connection')
})

test('execStream with an already-aborted signal emits a single aborted finish', async (t) => {
	let connects = 0
	t.mock.method(sql.ConnectionPool.prototype, 'connect', function (this: sql.ConnectionPool) {
		connects += 1
		return Promise.resolve(this)
	})
	const db = new DbConnection(mssql)
	const controller = new AbortController()
	controller.abort(new Error('cancelled'))
	const events: string[] = []
	let error: { kind?: string; message?: string } = {}
	await db.execStream('SELECT 1', [], (ev) => {
		if (ev.kind === 'finish') { events.push('finish'); error = ev.error ?? {} }
		else events.push(ev.kind)
	}, { signal: controller.signal })
	assert.deepEqual(events, ['finish'])
	assert.equal(error.kind, 'aborted')
	assert.equal(error.message, 'cancelled')
	assert.equal(connects, 0, 'an already-aborted execStream must not start a connection')
})

// review4 §3.1: TDbError is a plain object, not an Error, so it carries no stack by
// default. A driver Error is the one input that has one - forward it so a caller can
// see where the failure came from, without widening TDbError into an Error subclass.
test('toDbError forwards the stack of a real Error', () => {
	const err = new Error('boom')
	assert.equal(toDbError(err, 'query').stack, err.stack)
})

test('toDbError leaves stack unset for a non-Error input', () => {
	assert.equal('stack' in toDbError({ message: 'boom', code: '23505' }, 'query'), false)
})

test('abortError forwards the stack of a real Error reason', () => {
	const reason = new Error('cancelled')
	const mapped = abortError(reason)
	assert.equal(mapped.kind, 'aborted')
	assert.equal(mapped.message, 'cancelled')
	assert.equal(mapped.stack, reason.stack)
})

test('abortError leaves stack unset for a non-Error reason', () => {
	assert.equal('stack' in abortError('cancelled'), false)
})

// review12 §2.3: an Error whose `stack` was set to undefined must not surface an
// explicit `stack: undefined` key - abortError spreads the stack only when present.
test('abortError does not surface an explicit stack:undefined for an Error without a stack', () => {
	const reason = new Error('cancelled')
	;(reason as { stack?: string }).stack = undefined
	const mapped = abortError(reason)
	assert.equal(mapped.kind, 'aborted')
	assert.equal(mapped.message, 'cancelled')
	assert.equal('stack' in mapped, false)
})

// DbConnection.finishEarly() used to abort its internal stream signal with a bare
// `new Error(message)`: the failure's identity was lost, so an adapter (or any other
// subscriber) mapping the reason back through abortError() read a timeout as a generic
// 'aborted' error. The reason now carries the TDbError that was already reported.
test('abortError returns the TDbError carried by a StreamAbort reason', () => {
	const timeout: TDbError = { message: 'TIMEOUT', kind: 'timeout', code: 'TIMEOUT' }
	const mapped = abortError(new StreamAbort(timeout))
	assert.deepEqual(mapped, timeout)
	assert.equal(mapped.kind, 'timeout')

	const query: TDbError = { message: 'consumer boom', kind: 'query', code: 'X' }
	assert.deepEqual(abortError(new StreamAbort(query)), query)
})

// A reason whose toString() throws must not turn error normalisation into a new throw:
// toDbError/abortError run inside driver abort handlers and .then() rejection paths, where
// a throw would escape as an unhandled rejection instead of the TResult the caller expects.
test('toDbError does not throw when String(err) throws (toString throws)', () => {
	const hostile = { toString(): string { throw new Error('nope') } }
	const r = toDbError(hostile, 'query')
	assert.equal(r.kind, 'query')
	assert.equal(r.message, 'unknown error')
	assert.equal(r.code, 'UNKNOWN')
})

test('abortError does not throw when String(reason) throws (toString throws)', () => {
	const hostile = { toString(): string { throw new Error('nope') } }
	const r = abortError(hostile)
	assert.equal(r.kind, 'aborted')
	assert.equal(r.code, 'ABORTED')
})

// scan-0002 #1: `instanceof` against a reason with a throwing getPrototypeOf trap (a hostile
// Proxy) must not turn the abort handler itself into a throw - abortError falls back to a
// non-throwing abortedError and reports the generic aborted error.
test('abortError does not throw when the reason has a throwing getPrototypeOf trap', () => {
	const hostile = new Proxy({}, { getPrototypeOf: () => { throw new Error('proxy boom') } })
	const r = abortError(hostile)
	assert.equal(r.kind, 'aborted')
	assert.equal(r.code, 'ABORTED')
})
