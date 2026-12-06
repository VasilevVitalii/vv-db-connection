import { createRequire } from 'node:module'
import { constants as bufferConstants } from 'node:buffer'
import * as Firebird from 'node-firebird'
import Connection from 'node-firebird/lib/wire/connection'
import Const from 'node-firebird/lib/wire/const'
import { parseRecordCounts } from 'node-firebird/lib/wire/xsqlvar'
import type Transaction from 'node-firebird/lib/wire/transaction'
import type { IDbAdapterInternal, TDbCol, TDbError, TDbParam, TDbStreamEvent, TDbTxCb, TDbTxResult } from '../types'
import type { TConnFb } from '../connection'
import type { TResult } from '../../tresult'
import { mapPlaceholders, maskBlockComments, lineCommentEnd, SQL_ATOM_FB } from '../placeholders'
import { toDbError, isDbError, withTxTimeout, abortError, commitAbortedError, assertTimeoutMs, onAbort as addAbortListener } from '../helpers'

// ---- monkey-patch: node-firebird@2 leaks the TCP socket on a failed attach ----
// Connection.attach() answers an attach error with doError(err, cb) and never
// disconnects, and the Firebird server does not close the connection after a
// failed op_attach either - so a failed attach (bad credentials, wrong path, DB
// down) leaves a live socket behind. A long-running process then leaks file
// descriptors up to EMFILE, and short-lived scripts/tests never exit. The driver
// does not hand the connection out on the error path, so this is patched at the
// prototype, with the same teardown dropConnection() uses. The driver version is
// pinned in package.json exactly because of this patch; re-check `Connection.attach`
// and the teardown fields on any driver upgrade (see the Firebird note in the README).
type FbConnInternal = {
	_isDetach?: boolean
	_retry_connection_id?: ReturnType<typeof setTimeout>
	_socket?: { destroy?: () => void } | null
}
type FbAttachFn = (
	this: FbConnInternal,
	options: unknown,
	callback?: (err: unknown, ret: unknown) => void,
	db?: unknown,
) => unknown

const fbAttachProto = Connection.prototype as unknown as { attach: FbAttachFn & { __vvPatched?: true } }
if (!fbAttachProto.attach.__vvPatched) {
	const origAttach = fbAttachProto.attach
	const patched = function (this: FbConnInternal, options: unknown, callback?: (err: unknown, ret: unknown) => void, db?: unknown): unknown {
		const self = this
		return origAttach.call(this, options, function (err: unknown, ret: unknown): void {
			if (err) {
				// Mark the close as wanted (skips the driver's self-reconnect) and
				// rip the socket so the descriptor is released at once.
				try {
					self._isDetach = true
					clearTimeout(self._retry_connection_id)
					self._socket?.destroy?.()
				} catch { /* cleanup must never mask the attach error */ }
			}
			if (callback) callback(err, ret)
		}, db)
	} as FbAttachFn & { __vvPatched?: true }
	patched.__vvPatched = true
	fbAttachProto.attach = patched
}

// node-firebird assigns the in-flight Connection to `exports.connection` inside
// attach(); an `import * as` namespace is a snapshot of the CJS exports and does
// not see that late assignment, so reach it through a live require instead. attach()
// is reached the same way so tests can substitute it and the connection race is
// observable; it is the very same function as Firebird.attach at require time.
const fbLive = createRequire(import.meta.url)('node-firebird') as {
	connection?: FbConnInternal
	attach: typeof Firebird.attach
}


// Firebird reports each column's type as a numeric SQL code; map it back to the
// driver's type name ('VARYING', 'INT64', ...) for TDbCol.kind - the same names the
// driver's own withMeta fields deliver. SQL_TYPES is the public name -> code table.
const FB_TYPE_NAME: Record<number, string> = {}
for (const [key, code] of Object.entries(Firebird.SQL_TYPES)) {
	FB_TYPE_NAME[code] = key.replace(/^SQL_(TYPE_)?/, '')
}

// The describe metadata of one output column, as node-firebird exposes it on
// statement.output after prepare.
type FbColMeta = {
	type: number
	subType?: number
	scale?: number
	length?: number
	nativeLength?: number
	field?: string
	alias?: string
}

function fbSchema(output: FbColMeta[]): TDbCol[] {
	return output.map((m) => {
		const col: TDbCol = {
			name: m.alias ?? m.field ?? '',
			kind: FB_TYPE_NAME[m.type] ?? String(m.type),
		}
		const len = m.nativeLength ?? m.length
		if (len !== undefined) col.len = len
		if (m.scale !== undefined) col.scale = m.scale
		return col
	})
}


// Firebird's alternative string literal q'...' (the same syntax Oracle uses): q'{...}',
// q'[...]', q'(...)' or q'<...>' close on the matching bracket, and q'X...X' closes on the
// same single delimiter X. The closer of a paired form is the bracket immediately followed
// by the quote, so the bracket alone may appear inside the text (q'{a}b' is "a}b").
// Returns the index just past the closing quote, or -1 when no q-quote starts at i.
function qQuoteEnd(sql: string, i: number): number {
	const q = sql[i]
	if ((q !== 'q' && q !== 'Q') || sql[i + 1] !== "'" || /[\w$\u{80}-\u{10FFFF}]/u.test(sql[i - 1] ?? '')) return -1
	const open = sql[i + 2]
	if (open === undefined) return -1
	// A paired bracket closes on its mirror; any other single-character delimiter closes
	// on that same character. The delimiter is one whole code point, so an astral char
	// (a UTF-16 surrogate pair) is read as a unit and never leaves a half-unit that would
	// fail to line up with the closing quote (matching the u-flag Q_QUOTE_FB used by the
	// mask and map passes).
	let closeCp: number
	if (open === '[') closeCp = 0x5d // ']'
	else if (open === '{') closeCp = 0x7d // '}'
	else if (open === '(') closeCp = 0x29 // ')'
	else if (open === '<') closeCp = 0x3e // '>'
	else closeCp = sql.codePointAt(i + 2) ?? -1
	if (closeCp < 0) return -1
	const close = String.fromCodePoint(closeCp)
	let j = i + 2 + close.length
	while (j < sql.length) {
		if (sql.codePointAt(j) === closeCp && sql[j + close.length] === "'") return j + close.length + 1
		j++
	}
	return sql.length // unterminated: swallow the rest so nothing after it is misparsed
}

// Skips one SQL atom starting at index i - a string literal, quoted identifier, line
// comment or block comment - and returns the index just past it, or -1 when no atom starts
// at i. Firebird (and SQL Server) nest block comments, so a flat `/*...*/` stop at the
// first */ would cut an outer comment short and expose its tail as code; the block-comment
// branch here balances /* against */ instead.
function skipSqlAtom(sql: string, i: number, skip?: (s: string, i: number) => number): number {
	const c = sql[i]
	const q = qQuoteEnd(sql, i)
	if (q >= 0) return q
	if (c === "'") {
		i++
		while (i < sql.length) {
			if (sql[i] === "'") {
				if (sql[i + 1] === "'") { i += 2; continue }
				return i + 1
			}
			i++
		}
		return sql.length
	}
	if (c === '"') {
		i++
		while (i < sql.length) {
			if (sql[i] === '"') {
				if (sql[i + 1] === '"') { i += 2; continue }
				return i + 1
			}
			i++
		}
		return sql.length
	}
	if (c === '-' && sql[i + 1] === '-') {
		return lineCommentEnd(sql, i)
	}
	if (c === '/' && sql[i + 1] === '*') {
		let depth = 1
		let j = i + 2
		while (j < sql.length && depth > 0) {
			if (sql[j] === '/' && sql[j + 1] === '*') { depth++; j += 2; continue }
			if (sql[j] === '*' && sql[j + 1] === '/') { depth--; j += 2; continue }
			j++
		}
		return j
	}
	// A masked block comment token from buildQuery's maskBlockComments pre-pass. The
	// token is `<sep><idx><sep>`; `skip` is the masker's own closure, so only a token
	// whose index the masker actually recorded (with its exact separator) is skipped.
	if (skip) {
		const masked = skip(sql, i)
		if (masked >= 0) return masked
	}
	return -1
}

// Index of the AS that closes the header of an EXECUTE BLOCK, or -1. Both lists the
// header may carry - the input parameters and RETURNS - are parenthesized, so the AS
// we want is the first one outside any parentheses, and outside literals and comments
// (block comments nesting included). Exported for its unit test (the "as declare
// variable ..." header shape below is the regression it guards).
export function execBlockBodyAt(query: string, skip?: (s: string, i: number) => number): number {
	// EXECUTE and BLOCK may be separated by comments and whitespace, not just blanks
	// ("/* c */ EXECUTE /* c */ BLOCK ..." is still an EXECUTE BLOCK).
	if (!hasExecuteBlockHeader(query, skip)) return -1
	let depth = 0
	let i = 0
	while (i < query.length) {
		// Skip a SQL atom BEFORE reading parentheses: a '(' or ')' inside a string literal,
		// quoted identifier, comment or masked-comment token in the header must not move the
		// depth, or a ')' inside a literal would close the header's own parenthesis and the
		// body AS would be misread as still inside the header (its :name then rewritten as a
		// parameter). Only parentheses in real code change the depth.
		const j = skipSqlAtom(query, i, skip)
		if (j >= 0) { i = j; continue }
		const c = query[i]
		if (c === '(') { depth++; i++; continue }
		if (c === ')') { depth--; i++; continue }
		if (depth === 0 && (c === 'A' || c === 'a') && !/[\w]/.test(query[i - 1] ?? '') && /^as\b/i.test(query.slice(i))) return i
		i++
	}
	return -1
}

// Walks SQL atoms (comments, string literals, quoted identifiers) and whitespace to
// check that the query opens with the two header keywords EXECUTE then BLOCK.
function hasExecuteBlockHeader(query: string, skipMasked?: (s: string, i: number) => number): boolean {
	let i = 0
	const skip = (): void => {
		for (;;) {
			while (i < query.length && /\s/.test(query.charAt(i))) i++
			const j = skipSqlAtom(query, i, skipMasked)
			if (j < 0) break
			i = j
		}
	}
	const kw = (word: string): boolean => {
		const re = new RegExp(`^${word}\\b`, 'i')
		const m = re.exec(query.slice(i))
		if (m) { i += m[0].length; return true }
		return false
	}
	skip()
	if (!kw('EXECUTE')) return false
	skip()
	return kw('BLOCK')
}

// Converts :name placeholders to ? (positional) and collects values in order.
// For EXECUTE BLOCK statements only the header is processed - past the AS begins PSQL,
// where :name is a reference to a local variable or to a parameter of the block itself
// and must be left alone. That AS is not always followed by BEGIN: declarations of local
// variables sit between the two, and a header that ends with "as declare variable x"
// used to be missed, which turned every variable reference in the body into a parameter
// nobody had passed and failed the query with "param not found".
// Exported for its unit test - it must never be handed a live attach to be checked.
export function buildQuery(query: string, params: TDbParam[]): { sql: string; values: unknown[] } {
	const values: unknown[] = []
	// The flat SQL_ATOM inside mapPlaceholders stops a block comment at the first */,
	// which would expose the tail of a nested comment (and any :name inside it) as a
	// bind. Mask block comments first (depth-aware, nesting included), recompute the AS
	// boundary on the same masked string so the stop-offset stays aligned, then restore.
	// qQuotes: a Firebird q'...' literal must be skipped too, or a /* inside it is read
	// as a comment. The masker's `skip` closure is passed on so only tokens it actually
	// recorded (with its exact separator) are skipped, not any control character a
	// literal happened to contain.
	const { masked, restore, skip } = maskBlockComments(query, { qQuotes: true })
	const bodyAt = execBlockBodyAt(masked, skip)
	// Index params by name in one pass so each placeholder is a Map lookup, not a
	// rescan of the whole params array (which cost O(placeholders × params)). The
	// index keeps every param under its name; duplicates are only rejected when a
	// placeholder actually resolves to that name, so duplicated params that never
	// appear in the query stay untouched (as before).
	const byName = new Map<string, TDbParam[]>()
	for (const p of params) {
		const list = byName.get(p.name)
		if (list) list.push(p)
		else byName.set(p.name, [p])
	}
	const sql = restore(mapPlaceholders(masked, (name) => {
		// A used name must resolve to exactly one parameter: two params sharing a
		// name would make the index silently pick the first and bind its value while
		// the second is ignored. Reject the ambiguity instead. Only used names are
		// looked up here, so duplicates among params that never appear in the query
		// are left alone.
		const matches = byName.get(name)
		if (matches === undefined || matches.length === 0) throw new Error(`fb: param not found: ${name}`)
		if (matches.length > 1) throw new Error(`fb: ambiguous param name: ${name}`)
		const found = matches[0]!
		if (found.direction !== undefined && found.direction !== 'in') throw new Error(`fb: ${found.direction} parameters are not supported`)
		values.push(found.value)
		return '?'
	}, bodyAt < 0 ? undefined : bodyAt, SQL_ATOM_FB, false, true, skip))
	return { sql, values }
}

// A lost connection must end the query with an error. node-firebird 2 rejects the
// pending operations on a closed socket (so a running query does end), but then still
// schedules a self-reconnect a second later - a fresh attach that nobody asked for and
// nobody tracks, on which the statement handles of the dropped connection are never
// valid. Here the close is seen right after the driver has scheduled that reconnect,
// the timer is cancelled, and the query ends with an error. The "error" and "reconnect"
// events of the database are taken as the same loss. The "error" listener stays for
// good while the query runs: the driver emits it from the socket handler, and without a
// listener the loss is silently swallowed instead of surfacing. The returned cleanup
// detaches all three listeners once the query is done. Today each attach is closed by
// its own query, so the db (and its listeners) is simply garbage-collected, but removing
// them explicitly keeps a future pooled Firebird from accumulating one set per query and
// tripping MaxListeners.
/* eslint-disable @typescript-eslint/no-explicit-any */
function watchConnection(db: Firebird.Database, onLost: (error: TDbError) => void): () => void {
	// The typings leave out that Database is an EventEmitter.
	const events: any = db
	const conn: any   = events.connection
	// A `code` tags these as real database errors: a bare {message, kind} literal would
	// fail isDbError() (no code/stack) and be re-labelled 'user', which breaks the retry
	// contract (query errors are retried, user errors are not).
	const onError = (err: unknown): void => onLost({ message: `fb: connection lost: ${safeErrorDetail(err)}`, kind: 'query', code: 'FB_CONN_LOST' })
	const onReconnect = (): void => onLost({ message: 'fb: connection lost, the driver reattached on its own', kind: 'query', code: 'FB_CONN_LOST' })
	const onClose = (): void => {
		// Set by our own detach at the end of the query - a close that was asked for.
		if (conn._isDetach) return
		clearTimeout(conn._retry_connection_id)
		onLost({ message: 'fb: connection lost', kind: 'query', code: 'FB_CONN_LOST' })
	}
	events.on('error', onError)
	events.on('reconnect', onReconnect)
	conn?._socket?.on('close', onClose)
	return (): void => {
		events.removeListener('error', onError)
		events.removeListener('reconnect', onReconnect)
		conn?._socket?.removeListener('close', onClose)
	}
}

// Drops the connection at once, without a detach the server would have to answer.
// A real detach() sends op_detach and waits for the reply, which hangs exactly like
// attach() when the peer is gone (dropped SYN / dead server); ripping the socket ends
// it immediately. The server sees the socket close and frees the attachment itself.
function dropConnection(db: Firebird.Database): void {
	const conn: any = (db as any).connection
	if (!conn) return
	conn._isDetach = true
	clearTimeout(conn._retry_connection_id)
	try { conn._socket?.destroy() } catch { }
}

// Wraps a raw error into a TDbError for finish()/TResult without ever throwing: a
// hostile reason (throwing getters, a toString() that throws) must not leave the
// stream unsettled - the facade would wait for a finish that never comes. The
// fallback reads nothing from the original value.
function toFinishError(err: unknown, kind: TDbError['kind']): TDbError {
	try { return toDbError(err, kind) } catch { return { message: `fb: ${kind} failed`, kind, code: 'UNKNOWN' } }
}

// A one-line detail from a driver error that can never throw (a hostile message
// getter or toString() must not turn COMMIT classification itself into a failure).
function safeErrorDetail(err: unknown): string {
	try { return err instanceof Error && typeof err.message === 'string' ? err.message : String(err) } catch { return 'unknown' }
}

// node-firebird keys each asObject row by the column alias; two columns sharing a key
// would silently overwrite one value while the schema still lists both. Reject the
// duplicate before the execute instead of a lossy result.
function assertNoDuplicateAliases(output: readonly { alias?: string }[]): void {
	const seen = new Set<string>()
	for (const m of output) {
		const key = m.alias ?? ''
		if (seen.has(key)) throw new Error(`fb: duplicate output column name: ${key}`)
		seen.add(key)
	}
}
/* eslint-enable @typescript-eslint/no-explicit-any */

// node-firebird leaves a non-text BLOB (subType !== isc_blob_text: binary, BLR, ACL, ...)
// in the row as a driver reader function (fetch_blob_async) bound to the transaction. The
// function is dropped by JSON.stringify once the connection closes, so the value would
// vanish from the result. Read it into a Buffer while the transaction is still open; a
// value that is not a readable reader (some unsupported representation) is rejected
// explicitly instead of silently passing a dead function through.
type FbBlobEmitter = {
	on(event: 'data', listener: (chunk: Buffer) => void): unknown
	on(event: 'error', listener: (err: unknown) => void): unknown
	on(event: 'end', listener: () => void): unknown
}
type FbBlobReader = (transaction: unknown, callback: (err: unknown, name: unknown, emitter: FbBlobEmitter, row: number) => void) => void
function readBinaryBlob(read: unknown, transaction: unknown): Promise<Buffer> {
	return new Promise((resolve, reject) => {
		if (typeof read !== 'function') {
			reject(new Error('fb: unsupported binary BLOB value'))
			return
		}
		// The reader emits its chunks through event callbacks, so the outer try/catch
		// around the reader invocation never sees a throw from a 'data'/'end' handler.
		// Guard each handler and settle the promise once (a late event after a
		// rejection must not resolve/reject again); Buffer.concat can throw when the
		// accumulated bytes exceed the buffer ceiling, and the running total is
		// checked per chunk so an over-long BLOB is rejected while it streams rather
		// than by an allocation throw inside the 'end' handler. The accumulated chunks
		// live in this closure (not the reader callback) so fail/succeed can drop the
		// references the moment the read settles; each handler checks `settled` first,
		// so a late 'data'/'end' after a rejection neither keeps accumulating nor
		// re-runs Buffer.concat on data nobody needs.
		let settled = false
		let chunks: Buffer[] = []
		let total = 0
		const fail = (err: unknown): void => { if (!settled) { settled = true; chunks = []; reject(err) } }
		const succeed = (buf: Buffer): void => { if (!settled) { settled = true; chunks = []; resolve(buf) } }
		try {
			(read as FbBlobReader)(transaction, (err, _name, emitter): void => {
				if (err) { fail(err); return }
				// A hostile reader may return an emitter whose .on() throws: guard the
				// registration too, or the throw escapes the callback (the outer try/catch
				// only sees a synchronous throw from the reader invocation itself) and the
				// promise never settles.
				try {
					emitter.on('data', (chunk): void => {
						if (settled) return
						try {
							total += chunk.length
							if (total > bufferConstants.MAX_LENGTH) {
								fail(new Error(`fb: binary BLOB exceeds the maximum buffer size (${bufferConstants.MAX_LENGTH} bytes)`))
								return
							}
							chunks.push(chunk)
						} catch (e) { fail(e) }
					})
					emitter.on('error', (e): void => { fail(e) })
					emitter.on('end', (): void => {
						if (settled) return
						try { succeed(Buffer.concat(chunks)) } catch (e) { fail(e) }
					})
				} catch (e) { fail(e) }
			})
		} catch (err) { fail(err) }
	})
}

export class FbAdapter implements IDbAdapterInternal {
	constructor(private readonly p: TConnFb) {
		assertTimeoutMs('fb: connectTimeout', p.connectTimeout)
	}

	// node-firebird has no connection pool; each attach is closed by its own query, so
	// nothing is held between calls to release.
	async close(): Promise<void> {}

	versionQuery(): string { return "SELECT rdb$get_context('SYSTEM', 'ENGINE_VERSION') AS ver FROM rdb$database" }
	pingQuery(): string { return 'SELECT 1 AS p FROM rdb$database' }

	private _options(): Firebird.Options {
		return {
			host:     this.p.host,
			port:     this.p.port ?? 3050,
			database: this.p.database,
			user:     this.p.user,
			password: this.p.password,
			encoding: (this.p.charset ?? 'UTF8') as Firebird.SupportedCharacterSet,
			numericMode: this.p.numericMode,
			// Without it a text blob arrives as an async reader function instead of a
			// value, and JSON.stringify silently drops such a field from the row.
			blobAsText: true,
		}
	}

	// Attaches with an optional timeout. node-firebird keeps the in-flight connection on
	// exports.connection and ripping that socket is the only way to abort a TCP connect /
	// handshake that is still stuck; without it a firewalled host (SYN dropped rather than
	// refused) hangs the attach for the OS's TCP timeout. Because that handle is a single
	// global, each attach captures its own connection right after calling attach(), before
	// a concurrent attach can overwrite it - the timeout then tears that socket, not
	// whichever connection a later attach happened to create. The same teardown is shared
	// with an external abort signal so an abort() during a stuck attach also releases the
	// descriptor instead of leaving it until the OS TCP timeout.
	private attach(options: Firebird.Options, timeoutMs?: number, signal?: AbortSignal): Promise<Firebird.Database> {
		return new Promise((resolve, reject) => {
			let settled = false
			let timer: ReturnType<typeof setTimeout> | undefined
			let conn: FbConnInternal | undefined
			let disposeAbort: (() => void) | undefined
			const done = <T>(fn: (v: T) => void) => (v: T): void => {
				if (settled) return
				settled = true
				if (timer) clearTimeout(timer)
				disposeAbort?.()
				fn(v)
			}
			// Tear the in-flight Connection down the same way a failed attach does
			// (_isDetach skips the driver's self-reconnect; the socket is not yet opened
			// while a TCP connect is stuck, so destroy() exits cleanly).
			const tear = (): void => {
				if (conn) {
					try {
						conn._isDetach = true
						clearTimeout(conn._retry_connection_id)
						conn._socket?.destroy?.()
					} catch { /* best effort */ }
				}
			}
			const onAbort = (): void => {
				if (settled) return
				// Reject with the full TDbError, not a bare Error: kind 'aborted' and code
				// 'ABORTED' must survive so a future reuse of this attach does not misreport
				// the abort as a generic connect failure.
				done(reject)(abortError(signal?.reason))
				tear()
			}
			// An already-aborted signal must not even start the attach: node-firebird can
			// answer synchronously, in which case the post-registration check below never
			// runs and the aborted attach would resolve as if it had succeeded. Settle as
			// aborted before the driver is invoked.
			if (signal?.aborted) {
				done(reject)(abortError(signal.reason))
				return
			}
			fbLive.attach(options, (err, db) => {
				if (err) done(reject)(err)
				// A driver that answers without an error *and* without a connection has
				// nothing to drop and nothing to use: resolving with undefined would make
				// watchConnection() throw a TypeError inside its own .then handler. Reject
				// with a plain Error so the caller maps it to a 'connect' failure.
				else if (!db) done(reject)(new Error('fb: attach answered without an error and without a connection'))
				// Given up while the attach was on its way: the connection that just came
				// back has no one waiting for it - drop it instead of leaking the socket.
				else if (settled) dropConnection(db)
				else done(resolve)(db)
			})
			// Capture the Connection this attach just created (node-firebird assigns it to
			// exports.connection synchronously inside attach()) before the timer is armed.
			conn = fbLive.connection
			// Arm the timer BEFORE the abort listener is registered: an already-aborted
			// signal settles the attach synchronously inside onAbort below, and done() can
			// only clear a timer that has already been assigned. Arming it afterwards would
			// leave a timer nobody clears, holding the event loop for the whole connectTimeout
			// even though the attach was already rejected as aborted.
			if (timeoutMs && !settled) {
				timer = setTimeout(() => {
					// If the attach already settled there is nothing left to abort.
					if (settled) return
					done(reject)(new Error(`fb: connect timeout after ${timeoutMs}ms`))
					tear()
				}, timeoutMs)
			}
			// Register only if the attach did not already settle synchronously: when it
			// did, done() has removed the listener and re-adding it here would leak a
			// listener on a long-lived signal forever.
			if (signal && !settled) {
				disposeAbort = addAbortListener(signal, onAbort)
				if (signal.aborted) onAbort()
			}
		})
	}

	async execStream(query: string, params: TDbParam[], callback: (event: TDbStreamEvent) => void, signal?: AbortSignal, onCommitting?: () => void): Promise<void> {
		let sql: string
		let values: unknown[]
		try {
			const parsed = buildQuery(query, params)
			sql = parsed.sql
			values = parsed.values
		} catch (err) {
			// Build the error outside the guarded call: toFinishError never throws, so a
			// hostile parse failure (a throwing getter/toString) still reaches finish(), and
			// the try below guards only the consumer's finish handler.
			const error = toFinishError(err, 'query')
			try { callback({ kind: 'finish', error }) } catch { /* the consumer's finish handler threw */ }
			return
		}
		const options = this._options()
		return new Promise<void>((resolve) => {
			let done = false
			let committing = false
			let db: Firebird.Database | undefined
			let unwatch: (() => void) | undefined
			let disposeAbort: (() => void) | undefined
			const finish = (error?: TDbError): void => {
				if (done) return
				done = true
				// Detach the connection-loss listeners now that the query is settled -
				// they are no longer needed and must not outlive the attach. Cleanup is
				// guarded independently of the finish notification and resolve(): a throw
				// from a cleanup callback must not leave the stream unsettled (done is
				// already set, so a later finish would be a no-op).
				try { unwatch?.() } catch { /* best-effort cleanup */ }
				try { disposeAbort?.() } catch { /* best-effort cleanup */ }
				// A throw from the consumer's finish handler must not skip resolve()
				// (the stream contract is one finish + one resolve) nor reach the driver.
				try { callback({ kind: 'finish', error }) } catch { /* the consumer's finish handler threw */ }
				resolve()
			}
			const onAbort = (): void => {
				if (db) dropConnection(db)
				// An abort while COMMIT was in flight is an ambiguous outcome, not a clean
				// cancel: report COMMIT_ABORTED (non-retryable), like the connection-loss
				// path, instead of a plain ABORTED a caller might re-run and double-apply.
				const err = abortError(signal?.reason)
				finish(committing && err.code === 'ABORTED' ? commitAbortedError(signal?.reason) : err)
			}
			if (signal?.aborted) { finish(abortError(signal.reason)); return }
			disposeAbort = signal ? addAbortListener(signal, onAbort) : undefined

			this.attach(options, this.p.connectTimeout, signal).then(
				(attached) => {
					try {
						// Given up while the attach was on its way - nobody is waiting for this one.
						if (done) { dropConnection(attached); return }
						db = attached
						unwatch = watchConnection(db, (error) => {
							dropConnection(attached)
							// The connection died while COMMIT was in flight: the outcome is
							// ambiguous (the server may already have applied it). Report
							// COMMIT_ABORTED, not a retryable 'query' FB_CONN_LOST that a
							// caller would re-run and double-apply.
							finish(committing ? commitAbortedError(error.message) : error)
						})
						// One prepared statement serves the schema, the streamed rows and the
						// affected-row count. The high-level sequentially() re-prepares the
						// statement internally, so this drives the low-level Transaction/Statement
						// API directly.
						// Return the stream chain (not void) so a rejection from its
						// handlers propagates into the outer .catch below instead of being
						// silently dropped.
						return this._execStream(attached, sql, values, signal, (event) => {
							if (done) return
							callback(event)
						}, () => { onCommitting?.() }, () => { committing = true }).then(
							() => { dropConnection(attached); finish() },
							(err) => { dropConnection(attached); finish(err) },
						)
					} catch (err) {
						// watchConnection() (or the wiring above) threw before the stream could
						// start: drop the just-attached connection and settle the stream so the
						// outer promise never rejects unhandled and the socket does not leak.
						dropConnection(attached)
						finish(toFinishError(err, 'query'))
					}
				},
				(attachErr) => {
					// toFinishError never throws, so finish is always reached - a hostile attach
					// error must not leave the stream unsettled.
					finish(toFinishError(attachErr, 'connect'))
				},
			).catch((err) => {
				// Any residual rejection (e.g. a cleanup callback that threw while the
				// stream was otherwise on its way) must complete the stream, not silently
				// swallow a failure. finish() is idempotent, so an already-settled stream
				// is unaffected.
				finish(toFinishError(err, 'query'))
			})
		})
	}

	/**
	 * Streams one query on a freshly attached database over the low-level
	 * Transaction/Statement API. The statement is prepared exactly once and its
	 * describe supplies the schema, so an empty result still carries columns.
	 *
	 * SELECT/WITH stream rows one fetch at a time; a statement without output
	 * columns is DML/DDL, and DML reports the affected-row count via
	 * isc_info_sql_records. EXECUTE PROCEDURE with a RETURNS clause delivers its
	 * single row on execute (no cursor).
	 */
	private async _execStream(db: Firebird.Database, sql: string, values: unknown[], signal: AbortSignal | undefined, callback: (event: TDbStreamEvent) => void, onCommitting?: () => void, markCommitting?: () => void): Promise<void> {
		const conn = (db as unknown as { connection: Connection }).connection
		// The facade tears the socket down on connection loss and on abort (see
		// watchConnection / onAbort): dropConnection sets _isDetach and destroys the
		// socket, and the close handler later nulls the socket, so _isDetach is the
		// durable "no more network ops" flag while the socket's destroyed bit is the
		// same state read through the proxy. Both are checked before any BLOB read or
		// network release so no operation is queued on a connection that is gone.
		const connState = conn as unknown as { _isDetach?: boolean; _socket?: { destroyed?: boolean } | null }
		const connDown = (): boolean => connState._isDetach === true || connState._socket?.destroyed === true
		const failIfDown = (): void => {
			if (signal?.aborted) throw abortError(signal.reason)
			if (connDown()) throw { message: 'fb: connection lost', kind: 'query', code: 'FB_CONN_LOST' } as TDbError
		}
		let tx: Transaction | undefined
		try {
			// A transaction is mandatory (Firebird has no autocommit), but the driver
			// only exposes the low-level Transaction object through the Connection; the
			// high-level Database.transaction() returns the public facade that hides
			// output/type/statementInfo this method needs.
			const transaction: Transaction = await new Promise((resolve, reject) => {
				conn.startTransaction(Const.ISOLATION_READ_COMMITTED, (err: unknown, t: Transaction) => (err ? reject(err) : resolve(t)))
			})
			tx = transaction
			// The start-transaction await may have raced with a loss: fail before preparing
			// a statement on a dead connection.
			failIfDown()
			const statement = await transaction.newStatementAsync(sql)
			let released = false
			// Local-only release: marks the statement released without sending a network
			// release. Used on the error path where the socket is already destroyed (a
			// release op queued on a dead connection would never be answered).
			const markReleased = (): void => { released = true }
			const releaseOnce = async (): Promise<void> => {
				if (released) return
				released = true
				// A row handler may have aborted (or the connection been lost) while the
				// batch was still being emitted: a network release queued on the torn
				// socket would never be answered. Skip it — the server frees the handle
				// on disconnect.
				if (connDown() || signal?.aborted) return
				await statement.releaseAsync()
			}
			try {
				const output = statement.output ?? []
				const hasOutput = output.length > 0
				// node-firebird keys each asObject row by the column alias (case-preserved:
				// DEFAULT_LOWERCASE_KEYS is off and the adapter never opts in); two columns
				// sharing a key would silently overwrite one value while the schema still lists
				// both. Reject the duplicate before the execute instead of a lossy result.
				if (hasOutput) assertNoDuplicateAliases(output)
				callback({ kind: 'schema', schema: hasOutput ? fbSchema(output) : [] })
				// An abort from the schema handler already dropped the socket; do not issue
				// the execute on a dead connection (see onAbort).
				failIfDown()
				const ret = (await statement.executeAsync(transaction, values, { asObject: true })) as { data?: unknown[]; fetched?: boolean } | undefined
				if (hasOutput) {
					// A statement with output columns delivers rows either directly in the
					// execute reply (EXECUTE PROCEDURE with RETURNS, single-row INSERT ...
					// RETURNING) or through a cursor (SELECT/WITH). Firebird 5 also turns a
					// multi-row INSERT ... SELECT ... RETURNING into a cursor while the
					// statement kind still reports insert - so keep fetching whenever the
					// driver's own `fetched` flag says more rows are pending, not only for
					// SELECT / SELECT FOR UPDATE. Direct replies report fetched === true and
					// need no fetch; a SELECT execute reply carries no rows (fetched is
					// undefined), and those rows arrive on the first fetch.
					const t = statement.type
					const isCursor =
						t === Const.isc_info_sql_stmt_select ||
						t === Const.isc_info_sql_stmt_select_for_upd
					// resolveTextBlobs below only resolves text blobs; a non-text BLOB stays
					// in the row as a driver reader function bound to the transaction. Read
					// those into Buffers before the row reaches the consumer, or the value
					// would be dropped by JSON serialization after the connection closes.
					const binaryBlobCols: string[] = []
					for (const m of output) {
						if (m.type === Const.SQL_BLOB && m.subType !== Const.isc_blob_text) binaryBlobCols.push(m.alias ?? '')
					}
					const emit = async (batch: { data?: unknown[] } | undefined): Promise<void> => {
						const rows = batch?.data ?? []
						if (rows.length === 0) return
						// Do not start a network read (resolveTextBlobs) on a connection a
						// previous handler already tore down.
						failIfDown()
						await new Promise<void>((resolve, reject) => statement.connection.resolveTextBlobs(transaction, batch, (err?: unknown) => (err ? reject(err) : resolve())))
						for (const row of rows) {
							const obj = row as Record<string, unknown>
							for (const key of binaryBlobCols) {
								// An abort / loss from a previous row handler has closed the
								// socket; do not queue a BLOB read on it.
								failIfDown()
								const cell = obj[key]
								if (cell == null) continue
								obj[key] = await readBinaryBlob(cell, transaction)
							}
							callback({ kind: 'row', row: obj })
						}
					}
					await emit(ret)
					let fetched = ret?.fetched
					// A false flag is a partially delivered cursor (Firebird 5 multi-row
					// INSERT ... SELECT ... RETURNING); an undefined flag with a SELECT-kind
					// statement is a cursor whose rows have not been fetched yet.
					while (fetched === false || (fetched === undefined && isCursor)) {
						// An abort from a row handler must stop the cursor before the next
						// fetch, not rely on the dropped socket alone.
						failIfDown()
						const fret = (await statement.fetchAsync(transaction, Const.DEFAULT_FETCHSIZE)) as { data?: unknown[]; fetched?: boolean }
						await emit(fret)
						// fetched === true means the cursor is exhausted (fetch status 100).
						fetched = fret?.fetched
					}
				} else {
					// No output columns: DML/DDL. Only the data-changing verbs report a
					// count; DDL (CREATE/ALTER/DROP) has no affected-row number.
					const t = statement.type
					if (t === Const.isc_info_sql_stmt_insert || t === Const.isc_info_sql_stmt_update || t === Const.isc_info_sql_stmt_delete || t === Const.isc_info_sql_stmt_exec_procedure) {
						// An abort/loss may have closed the socket while executeAsync was still
						// pending and only just returned: do not send the record-count request
						// on a connection that is already gone.
						failIfDown()
						const info = await new Promise<{ buffer?: Buffer }>((resolve, reject) => {
							statement.connection.statementInfo(statement, Const.RECORDS_INFO, (err?: unknown, r?: { buffer?: Buffer }) => (err ? reject(err) : resolve(r ?? {})))
						})
						const counts = parseRecordCounts(info.buffer)
						callback({ kind: 'rowsAffected', count: counts.insertCount + counts.updateCount + counts.deleteCount })
					}
				}
				await releaseOnce()
			} catch (err) {
				// The statement failed: the connection is no longer trusted. Releasing the
				// statement or rolling back could hang forever on a half-open socket (the server
				// may have stopped answering while the socket is still open), so rip the socket
				// and let the server roll the transaction back on disconnect. The facade drops the
				// connection again (idempotent) before it publishes the finish, and the original
				// error is surfaced unchanged.
				dropConnection(db)
				// The socket is gone: a network release would queue behind the dead
				// connection and never be answered (dropConnection sets _isDetach before
				// ripping the socket, which makes the driver's close handler skip its
				// _rejectPending teardown). Mark the statement released locally so the
				// success path does not double-release; the server frees the handle on
				// disconnect.
				markReleased()
				throw err
			}
			// Commit is a phase of its own, past the statement teardown: a failed COMMIT
			// has an unknown outcome (the reply could be lost after the server applied the
			// changes), so it must not re-release the statement, must not roll back, and is
			// reported as a non-retryable tx error rather than a retryable query error.
			// Tell the facade (via its onCommitting hook) that COMMIT is about to be sent: an
			// abort or a silence deadline from here on has an ambiguous outcome, so the facade
			// reports COMMIT_ABORTED / COMMIT_TIMEOUT instead of a plain ABORTED/TIMEOUT a
			// caller might retry. An abort must stop the COMMIT from being sent - a dropped
			// socket alone is not enough (the awaited operations above may have completed).
			if (signal?.aborted) throw abortError(signal.reason)
			onCommitting?.()
			// The committing handler may itself abort synchronously (dropping the socket via
			// onAbort); re-check before issuing COMMIT on a connection that is already gone.
			failIfDown()
			// COMMIT is now truly about to be sent, so an abort from here on has an ambiguous
			// outcome. The facade flips its committing flag here (not inside the external hook
			// above), so a handler that aborts synchronously is still reported as a plain abort
			// - the re-check above throws before COMMIT is ever issued.
			markCommitting?.()
			try {
				await transaction.commitAsync()
			} catch (err) {
				const detail = safeErrorDetail(err)
				throw { message: `fb: COMMIT outcome unknown (${detail})`, kind: 'tx', code: 'COMMIT_ABORTED' }
			}
		} catch (err) {
			// Classify the failure safely: isDbError() verifies the value is a real TDbError
			// behind its own guard (a hostile value with throwing getters is rejected, not
			// thrown here), and the kind is read exactly once so an unstable getter cannot
			// answer differently across the comparisons below.
			let kind: TDbError['kind'] | undefined
			try { kind = isDbError(err) ? err.kind : undefined } catch { kind = undefined }
			// Roll back only statement/attach failures - a commit failure already carries
			// its own non-retryable error, and a rollback after a lost COMMIT is just as
			// ambiguous as the commit itself. An abort has already dropped the socket, so
			// there is nothing to roll back and its kind must not be relabelled 'query'. For a
			// statement/attach failure the socket may be half-open, so drop it instead of
			// awaiting a rollback that could hang forever on a stalled server (the server rolls
			// the transaction back on disconnect).
			if (tx && kind !== 'tx' && kind !== 'aborted') { dropConnection(db) }
			if (kind === 'tx' || kind === 'aborted') throw err
			throw toFinishError(err, 'query')
		}
	}

	async execTxDynamic<T = void>(cb: TDbTxCb<T>, timeoutMs?: number, external?: AbortSignal): Promise<TResult<T, TDbError>> {
		const options = this._options()
		return withTxTimeout(timeoutMs, async (signal, armCommitDeadline) => {
			let db: Firebird.Database
			try {
				db = await this.attach(options, this.p.connectTimeout, signal)
			} catch (err) {
				return { ok: false, error: toDbError(err, 'connect') }
			}
			// detach() waits for the server's answer, which a transaction the server is
			// still running will not send; drop the connection outright instead.
			const teardown = (): void => { dropConnection(db) }
			const disposeTeardown = addAbortListener(signal, teardown)
			// A secondary signal so a connection loss unblocks the callback: the callback must
			// observe cancellation when the connection dies too (not only on the deadline or
			// external abort), otherwise a callback that waits on its signal with no deadline
			// would hang the transaction forever.
			const cbController = new AbortController()
			const disposeLink = addAbortListener(signal, () => cbController.abort(signal.reason))
			// Watch for the driver's self-reconnect exactly as execStream does: without it,
			// a connection dropped mid-transaction schedules a fresh attach nobody tracks,
			// on which the dead statement handles are never valid. Dropping the socket here
			// cancels that reconnect; the next statement / commit then fails loudly instead
			// of reattaching in the background.
			let connLost: TDbError | undefined
			// Resolved the moment the connection dies, so the callback can be raced against
			// loss instead of waiting for a callback that may never observe the abort (no
			// deadline) or surfacing the callback's own rejection.
			let onConnLost!: (error: TDbError) => void
			const connLostPromise = new Promise<TDbError>((resolve) => { onConnLost = resolve })
			const unwatch = watchConnection(db, (error) => { connLost = error; dropConnection(db); cbController.abort(error); onConnLost(error) })
			// An abort branch for the two races below (#14). The teardown listener drops
			// the socket on abort, but that self-close is suppressed by watchConnection's
			// _isDetach guard, so connLostPromise never settles for an abort — without this
			// branch the transaction start and the callback would hang on cancellation. The
			// no-op catch keeps a late rejection (an abort landing after both races already
			// settled, e.g. during COMMIT) observed instead of unhandled; the single
			// subscription is removed in the common finally.
			let rejectAbort!: (reason: unknown) => void
			const abortPromise = new Promise<never>((_, reject) => { rejectAbort = reject })
			abortPromise.catch(() => {})
			const disposeAbortRace = addAbortListener(signal, () => rejectAbort(abortError(signal.reason)))
			// attach() may have resolved after the deadline already fired: the listener
			// above was added too late to ever run, and the finally below skips detach() on
			// an aborted signal. Drop the socket here instead of leaking it.
			if (signal.aborted) {
				unwatch()
				disposeLink()
				// The finally below never runs on this early return; dispose the listeners and
				// rip the socket explicitly.
				disposeTeardown()
				disposeAbortRace()
				teardown()
				return { ok: false, error: abortError(signal.reason) }
			}
			let tx: Firebird.Transaction | undefined
			try {
				// Race the transaction start against connection loss: node-firebird may never
				// answer a start on a socket that was already closed, so without this race the
				// await below would hang forever (nothing bounds db.transaction()). The race
				// keeps a rejection handler on the losing start promise, so a late driver
				// failure is still observed (no unhandledRejection).
				tx = await Promise.race([
					new Promise<Firebird.Transaction>((resolve, reject) => {
						db.transaction(Firebird.ISOLATION_READ_COMMITTED, (err, t) => { if (err) reject(err); else resolve(t) })
					}),
					connLostPromise.then((error: TDbError): never => { throw error }),
					abortPromise,
				])
				// transaction() may have resolved after the deadline fired mid-attach: teardown
				// already dropped the socket. Re-check both the external abort and a connection
				// loss observed while the start was in flight, so the callback does not run side
				// effects after the caller already holds 'aborted' or the connection is gone.
				if (signal.aborted) return { ok: false, error: abortError(signal.reason) }
				if (connLost) return { ok: false, error: connLost }
				const transaction = tx
				let closed = false
				// Every exec() promise is tracked so a fire-and-forget call (exec() without
				// awaiting) is detected at COMMIT time and fails the transaction instead of
				// committing over a statement whose outcome the caller never observed. The
				// delete handlers keep the rejection observed (no unhandledRejection) and the
				// set to pending promises only.
				const inFlightExecs = new Set<Promise<unknown>>()
				// First rejection from a tracked exec(): captured so a fire-and-forget call
				// that rejected before the callback returned still fails the transaction at
				// COMMIT time (it is no longer "in flight", so inFlightExecs alone misses it).
				let firstExecError: TDbError | undefined
				// Error for an exec() that is still pending when the transaction ends around it
				// (abort, loss, or the callback exiting without awaiting it). The tracked promise
				// below rejects with it so the caller's await does not hang.
				const unfinishedExecError: TDbError = { message: 'fb: the callback returned while an exec() was still in flight; await every exec before returning', kind: 'tx', code: 'UNFINISHED_EXEC' }
				// Rejecter for the tracked exec() promises still in flight at teardown time.
				let rejectInFlight!: (error: TDbError) => void
				const inFlightAbort = new Promise<never>((_, reject) => { rejectInFlight = reject })
			// rejectInFlight() rejects inFlightAbort at teardown; if the callback threw
			// before any exec() ran, no trackedExec race has subscribed to it yet, so the
			// rejection would be unhandled and crash the process on unhandledRejection.
			// The no-op catch keeps it observed (mirrors abortPromise above); an awaiting
			// caller still receives the rejection through its own race result.
			inFlightAbort.catch(() => {})
				const exec = async (query: string, params: TDbParam[]): Promise<TDbTxResult> => {
					if (closed) throw toDbError(new Error('fb: transaction is closed; exec cannot be used after the callback returns'), 'tx')
					if (signal.aborted) throw abortError(signal.reason)
					// A connection already lost has no valid statement handle: fail now
					// rather than let queryAsync reattach in the background.
					if (connLost) throw connLost
					let q: ReturnType<typeof buildQuery>
					try {
						q = buildQuery(query, params)
					} catch (err) {
						// buildQuery throws synchronously on a missing param; the async
						// wrapper turns it into a rejection so exec(...).catch(...) sees it,
						// and tagging it 'query' keeps it from being misreported as 'user'.
						throw toDbError(err, 'query')
					}
					try {
						// queryAsync() builds rows as objects keyed by column alias, so a
						// duplicate alias would silently overwrite one value before res.rows is ever
						// returned. Prepare the statement to check its output metadata (the same check
						// execStream applies), then release it back to the statement cache so
						// queryAsync() reuses the prepared handle.
						const stmt = await transaction.newStatementAsync(q.sql) as unknown as { output?: FbColMeta[]; releaseAsync(): Promise<void> }
						const output = stmt.output ?? []
						// #13: identify the non-text BLOB columns from stmt.output (numeric
						// type/subType codes) BEFORE the statement is released, exactly as the
						// streaming path does. withMeta's res.fields reports the type by name,
						// so the numeric Const.SQL_BLOB comparison there never matched and the
						// driver's reader function escaped to the consumer.
						const binaryBlobCols = output
							.filter((m) => m.type === Const.SQL_BLOB && m.subType !== Const.isc_blob_text)
							.map((m) => m.alias ?? '')
						try {
							assertNoDuplicateAliases(output)
						} finally {
							// #14: the connection may have been lost (or the signal aborted)
							// while the statement was being prepared; a network release queued
							// on a torn socket would never be answered. The server frees the
							// handle on disconnect, so skip the release.
							if (!signal.aborted && !connLost) await stmt.releaseAsync()
						}
						// #14: prepare/release may have awaited past a loss or an abort; do
						// not queue queryAsync on a connection that is already gone.
						if (signal.aborted) throw abortError(signal.reason)
						if (connLost) throw connLost
						// withMeta requests the per-verb DML counts (one lightweight
						// statementInfo round-trip) so a DML statement reports rowsAffected
						// exactly as execStream does. The field is set only when the driver
						// reports DML counts (recordCounts is absent for a SELECT) AND an actual
						// affected-row number: gating on recordCounts alone used to emit an
						// explicit `rowsAffected: undefined` when affectedRows was missing, and
						// gating on affectedRows alone reported a count for a SELECT too.
						const res = await transaction.queryAsync<Record<string, unknown>>(q.sql, q.values, { withMeta: true })
						// queryAsync may have awaited past a loss or an abort: do not read
						// BLOBs on a dead connection, and do not hand the caller rows it would
						// take as valid after the connection is gone.
						if (signal.aborted) throw abortError(signal.reason)
						if (connLost) throw connLost
						const rows = res.rows == null ? [] : (Array.isArray(res.rows) ? res.rows : [res.rows])
						for (const row of rows) {
							const obj = row
							for (const key of binaryBlobCols) {
								const cell = obj[key]
								if (cell == null) continue
								// A previous BLOB read may have awaited past a loss; re-check
								// before each read and before returning the result.
								if (signal.aborted) throw abortError(signal.reason)
								if (connLost) throw connLost
								obj[key] = await readBinaryBlob(cell, transaction)
							}
						}
						if (signal.aborted) throw abortError(signal.reason)
						if (connLost) throw connLost
						return {
							rows,
							...(res.recordCounts && res.affectedRows != null ? { rowsAffected: res.affectedRows } : {}),
						}
					} catch (err) {
						// Tag the failure as a DB query error so it stays 'query' even
						// when it bubbles through the user's callback.
						throw toDbError(err, 'query')
					}
				}
				// Pass a tracking wrapper (not exec itself) so a fire-and-forget call is
				// caught at COMMIT time: the promise is added to inFlightExecs and removed
				// when it settles.
				const trackedExec = (query: string, params: TDbParam[]): Promise<TDbTxResult> => {
					// Create and register the tracked promise BEFORE exec() runs. exec() is
					// deferred into the promise so a synchronous throw (a hostile param getter
					// that buildQuery reads, a throwing proxy, ...) becomes a rejection of the
					// tracked promise instead of escaping the callback's exec() call — an escape
					// would abort the callback and bypass the firstExecError COMMIT gate.
					const p = Promise.resolve().then(() => exec(query, params))
					inFlightExecs.add(p)
					// Observe the driver operation's own rejection so a late failure after the
					// transaction is torn down is not unhandled, and remember the first error for
					// the COMMIT-time gate below. This handler lives on p, not on the race result,
					// because p can still reject long after the race has settled on a teardown
					// signal - once the race loses, it no longer forwards p's rejection.
					p.then(
						() => { inFlightExecs.delete(p) },
						(err) => {
							inFlightExecs.delete(p)
							if (firstExecError === undefined) firstExecError = isDbError(err) ? err : toDbError(err, 'query')
						},
					)
					// The caller's promise settles on the driver op OR on a teardown signal,
					// whichever comes first: an exec() handed to the callback must not stay
					// pending forever when the transaction ends around it (abort / connection
					// loss / the callback exiting without awaiting it). A late driver rejection
					// is still observed by the handler above.
					const r = Promise.race([
						p,
						abortPromise,
						connLostPromise.then((error: TDbError): never => { throw error }),
						inFlightAbort,
					])
					// Observe the race's OWN rejection too: a fire-and-forget exec() (called but
					// not awaited, not .then()'d) leaves r without a handler, and when the
					// transaction tears down around it rejectInFlight rejects inFlightAbort, so r
					// rejects - unhandled, Node would crash on unhandledRejection. This no-op
					// handler keeps r observed while an awaiting caller still receives the same
					// rejection from the returned r.
					r.catch(() => {})
					return r
				}
				let result!: T
				try {
					// Race the callback against connection loss: when the connection dies while the
					// callback is still running, return FB_CONN_LOST immediately instead of waiting
					// for a callback that may never observe the abort (no deadline). Promise.race
					// keeps its rejection handler on the loser, so a callback that rejects later is
					// still observed (no unhandledRejection).
					result = await Promise.race([
						Promise.resolve().then(() => {
							// The start may have resolved just before this microtask, with a loss
							// or an abort landing in between; re-check immediately before running
							// the callback so its side effects do not fire after the caller already
							// holds 'aborted' or the connection is gone (#15).
							if (signal.aborted) throw abortError(signal.reason)
							if (connLost) throw connLost
							return cb(trackedExec, cbController.signal)
						}),
						connLostPromise.then((error: TDbError): never => { throw error }),
						abortPromise,
					])
				} catch (err) {
					closed = true
					// An exec() still in flight must reject now: the transaction is ending and
					// the caller's promise would otherwise stay pending forever. (For abort/loss
					// the race above has already rejected it, so this is a no-op there.)
					rejectInFlight(unfinishedExecError)
					// Connection loss wins over whatever the callback did: a callback that rejects
					// in response to the abort must not surface its own error as the outcome.
					if (connLost) return { ok: false, error: connLost }
					// A rollback here (even with no statement in flight) waits unbounded for a
					// server that may have stalled: the driver never answers a dead ROLLBACK and
					// the finally below would never run. The transaction owns a dedicated
					// connection, so drop the socket (the finally does so) and let the server
					// roll back on disconnect, preserving the callback's exception.
					return { ok: false, error: isDbError(err) ? err : toDbError(err, 'user') }
				}
				closed = true
				// Forbid fire-and-forget: the callback returned while an exec() was still in
				// flight. Committing over it would fixate work the caller never observed and
				// race the still-running statement. Do NOT wait for the abandoned statement
				// (without a deadline it may never finish) and do NOT ROLLBACK over it (the
				// driver would queue behind the running statement); drop the connection (the
				// finally does so) and fail without COMMIT.
				if (inFlightExecs.size > 0) {
					// Reject the still-pending exec() promises so the caller's await settles
					// instead of hanging, then fail the transaction without COMMIT.
					rejectInFlight(unfinishedExecError)
					return { ok: false, error: unfinishedExecError }
				}
				if (connLost) {
					// The connection died before COMMIT; there is nothing to roll back and
					// the commit cannot be sent. Report the loss instead of sending COMMIT
					// over a dead socket.
					return { ok: false, error: connLost }
				}
				// A tracked exec() rejected and the callback returned without surfacing it
				// (the rejection settled before the callback returned, so it was no longer
				// "in flight"): fail the transaction rather than commit over a statement
				// that never ran. The aborted case falls through to the signal check inside
				// the try, so an abort always wins over this.
				if (firstExecError !== undefined && !signal.aborted) {
					// Same hazard as the callback-throw path: a ROLLBACK here would wait
					// unbounded for a stalled server; the finally drops the dedicated
					// connection and the server rolls back on disconnect.
					return { ok: false, error: firstExecError }
				}
				try {
					// The deadline may already have fired while cb was still running: if
					// the signal is aborted, do NOT commit - the caller already holds
					// 'timeout'/'aborted' and a commit now would double-apply on retry.
					// This is the deterministic backstop (teardown is best-effort).
					if (signal.aborted) return { ok: false, error: abortError(signal.reason) }
					// The COMMIT phase is bounded by a hard timer (armCommitDeadline) that
					// reports an ambiguous outcome (COMMIT_TIMEOUT) rather than 'timeout': the
					// server may already have committed, so a plain timeout would make a
					// retry double-apply. The external abort still applies.
					armCommitDeadline()
					// connLost may have fired while the deadline was armed (or synchronously
					// just before COMMIT): do not send COMMIT over a dead socket.
					if (connLost) return { ok: false, error: connLost }
					// connLost may fire while this COMMIT is already in flight: watchConnection
					// rips the socket, and completing the commit then relies on node-firebird
					// rejecting the pending op on the dead socket (see dropConnection). With a
					// deadline armCommitDeadline bounds it anyway; without one there is no hard
					// bound — accepted debt.
					await new Promise<void>((resolve, reject) => {
						transaction.commit((err: Error | null) => { if (err) reject(err); else resolve() })
					})
				} catch (err) {
					// A COMMIT that was already sent has an unknown outcome: the server may
					// have applied the changes and only the reply was lost. Rolling back on the
					// same connection could hang (the server is in an unknown state) and is
					// just as ambiguous as the commit itself - report the same non-retryable
					// COMMIT_ABORTED as the streaming path; the finally below drops the socket.
					const detail = safeErrorDetail(err)
					return { ok: false, error: { message: `fb: COMMIT outcome unknown (${detail})`, kind: 'tx', code: 'COMMIT_ABORTED' } }
				}
				return { ok: true, result }
			} catch (err) {
				// A connection loss during the start (the race's connLost branch) must
				// surface as the loss (kind 'query', FB_CONN_LOST), not be relabelled 'tx':
				// the transaction may never have started.
				if (connLost) return { ok: false, error: connLost }
				// An abort during the start (the race's abort branch) must surface as
				// 'aborted'/'timeout', not be relabelled 'tx'.
				if (signal.aborted) return { ok: false, error: abortError(signal.reason) }
				// db.transaction() failing is the only other thing that reaches here now. If
				// a transaction did start, do not wait for its ROLLBACK (same stalled-server
				// hazard as above); the finally drops the connection and the server rolls
				// back on disconnect.
				return { ok: false, error: toDbError(err, 'tx') }
			} finally {
				unwatch()
				disposeLink()
				disposeTeardown()
				disposeAbortRace()
				if (!signal.aborted) {
					// detach() waits for the server's answer and would hang on a server that
					// is still running the (now rolled back) work; drop the socket outright.
					dropConnection(db)
				}
			}
		}, external)
	}
}
