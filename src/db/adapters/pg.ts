import { Client, Pool, Query, DatabaseError, type FieldDef, type PoolClient, type QueryResult } from 'pg'
import type { IDbAdapterInternal, TDbCol, TDbError, TDbParam, TDbStreamEvent, TDbTxCb, TDbTxResult } from '../types'
import type { TConnPg } from '../connection'
import type { TResult } from '../../tresult'
import { mapPlaceholders, maskPgBlockComments, maskBlockComments, SQL_ATOM_PG, lineCommentEnd } from '../placeholders'
import { toDbError, isDbError, withTxTimeout, abortError, commitAbortedError, awaitWithSignal, assertTimeoutMs, onAbort as addAbortListener } from '../helpers'

// PostgreSQL RowDescription carries only the type OID, not its name. Map the built-in
// scalar and array types to their canonical names so `kind` is readable instead of a
// numeric OID; anything unmapped (extension/custom types) falls back to the OID string.
export const PG_TYPE_NAME: Record<number, string> = {
	16: 'bool', 17: 'bytea', 18: 'char', 19: 'name', 20: 'int8', 21: 'int2', 22: 'int2vector',
	23: 'int4', 24: 'regproc', 25: 'text', 26: 'oid', 27: 'tid', 28: 'xid', 29: 'cid',
	30: 'oidvector', 114: 'json', 142: 'xml', 194: 'pg_node_tree', 600: 'point', 601: 'lseg',
	602: 'path', 603: 'box', 604: 'polygon', 628: 'line', 650: 'cidr', 700: 'float4',
	701: 'float8', 705: 'unknown', 718: 'circle', 774: 'macaddr8', 790: 'money', 829: 'macaddr',
	869: 'inet', 1042: 'bpchar', 1043: 'varchar', 1082: 'date', 1083: 'time', 1114: 'timestamp',
	1184: 'timestamptz', 1186: 'interval', 1266: 'timetz', 1560: 'bit', 1562: 'varbit',
	1700: 'numeric', 1790: 'refcursor', 2202: 'regprocedure', 2203: 'regoper', 2204: 'regoperator',
	2205: 'regclass', 2206: 'regtype', 2950: 'uuid', 3220: 'pg_lsn', 3614: 'tsvector',
	3615: 'tsquery', 3642: 'gtsvector', 3734: 'regconfig', 3769: 'regdictionary', 3802: 'jsonb',
	3904: 'int4range', 3906: 'numrange', 3908: 'tsrange', 3910: 'tstzrange', 3912: 'daterange',
	3926: 'int8range', 4072: 'jsonpath', 4089: 'regnamespace', 4096: 'regrole', 5069: 'xid8',
	// Built-in scalars whose array is listed below (the internal row types and the six
	// multiranges): the scalar OID must be mapped too, or `kind` falls back to a raw numeric
	// OID even though the array type is readable. oid8/regdatabase are PG 19 types, kept here
	// for completeness next to their arrays (6442/6491) the same way their arrays already are.
	1033: 'aclitem', 2275: 'cstring', 2970: 'txid_snapshot', 4191: 'regcollation',
	4451: 'int4multirange', 4532: 'nummultirange', 4533: 'tsmultirange', 4534: 'tstzmultirange',
	4535: 'datemultirange', 4536: 'int8multirange', 5038: 'pg_snapshot', 6437: 'oid8', 6490: 'regdatabase',
	// Catalog composite row types and the `record` pseudo-type: their arrays are mapped below
	// (210/270/272/273/2287), so the scalars must be too or `kind` would fall back to a numeric
	// OID for a whole-row reference or a record-returning call.
	71: 'pg_type', 75: 'pg_attribute', 81: 'pg_proc', 83: 'pg_class', 2249: 'record',
	// built-in array types (fixed OIDs). Complete for every built-in array so `kind` never
	// falls back to a numeric string for a supported version (e.g. oid[] 1028, xml[] 143,
	// int4range[] 3905).
	143: 'xml[]', 195: 'pg_node_tree[]', 199: 'json[]', 629: 'line[]', 651: 'cidr[]', 719: 'circle[]',
	775: 'macaddr8[]', 791: 'money[]', 1000: 'bool[]', 1001: 'bytea[]', 1002: 'char[]', 1003: 'name[]',
	1005: 'int2[]', 1006: 'int2vector[]', 1007: 'int4[]', 1008: 'regproc[]', 1009: 'text[]',
	1010: 'tid[]', 1011: 'xid[]', 1012: 'cid[]', 1013: 'oidvector[]', 1014: 'bpchar[]', 1015: 'varchar[]',
	1016: 'int8[]', 1017: 'point[]', 1018: 'lseg[]', 1019: 'path[]', 1020: 'box[]', 1021: 'float4[]',
	1022: 'float8[]', 1027: 'polygon[]', 1028: 'oid[]', 1040: 'macaddr[]', 1041: 'inet[]',
	1115: 'timestamp[]', 1182: 'date[]', 1183: 'time[]', 1185: 'timestamptz[]', 1187: 'interval[]',
	1231: 'numeric[]', 1270: 'timetz[]', 1561: 'bit[]', 1563: 'varbit[]', 2201: 'refcursor[]',
	2207: 'regprocedure[]', 2208: 'regoper[]', 2209: 'regoperator[]', 2210: 'regclass[]', 2211: 'regtype[]',
	2287: 'record[]', 2951: 'uuid[]', 3221: 'pg_lsn[]', 3643: 'tsvector[]', 3644: 'gtsvector[]', 3645: 'tsquery[]',
	3735: 'regconfig[]', 3770: 'regdictionary[]', 3807: 'jsonb[]', 3905: 'int4range[]', 3907: 'numrange[]',
	3909: 'tsrange[]', 3911: 'tstzrange[]', 3913: 'daterange[]', 3927: 'int8range[]', 4090: 'regnamespace[]', 4097: 'regrole[]',
	// The rest of the built-in arrays, verified against pg_type.dat (array_type_oid) for
	// the supported versions: the catalog composite types (pg_type/pg_attribute/pg_proc/
	// pg_class), the internal row types (xid8/oid8/pg_snapshot/txid_snapshot/aclitem/
	// cstring/jsonpath/regcollation/regdatabase) and the six multiranges (PG14+).
	210: 'pg_type[]', 270: 'pg_attribute[]', 271: 'xid8[]', 272: 'pg_proc[]', 273: 'pg_class[]',
	1034: 'aclitem[]', 1263: 'cstring[]', 2949: 'txid_snapshot[]', 4073: 'jsonpath[]',
	4192: 'regcollation[]', 5039: 'pg_snapshot[]', 6150: 'int4multirange[]', 6151: 'nummultirange[]',
	6152: 'tsmultirange[]', 6153: 'tstzmultirange[]', 6155: 'datemultirange[]', 6157: 'int8multirange[]',
	6442: 'oid8[]', 6491: 'regdatabase[]',
}

// RowDescription carries the type OID plus a dataTypeModifier (the catalog's atttypmod)
// that encodes the declared length/precision. Decode it for the types where it means
// something: varchar(n)/char(n)/bit(n)/varbit(n) report their length, numeric(p,s) its
// precision and scale. -1 (the modifier of an unbounded type) is left alone.
export function toSchema(fields: FieldDef[]): TDbCol[] {
	return fields.map((f) => {
		const col: TDbCol = { name: f.name, kind: PG_TYPE_NAME[f.dataTypeID] ?? String(f.dataTypeID) }
		const mod = f.dataTypeModifier
		if (mod >= 0) {
			if (f.dataTypeID === 1700) {
				// numeric: ((precision << 16) | scale) + 4, where scale is a signed
				// 11-bit field (PG 15+ allows negative scales) - mask and sign-extend
				// so -3 does not arrive as 2045.
				const m = mod - 4
				if (m >= 0) {
					col.precision = m >> 16
					const scale = m & 0x7ff
					col.scale = scale >= 0x400 ? scale - 0x800 : scale
				}
			} else if (f.dataTypeID === 1560 || f.dataTypeID === 1562) {
				// bit(n)/varbit(n) store the length in the modifier directly (no +4),
				// so bit(3) has typmod 3 and is not silently left without a length.
				col.len = mod
			} else if (f.dataTypeID === 1043 || f.dataTypeID === 1042 || f.dataTypeID === 18) {
				// varchar(n)/char(n)/bpchar: typmod = n + 4.
				if (mod >= 4) col.len = mod - 4
			}
		}
		return col
	})
}

// A ';' is only a statement boundary in code - inside a string literal, quoted identifier,
// dollar-quote, E-string or comment it is text. Scan the query with the same atom regex
// mapPlaceholders uses (SQL_ATOM_PG) and treat the text as a single statement only when no
// ';' falls outside an atom. A global exec walks the atoms left to right, so code is
// whatever lies between them. Used to pick the streaming path for a parameterless query: a
// multi-statement batch has no dependable set boundary in the simple-protocol row stream, so
// it keeps the buffered path, while a single statement may stream like a parameterized one.
const PG_ATOM_SCAN = new RegExp(SQL_ATOM_PG.source, 'gu')
// PostgreSQL's Unicode-escape quoted identifier `U&"..." [ UESCAPE 'c' ]` names the SAME
// identifier as `"..."` with code-point escapes, but SQL_ATOM_PG does not know the U& form:
// a boundary scan would read `U&` as code and only the `"..."` as the identifier, so a
// SET/RESET written with it would slip past the pinned-name guard. The keep scan adds it as
// one atom (matched BEFORE the generic `"..."` alternative) so the whole identifier - escape
// clause included - is decoded and compared against the pinned name. The escape character is
// a backslash by default or the single character named by UESCAPE; both spellings are
// case-insensitive in PostgreSQL. The UESCAPE clause separates its tokens by any pg whitespace
// (space, tab, newline, CR, form feed, vertical tab) or a -- line comment, which counts as a
// single whitespace character there (its terminating newline satisfies the separator rule) -
// the same rule as string concatenation. Block comments never reach this scan:
// maskBlockComments flattened them to a single space beforehand, so only line comments must be
// matched here. The old `[ 	\n\r\f]` classes read a comment (or a vertical tab) as a
// non-whitespace boundary and stopped the UESCAPE match there, so an identifier whose UESCAPE
// clause was written across a comment decoded under the default backslash and slipped past the
// pinned-name guard (#11).
const PG_U_GAP = String.raw`(?:[ 	\n\r\f\v]|--[^\r\n]*(?:\r\n|\n|\r))`
const PG_U_QUOTED = new RegExp(String.raw`[Uu]&"(?:[^"]|"")*"(?:${PG_U_GAP}+[Uu][Ee][Ss][Cc][Aa][Pp][Ee]${PG_U_GAP}+'(?:[^']|'')*')?`, 'u')
const PG_KEEP_SCAN = new RegExp(`${PG_U_QUOTED.source}|${PG_ATOM_SCAN.source}`, 'gu')
// Rebuilds `sql` so a boundary scan sees only what matters: block and line comments become a
// single space (a comment is not statement content and never contributes a ';'), while the
// other atoms - string literals, quoted identifiers (plain or U&), dollar-quotes and E-strings
// - become a single 'x' (they ARE content, so a ';' right before one still separates two
// statements, but their own ';' is hidden). Code stays verbatim. Built on maskBlockComments so
// nested block comments are balanced exactly as in buildQuery, and the mask token is flattened
// to a space instead of a control-character token that would read as a non-whitespace boundary.
// An optional keepQuotedName preserves any quoted identifier whose DECODED name equals it ASCII
// case-insensitively (instead of flattening it to 'x'), so a direct command written with that
// name quoted - in any casing or spelling (plain or U&) - stays recognizable (see
// changesStandardConformingStrings). PostgreSQL resolves a GUC parameter name without regard to
// ASCII case even when it is written as a quoted identifier, so the casing cannot be used to
// smuggle a different parameter past the guard.
function decodeQuotedIdentifier(tok: string): string {
	// PostgreSQL has two quoted-identifier spellings: the standard `"..."` (a doubled quote
	// `""` escapes a quote) and the Unicode-escape form `U&"..." [ UESCAPE 'c' ]`, where a code
	// point is written `\XXXX` (4 hex) or `\+XXXXXX` (6 hex) with the escape character - a
	// backslash by default, or the single character named by UESCAPE. A backslash is an ordinary
	// character in the standard form, so escapes are decoded only for the U& form.
	const isU = /^U&/i.test(tok)
	let body = isU ? tok.slice(2) : tok
	let esc = '\\'
	if (isU) {
		// body is `"..."` followed by an optional `UESCAPE 'c'` clause. Find the end of the
		// quoted body first (a doubled "" escapes a quote), then token-scan the tail: skip pg
		// whitespace and -- line comments, look for a whole-token UESCAPE, skip the gap again,
		// and read the escape character from the string literal ('' doubling). Reading UESCAPE
		// as a token - not by a fixed `[ 	\n\r\f]` class - is what lets a -- comment (or a
		// vertical tab) sit between the identifier and its clause, or between UESCAPE and its
		// argument, exactly as PostgreSQL accepts (#11). The old regex also left the gap (and a
		// comment) inside the body, so the name it decoded no longer equalled the pinned
		// parameter.
		let close = 1
		while (close < body.length) {
			if (body[close] === '"') {
				if (body[close + 1] === '"') { close += 2; continue }
				close += 1
				break
			}
			close += 1
		}
		const skip = (i: number): number => {
			while (i < body.length) {
				const c = body.charCodeAt(i)
				if (c === 0x20 || c === 0x09 || c === 0x0a || c === 0x0d || c === 0x0c || c === 0x0b) { i += 1; continue }
				if (body[i] === '-' && body[i + 1] === '-') { i = lineCommentEnd(body, i); continue }
				break
			}
			return i
		}
		let i = skip(close)
		if (/^UESCAPE/i.test(body.slice(i))) {
			i += 7
			i = skip(i)
			if (body[i] === "'") {
				i += 1
				let e = ''
				for (; i < body.length; i += 1) {
					if (body[i] === "'") {
						if (body[i + 1] === "'") { e += "'"; i += 1; continue }
						break
					}
					e += body[i]
				}
				esc = e
			}
		}
		body = body.slice(0, close)
	}
	const inner = body.slice(1, -1)
	let out = ''
	for (let i = 0; i < inner.length; ) {
		const c = inner[i]
		if (c === '"' && inner[i + 1] === '"') { out += '"'; i += 2; continue }
		if (isU && c === esc && i + 1 < inner.length) {
			const plus = inner[i + 1] === '+'
			const width = plus ? 6 : 4
			const hex = inner.slice(i + (plus ? 2 : 1), i + (plus ? 2 : 1) + width)
			const cp = /^[0-9A-Fa-f]+$/.test(hex) && hex.length === width ? parseInt(hex, 16) : -1
			if (cp >= 0 && cp <= 0x10ffff && !(cp >= 0xd800 && cp <= 0xdfff)) {
				out += String.fromCodePoint(cp)
				i += (plus ? 2 : 1) + width
				continue
			}
		}
		out += c
		i += 1
	}
	return out
}
function toBoundaryText(sql: string, keepQuotedName?: string): string {
	const { masked, skip } = maskBlockComments(sql, { escapeStrings: true, dollarQuotes: true })
	// Flatten every block-comment token `<sep><index><sep> ` to a single space. sep is chosen
	// to be absent from the input, so `skip` only ever jumps a real mask token (it also
	// swallows the trailing space the masker appends).
	let noBlockComments = ''
	for (let i = 0; i < masked.length; ) {
		const j = skip(masked, i)
		if (j === -1) { noBlockComments += masked[i]; i += 1 }
		else { noBlockComments += ' '; i = j }
	}
	// The remaining atoms are line comments, strings, quoted identifiers (plain or U&),
	// dollar-quotes and E-strings: a line comment is not content (space), the rest are content
	// (a single 'x'), except a quoted identifier kept by keepQuotedName, which is emitted as the
	// canonical `"<name>"` spelling so the guard's SET/RESET regexes recognise it no matter how
	// it was written (plain or U&, any casing).
	const scan = keepQuotedName === undefined ? PG_ATOM_SCAN : PG_KEEP_SCAN
	scan.lastIndex = 0
	let out = ''
	let pos = 0
	let m: RegExpExecArray | null
	while ((m = scan.exec(noBlockComments)) !== null) {
		out += noBlockComments.slice(pos, m.index)
		const tok = m[0]
		const keep = keepQuotedName !== undefined && (tok.startsWith('"') || tok.startsWith('u&') || tok.startsWith('U&')) && decodeQuotedIdentifier(tok).toLowerCase() === keepQuotedName.toLowerCase()
		out += tok.startsWith('--') ? ' ' : keep ? `"${keepQuotedName}"` : 'x'
		pos = m.index + m[0].length
	}
	out += noBlockComments.slice(pos)
	return out
}
function isSingleStatement(sql: string): boolean {
	// A single statement may end in any number of trailing ';'/whitespace, so strip that run
	// and test whether a ';' still remains: if it does, a second, non-empty statement follows.
	return !toBoundaryText(sql).replace(/[\s;]+$/, '').includes(';')
}

// Splits a toBoundaryText output into top-level statements on ';'. A ';' inside a
// BEGIN ATOMIC ... END body (the SQL-standard CREATE FUNCTION/PROCEDURE body) is part of
// the body, not a statement separator, and the body's closing END is the body's terminator,
// never the transaction END command - so the whole CREATE FUNCTION reads as ONE statement
// and neither a body statement nor the closing END is mistaken for a tx-control keyword or a
// SET/RESET of the pinned parameter. CASE ... END inside the body is tracked too, so its END
// does not close the atomic body early. Strings, quoted identifiers, dollar-quotes and
// comments were already flattened to 'x'/' ' by toBoundaryText, so these tokens appear only
// as code here. A bare BEGIN (a transaction) is deliberately not tracked: its paired END must
// still surface as a tx-control hit.
function splitStatements(boundary: string): string[] {
	const parts: string[] = []
	const stack: Array<'atomic' | 'case'> = []
	let start = 0
	// Alternation order matters: BEGIN ATOMIC must win over a bare BEGIN. A keyword is matched
	// as a WHOLE token on BOTH sides - the lookahead stops a prefix (BEGINNING/CASES/ENDING),
	// and the lookbehind stops an identifier that merely ends in the keyword (weekend, atbegin):
	// `weekend` must not close a body early and `atbegin atomic` must not open a phantom one.
	const ident = String.raw`[A-Za-z0-9_$\x80-\u{10FFFF}]`
	// PostgreSQL treats exactly these as whitespace: space, tab, newline, carriage
	// return, form feed and vertical tab. Form feed was the one the previous
	// `[ 	\r\n]` classes missed, and vertical tab was still missing after that fix,
	// so a routine header/body written with either as the separator was not
	// recognised - the body's ';' split the statement and its END was then read as the
	// transaction END. One shared class keeps the header and body in agreement
	// (#11, #12).
	const ws = String.raw`[ 	\n\r\f\v]`

	// A BEGIN ATOMIC only opens a routine body where a CREATE FUNCTION / CREATE PROCEDURE
	// header precedes it. The prefix up to the match is code only (atoms were flattened to
	// 'x'/' ' by toBoundaryText) and cannot contain a ';' (one would have closed the statement
	// first), so testing it for a CREATE-routine header is exact. Keyword boundaries use the
	// same ident class as the scanner below: CREATE/FUNCTION/PROCEDURE must be whole tokens,
	// never the prefix/suffix of a longer identifier.
	const CREATE_ROUTINE = new RegExp(`^${ws}*CREATE(?!${ident})[\\s\\S]*?(?<!${ident})(?:FUNCTION|PROCEDURE)(?!${ident})`, 'iu')
	// END and CASE act as a terminator/opener only by syntactic role, never by the bare token:
	// PostgreSQL lets a reserved keyword be an output/table alias with or without AS, so inside
	// a BEGIN ATOMIC body both `SELECT 1 AS end` and `SELECT 1 end` are column aliases (not the
	// body's closing END), and `SELECT 1 case` is an alias, not a CASE expression. An alias
	// always FOLLOWS an expression, so the code right before it (whitespace only) is a value: an
	// identifier/number/keyword (left as-is by toBoundaryText), a string/quoted identifier/
	// dollar-quote (flattened to 'x'), a closing ')'/']', or the trailing '.' of a float literal
	// (`SELECT 1. end`). A closing END is preceded by ';' or nothing, an opening CASE by a clause
	// keyword or ','/'('/operator - never by a value. (#12, #25, #26)
	const VALUE_END = new RegExp(`(?:${ident}|\\)|\\]|\\.)${ws}*$`, 'u')
	const re = new RegExp(
		`(?<!${ident})BEGIN${ws}+ATOMIC(?!${ident})` +
		`|(?<!${ident})BEGIN(?!${ident})` +
		`|(?<!${ident})CASE(?!${ident})` +
		`|(?<!${ident})END(?!${ident})` +
		`|;`,
		'giu',
	)
	let m: RegExpExecArray | null
	while ((m = re.exec(boundary)) !== null) {
		const tok = m[0].toUpperCase()
		if (tok === ';') {
			if (!stack.includes('atomic')) {
				parts.push(boundary.slice(start, m.index))
				start = m.index + 1
			}
		} else if (tok.startsWith('BEGIN') && tok.includes('ATOMIC')) {
			// A routine body's BEGIN ATOMIC only ever follows a CREATE FUNCTION / CREATE
			// PROCEDURE header. Anywhere else the words are ordinary identifiers - `SELECT begin
			// atomic FROM t` is `begin AS atomic`, a column and its alias - and must NOT open a
			// phantom body that would swallow every later ';' (and a trailing COMMIT that ends the
			// managed transaction). A statement that merely BEGINS with BEGIN (a transaction) also
			// fails the CREATE-routine test and stays tx control.
			if (CREATE_ROUTINE.test(boundary.slice(start, m.index))) stack.push('atomic')
		} else if (tok === 'CASE') {
			// A CASE that follows a value is a bare alias (`SELECT 1 case`): it must not open a
			// phantom CASE whose END would pop the atomic body off the stack, leaving the body's
			// own END to be read as a transaction END. (#12, #25)
			if (!VALUE_END.test(boundary.slice(0, m.index))) stack.push('case')
		} else if (tok === 'END') {
			// A closing END follows ';'/nothing (a statement boundary), an alias follows a value
			// (`SELECT 1 end`), and a CASE's END also follows a value. Only a structural END pops:
			// a CASE's END pops 'case', a body's END (open 'atomic') pops it, a top-level END
			// leaves the stack empty for txControlStatement. An alias must not pop anything. (#12, #25)
			if (VALUE_END.test(boundary.slice(0, m.index))) {
				if (stack[stack.length - 1] === 'case') stack.pop()
			} else {
				stack.pop() // body's closing END (open 'atomic') or a top-level END (empty stack)
			}
		}
	}
	parts.push(boundary.slice(start))
	return parts
}

// A transaction-control statement (COMMIT, ROLLBACK, BEGIN, END, START TRANSACTION, ...)
// that would end or replace the transaction execTxDynamic manages. Matched on the leading
// keyword of each top-level statement, in code only - strings, quoted identifiers,
// dollar-quotes and comments are atoms, so a keyword inside them is never a hit. Returns
// the offending keyword (upper-cased) or undefined when every statement is safe.
// A pg unquoted identifier continues through $ and any non-ASCII code point (the server's
// ident_cont class includes them), so JS \b - an ASCII word boundary - is the wrong test
// here: it reads `COMMIT$foo` / `COMMIT🙂` as the keyword COMMIT plus a boundary. Match the
// WHOLE leading token instead: the negative lookahead rejects a keyword that is only the
// prefix of a longer identifier (START/PREPARE must still be followed by TRANSACTION).
const TX_CONTROL_KEYWORD = /^(?:COMMIT|ROLLBACK|END|ABORT|BEGIN|START\s+TRANSACTION|PREPARE\s+TRANSACTION)(?![A-Za-z0-9_$\x80-\u{10FFFF}])/iu
function txControlStatement(sql: string): string | undefined {
	const boundary = toBoundaryText(sql)
	for (const rawStmt of splitStatements(boundary)) {
		const stmt = rawStmt.replace(/^\s+/, '')
		const m2 = TX_CONTROL_KEYWORD.exec(stmt)
		if (m2 === null) continue
		// ROLLBACK [ WORK | TRANSACTION ] TO [ SAVEPOINT ] keeps the transaction open -
		// not a control statement; only a bare ROLLBACK (full rollback) is. Comments were
		// flattened to spaces in toBoundaryText, so `ROLLBACK /* c */ TO SAVEPOINT s` (even
		// with the comment flush against both keywords) still matches the whitespace
		// separator and is not mistaken for a full rollback. TO is matched as a whole token
		// for the same identifier-boundary reason as TX_CONTROL_KEYWORD.
		if (/^ROLLBACK\s+(?:(?:WORK|TRANSACTION)\s+)?TO(?![A-Za-z0-9_$\x80-\u{10FFFF}])/iu.test(stmt)) continue
		return m2[0].toUpperCase()
	}
	return undefined
}

// The placeholder scanner below assumes standard_conforming_strings = on: an escape inside
// a literal is only parsed that way when the server is in that mode, and a doubled quote
// only exists where the server treats the literal accordingly. The session is pinned to on
// at connect (_clientConfig), so a statement that would change the mode away from on would
// break the scan for every later query on the same pooled session. Detected like
// txControlStatement: on the leading keyword of each top-level statement, in code only, so
// a keyword inside a string, quoted identifier, dollar-quote or comment is never a hit.
// RESET ALL and DISCARD ALL are covered too: both revert the parameter to the role/database
// default, which may be off even though the session was started with on.
function changesStandardConformingStrings(sql: string): boolean {
	// The parameter name may be written bare (standard_conforming_strings, case-insensitive)
	// or quoted ("standard_conforming_strings", in any ASCII casing - PostgreSQL looks up GUC
	// names without regard to ASCII case even for a quoted identifier). toBoundaryText flattens
	// quoted identifiers to 'x', so it is passed the target name to keep any quoted identifier
	// whose decoded name matches it (case-insensitively) visible; any other quoted identifier
	// still flattens, so a SET of a different parameter whose value merely mentions the name
	// never matches. set_config(...) / a server-side function that flips the mode is NOT
	// detected: this is a direct-command guard, not a guarantee of session state (accepted
	// limitation - _clientConfig still pins the mode at connect).
	const boundary = toBoundaryText(sql, 'standard_conforming_strings')
	for (const rawStmt of splitStatements(boundary)) {
		const stmt = rawStmt.replace(/^\s+/, '')
		// SET [ SESSION | LOCAL ] <name> [ = | TO ] ... (any value: the mode is pinned to on,
		// so even a redundant = on is rejected as unsupported). A dotted name is a DIFFERENT
		// (custom) parameter - the boundary must also reject '.', or `standard_conforming_strings.example`
		// would be read as the pinned setting. (#26)
		if (/^SET(?:\s+(?:SESSION|LOCAL))?\s+standard_conforming_strings(?![A-Za-z0-9_$\x80-\u{10FFFF}.])/iu.test(stmt)) return true
		// SET/SESSION/LOCAL and the quoted name are all matched ASCII case-insensitively:
		// PostgreSQL accepts any casing of the keyword and resolves the quoted GUC name without
		// regard to case, so `SET "STANDARD_CONFORMING_STRINGS" = off` is the same parameter.
		// The boundary after the closing quote rejects a continuation in either spelling: a
		// following identifier character (a second, unquoted token glued to the quote) and a
		// following double quote - `""` is an escaped quote, so the identifier is longer than
		// the pinned name (`"standard_conforming_strings""` is a DIFFERENT parameter). (#11)
		if (/^SET(?:\s+(?:SESSION|LOCAL))?\s*"standard_conforming_strings"(?![A-Za-z0-9_$\x80-\u{10FFFF}".])/iu.test(stmt)) return true
		// RESET [ SESSION | LOCAL ] (<name> | ALL): ALL reverts the parameter to the
		// role/database default, which may be off even though the session started with on. ALL
		// is matched as a whole keyword - a RESET of a different parameter whose name merely
		// STARTS with "all" (e.g. RESET allocation) is not this and must not be blocked.
		if (/^RESET(?:\s+(?:SESSION|LOCAL))?\s+(?:ALL(?![A-Za-z0-9_$\x80-\u{10FFFF}])|standard_conforming_strings(?![A-Za-z0-9_$\x80-\u{10FFFF}.]))/iu.test(stmt)) return true
		// RESET/SESSION/LOCAL and the quoted name: same ASCII case-insensitivity as SET, and
		// the same closing-quote boundary check (a following `"` is an escaped quote). (#11)
		if (/^RESET(?:\s+(?:SESSION|LOCAL))?\s*"standard_conforming_strings"(?![A-Za-z0-9_$\x80-\u{10FFFF}".])/iu.test(stmt)) return true
		// DISCARD ALL reverts every session GUC (standard_conforming_strings included) to the
		// database default, which may be off - the same hazard as RESET ALL, so it is rejected too.
		if (/^DISCARD\s+ALL(?![A-Za-z0-9_$\x80-\u{10FFFF}])/iu.test(stmt)) return true
	}
	return false
}

// A native positional reference ($1, $2, ...) in code. The adapter binds parameters by
// name (:name) and numbers the resolved placeholders from $1, so a query that already
// contains a positional reference would collide silently: `SELECT $1 AS a, :x AS b`
// rewrites to `SELECT $1 AS a, $1 AS b` and both columns receive x's value while the
// user's own $1 is never bound. Reject it up front instead of returning a wrong result.
// Detected in code only - toBoundaryText flattens strings, quoted identifiers, dollar-quotes
// and comments to 'x'/' ', so a $N inside one is text, not a reference - and the lookbehind
// skips a $ that continues a longer identifier (`my$1` is the identifier my$1, never the
// parameter $1), matching the server's own lexer, where $ is an identifier-continuation
// character. (#scan-0022)
function positionalReference(sql: string): string | undefined {
	const m = new RegExp(String.raw`(?<![A-Za-z0-9_$\x80-\u{10FFFF}])\$\d+`, 'u').exec(toBoundaryText(sql))
	return m === null ? undefined : m[0]
}

// Converts :name placeholders to $1, $2, ... and collects values.
// Same :name used multiple times maps to the same $N. A colon inside a string literal, a
// quoted identifier or a comment is left as it is.
function buildQuery(query: string, params: TDbParam[]): { text: string; values: unknown[] } {
	// Pin standard_conforming_strings = on for the scanner (see the helper above): a query
	// that would change the mode is rejected before any pool slot is borrowed or any
	// placeholder is resolved, so a session can never drift to off and corrupt later scans.
	if (changesStandardConformingStrings(query)) throw new Error('pg: standard_conforming_strings is pinned to on for the adapter; SET/RESET/DISCARD ALL of it is not supported')
	const positional = positionalReference(query)
	if (positional !== undefined) throw new Error(`pg: positional parameter ${positional} is not supported - bind parameters by name (:name)`)
	const nameToIndex = new Map<string, number>()
	const values: unknown[] = []
	// Count each name once up front: a name that appears more than once is ambiguous wherever
	// a placeholder references it, whether the entries are the same object listed twice or two
	// distinct objects sharing the name (the previous `params.some((p) => p !== found && ...)`
	// compared by reference identity, so one object twice slipped through). Reject a duplicate
	// only for a name a placeholder actually uses - unused duplicates are left alone.
	const counts = new Map<string, number>()
	for (const p of params) counts.set(p.name, (counts.get(p.name) ?? 0) + 1)
	// pg nests block comments; mask them (nesting included) before the placeholder scan
	// so a :name inside an outer comment is not rewritten, then restore the tokens after.
	const { masked, restore, skip } = maskPgBlockComments(query)
	const rewritten = mapPlaceholders(masked, (name) => {
		if (!nameToIndex.has(name)) {
			const count = counts.get(name)
			if (count === undefined) throw new Error(`pg: param not found: ${name}`)
			// A placeholder may only bind an unambiguous name: two parameters sharing it
			// would otherwise have the array order silently pick which value is sent and
			// which direction is checked. Unused duplicate names are left alone - only a
			// name a placeholder actually references is resolved here.
			if (count > 1) throw new Error(`pg: duplicate parameter name: ${name}`)
			const found = params.find((p) => p.name === name)!
			if (found.direction !== undefined && found.direction !== 'in') throw new Error(`pg: ${found.direction} parameters are not supported`)
			values.push(found.value)
			nameToIndex.set(name, values.length)
		}
		return `$${nameToIndex.get(name)}`
	}, undefined, SQL_ATOM_PG, false, true, skip)
	return { text: restore(rewritten), values }
}

// Result commands that report affected rows. Keying off this whitelist (not "!== 'SELECT'")
// keeps FETCH/COPY/CREATE TABLE AS from surfacing a spurious count and keeps
// INSERT..RETURNING reporting its real one.
const DML_COMMANDS = new Set(['INSERT', 'UPDATE', 'DELETE', 'MERGE'])
function isDmlCommand(command: string): boolean {
	return DML_COMMANDS.has(command)
}

// pg's Result cannot distinguish "no RowDescription" from "a RowDescription with zero
// columns": both leave `fields` [] and neither populates the internal parsers, so a result
// set with zero columns (`SELECT FROM generate_series(1, 2)`, or FETCH over a zero-column
// cursor) and a command that sent no RowDescription look identical after the fact. The
// command tag is NOT a reliable substitute: CREATE TABLE ... AS SELECT reports tag SELECT
// but sends no RowDescription, so a CTAS would be misread as the first recordset. Track
// RowDescription receipt per result instead: wrap the two Query hooks so handleRowDescription
// marks the current result as having received one, and handleCommandComplete defaults a
// result that completed WITHOUT one to false. The marker is the authoritative recordset
// signal for real pg results; non-pg mock results (no marker) fall back to the old
// column/command-tag heuristic below. Additive only - the wrapped hooks call their
// originals first, so nothing else changes. The marker is written non-enumerably so a
// consumer's own pg results keep their serialization shape (#25).
const VV_ROW_DESCRIPTION = '_vvRowDescription'
;(function trackPgRowDescription(): void {
	type PgQueryProto = {
		handleRowDescription?: (msg: unknown) => void
		handleCommandComplete?: (msg: unknown, connection: unknown) => void
		__vvRowDescriptionPatch?: boolean
	}
	const proto = Query.prototype as unknown as PgQueryProto
	if (proto.__vvRowDescriptionPatch) return
	proto.__vvRowDescriptionPatch = true
	const current = (q: Query): Record<string, unknown> | undefined =>
		(q as unknown as { _result?: Record<string, unknown> })._result
	// Non-enumerable so the marker stays out of JSON.stringify / Object.keys of a consumer's
	// own pg results: importing this adapter must not change the shape of results it does not
	// own. (#25)
	const mark = (result: Record<string, unknown>, value: boolean): void => {
		Object.defineProperty(result, VV_ROW_DESCRIPTION, {
			value,
			enumerable: false,
			writable: true,
			configurable: true,
		})
	}
	const originalRowDescription = proto.handleRowDescription
	if (originalRowDescription) {
		proto.handleRowDescription = function (this: Query, msg: unknown): void {
			originalRowDescription.call(this, msg)
			const result = current(this)
			if (result) mark(result, true)
		}
	}
	const originalCommandComplete = proto.handleCommandComplete
	if (originalCommandComplete) {
		proto.handleCommandComplete = function (this: Query, msg: unknown, connection: unknown): void {
			originalCommandComplete.call(this, msg, connection)
			// A result that completed without a preceding RowDescription never had one: stamp
			// it false so a real CTAS (tag SELECT, no RowDescription) is not read as a
			// recordset. Only default - a result that did receive one already holds true.
			const result = current(this)
			if (result && result[VV_ROW_DESCRIPTION] === undefined) mark(result, false)
		}
	}
})()
// true when a RowDescription was received for the result, false when it completed without
// one, undefined for a non-pg mock result (the caller then falls back to the heuristic).
function receivedRowDescription(r: QueryResult): boolean | undefined {
	const v = (r as unknown as { _vvRowDescription?: boolean })._vvRowDescription
	return v === true || v === false ? v : undefined
}

// Fallback recordset signal for mock results (which carry no RowDescription marker): SELECT
// and FETCH are row-returning commands, so a mock that reports tag SELECT/FETCH with zero
// columns still counts as a recordset. Real pg results never rely on this - the marker wins.
const ROW_RETURNING_COMMANDS = new Set(['SELECT', 'FETCH'])

// Marks a release wrapper installed by _track, linking it to the release it replaced. pg's
// pool reassigns client.release on every acquire, but a mock returning the SAME object across
// acquires would otherwise make the second _track wrap the first wrapper (chaining), so only
// the first acquire's release would actually run. Unwrapping via this marker re-tracks against
// the original release every time.
const WRAPPED_RELEASE = Symbol('vvWrappedRelease')

// One admission slot tracked per pool instance (see _poolAdmission): a queued connect() waits
// here until a client of the SAME pool is returned, so an old pool being torn down can never
// gate a fresh pool built by a concurrent connect().
type TAdmissionEntry = {
	waiter: { pool: Pool; reject: (err: Error) => void; cancel?: () => void }
	start: () => void
	dispose: (() => void) | undefined
}

// pg's object mode silently loses a value in two shapes: same-named columns collapse into one
// (for `SELECT 1 AS x, 2 AS x` the row carries only one `x`), and a column named `__proto__`
// is assigned through the plain object's prototype accessor, so it never becomes an own
// property of the row (its value is dropped). Reject both up front (before any row is
// delivered) instead of changing the row contract (.ai/.agreed.md пункт 14 keeps the callback
// `(event) => void` with object rows). The error carries a synthetic code so a callback that
// re-throws it is still classified as a query error (isDbError), not the user's own throw.
function columnError(fields: FieldDef[]): TDbError | undefined {
	const seen = new Set<string>()
	for (const f of fields) {
		if (f.name === '__proto__') {
			return toDbError(Object.assign(new Error('pg: column name "__proto__" is not representable in pg object mode; its value would be silently lost'), { code: 'UNSAFE_COLUMN' }), 'query')
		}
		if (seen.has(f.name)) {
			return toDbError(Object.assign(new Error(`pg: duplicate column name "${f.name}" in the result set; pg object mode would silently overwrite one of the values`), { code: 'DUPLICATE_COLUMN' }), 'query')
		}
		seen.add(f.name)
	}
	return undefined
}

// A rejected promise that already has a no-op catch attached: a fire-and-forget exec() that
// never awaits must not surface as an unhandledRejection, but the returned promise still
// rejects so `await exec()` keeps seeing the error. The early rejections (closed, aborted,
// buildQuery) all funnel through here instead of a bare Promise.reject.
const rejected = (err: TDbError): Promise<never> => {
	const p = Promise.reject(err)
	p.catch(() => {})
	return p
}
// Drops a client whose socket was ripped (abort / timeout). Such a client emits 'error'
// asynchronously, after this adapter has already removed its own listener, and pg's pool
// only listens on *idle* clients - so an 'error' on a released, listener-less client is an
// unhandled event that throws. A dropped client never returns to the pool, so the no-op
// listener left behind cannot accumulate.
function dropClient(client: PoolClient): void {
	client.on('error', () => {})
	client.release(true)
}

// A ROLLBACK issued only to clear a leftover transaction before returning a client to the
// pool should be a single quick round-trip; a server that has stopped answering must not
// hold the release forever behind a graceful ROLLBACK that never completes. Resolves true
// when the ROLLBACK settled in time, false on timeout, and rejects when the driver rejected
// the ROLLBACK (the call site drops the client on either false or rejection).
const PG_ROLLBACK_TIMEOUT_MS = 15_000
async function rollbackBounded(client: PoolClient): Promise<boolean> {
	let timer: ReturnType<typeof setTimeout> | undefined
	const fallback = new Promise<boolean>((res) => { timer = setTimeout(() => res(false), PG_ROLLBACK_TIMEOUT_MS) })
	try {
		return await Promise.race([client.query('ROLLBACK').then(() => true), fallback])
	} finally {
		if (timer !== undefined) clearTimeout(timer)
	}
}

export class PgAdapter implements IDbAdapterInternal {
	constructor(private readonly p: TConnPg) {
		assertTimeoutMs('pg: connectTimeout', p.connectTimeout)
	}

	versionQuery(): string { return 'SELECT version() AS ver' }
	pingQuery(): string { return 'SELECT 1 AS p' }

	private _pool?: Pool
	// connect() calls still waiting for a pool slot, each tagged with the pool instance it
	// waits on. pg-pool's end() tears down idle and checked-out clients but leaves queued
	// borrowers hanging forever, so close() must reject the waiters bound to the pool it is
	// ending - otherwise an exec()/execStream() that is queued when close() runs never settles.
	private _pendingConnects = new Set<{ pool: Pool; reject: (err: Error) => void; cancel?: () => void }>()
	// Admission serialized in front of pool.connect(): pg-pool keeps its own FIFO of connect()
	// waiters with no cancellation, so an aborted call left queued there would accumulate
	// without bound (connectTimeout is off) and take a slot ahead of live ones. At most `max`
	// requests reach the pool at once; the rest wait in the pool's admission queue, where a
	// cancel removes the entry before it ever enters pg-pool's queue. `max` is read from the
	// pool so it stays in sync with the driver's default (10) and any poolMax the adapter grows
	// later. The counter and queue are PER POOL INSTANCE: close() detaches the old pool while a
	// concurrent connect() may build a fresh one, and each must gate its own slots - a shared
	// counter would let the old pool's still-outstanding slots block the new pool's admission
	// (and vice versa), a deadlock when close() runs with every old slot still checked out.
	private _poolAdmission = new Map<Pool, { outstanding: number; queue: TAdmissionEntry[] }>()
	private _admissionFor(pool: Pool): { outstanding: number; queue: TAdmissionEntry[] } {
		let a = this._poolAdmission.get(pool)
		if (!a) { a = { outstanding: 0, queue: [] }; this._poolAdmission.set(pool, a) }
		return a
	}
	private pool(): Pool {
		if (!this._pool) {
			this._pool = new Pool(this._clientConfig())
			// An idle client that loses its connection emits "error" on the pool; with no
			// listener that would be thrown. The client in use rejects on its own.
			this._pool.on('error', () => {})
		}
		return this._pool
	}

	// Connects through the current pool, registering the waiter so a close() that lands while
	// this connect() is still queued rejects it instead of leaving it pending forever. Admission
	// is serialized in front of pool.connect() (see _poolAdmission): a cancel removes a queued
	// request before it ever reaches pg-pool's uncancellable wait queue, and each returned or
	// dropped client frees one admission slot. connectTimeout is a total budget from the moment
	// connect() is entered - pg-pool's own connectionTimeoutMillis only starts when a NEW client
	// is created, so it cannot bound a wait for an idle slot - one timer covers both the
	// admission wait and pool.connect() itself.
	private connect(signal?: AbortSignal): Promise<PoolClient> {
		const pool = this.pool()
		const max = (pool as unknown as { options?: { max?: number } }).options?.max ?? 10
		const admission = this._admissionFor(pool)
		const timeoutMs = this.p.connectTimeout
		const hasTimeout = timeoutMs !== undefined && timeoutMs !== 0
		return new Promise<PoolClient>((resolve, reject) => {
			const waiter: { pool: Pool; reject: (err: Error) => void; cancel?: () => void } = { pool, reject }
			this._pendingConnects.add(waiter)
			const entry: TAdmissionEntry = { waiter, start: (): void => {}, dispose: undefined }
			// The first settle wins; every later one is a no-op, so a client that arrives after
			// the timeout (or a rejection that lands after close()/abort) is not handed out twice.
			let timer: ReturnType<typeof setTimeout> | undefined
			const clearTimer = (): void => { if (timer !== undefined) { clearTimeout(timer); timer = undefined } }
			const settle = (fn: () => void): boolean => {
				if (!this._pendingConnects.delete(waiter)) return false // close()/timeout/abort already settled
				clearTimer()
				fn()
				return true
			}
			if (hasTimeout) {
				timer = setTimeout(() => {
					timer = undefined
					// Remove the entry while it is still queued, so a slot freed later never starts
					// a connect() for an already-timed-out call, and drop its abort listener.
					const i = admission.queue.indexOf(entry)
					if (i >= 0) {
						admission.queue.splice(i, 1)
						entry.dispose?.()
					}
					settle(() => reject(new Error(`pg: connect timed out after ${timeoutMs} ms`)))
				}, timeoutMs)
				waiter.cancel = clearTimer
			}
			entry.start = (): void => {
				pool.connect().then(
					(c) => {
						// If the waiter is no longer registered, close()/timeout already rejected
						// this connect and settled the promise: resolve(c) would be a no-op and the
						// client would stay checked out, hanging pool.end(). Hand the healthy
						// client back to the pool instead.
						if (settle(() => resolve(this._track(c, pool)))) return
						c.release(false)
						this._slotFreed(pool)
					},
					(err) => {
						this._slotFreed(pool)
						settle(() => reject(err))
					},
				)
			}
			if (admission.outstanding < max) {
				admission.outstanding += 1
				entry.start()
			} else {
				// A cancel while queued removes the request so it never takes a slot; once
				// admitted, the caller's awaitWithSignal races pool.connect() and the healthy
				// late client is returned by the caller. The listener only lives while queued.
				entry.dispose = signal
					? addAbortListener(signal, () => {
						const i = admission.queue.indexOf(entry)
						if (i < 0) return
						admission.queue.splice(i, 1)
						settle(() => reject(abortError(signal.reason)))
					})
					: undefined
				admission.queue.push(entry)
			}
		})
	}

	// Wraps the just-acquired client so its release frees one admission slot. pg's pool
	// reassigns client.release on every acquire, so a fresh client's release is the pool's own
	// _releaseOnce for this checkout. A mock that returns the same object across acquires would
	// have its release already wrapped by a previous _track; unwrap through the WRAPPED_RELEASE
	// marker so the original release runs (and the count is not lost to a chained, already-freed
	// wrapper). The `freed` guard prevents a double release from decrementing the admission count
	// twice and tripping pg's own throwOnDoubleRelease.
	private _track(raw: PoolClient, pool: Pool): PoolClient {
		type ReleaseFn = (err?: boolean | Error) => void
		type Wrapped = ReleaseFn & { [WRAPPED_RELEASE]?: ReleaseFn }
		const asAny = raw as unknown as { release: Wrapped }
		const current = asAny.release
		const release: ReleaseFn = current[WRAPPED_RELEASE] ?? current
		let freed = false
		const wrapper = ((err?: boolean | Error): void => {
			if (freed) return
			freed = true
			release(err)           // return the client to the pool first
			this._slotFreed(pool)  // then free the admission slot of the pool that issued it
		}) as Wrapped
		wrapper[WRAPPED_RELEASE] = release
		asAny.release = wrapper
		return raw
	}

	private _slotFreed(pool: Pool): void {
		// The slot is freed against the pool that issued the client: a late release of an
		// old-pool client must not decrement a fresh pool's counter.
		const admission = this._poolAdmission.get(pool)
		if (!admission) return // the pool was already closed and its admission state dropped
		admission.outstanding = Math.max(0, admission.outstanding - 1)
		this._pump(pool)
	}

	// Admits queued requests while a slot is free. A slot frees when a client is returned (or
	// a connect fails), and only then is pool.connect() called for the next waiter - never while
	// the pool could be full, which is exactly what would queue the request in pg-pool's
	// uncancellable FIFO.
	private _pump(pool: Pool): void {
		const admission = this._poolAdmission.get(pool)
		if (!admission) return
		const max = (pool as unknown as { options?: { max?: number } }).options?.max ?? 10
		while (admission.outstanding < max && admission.queue.length > 0) {
			const entry = admission.queue.shift()!
			entry.dispose?.()
			admission.outstanding += 1
			entry.start()
		}
	}

	private _closePromise?: Promise<void>
	async close(): Promise<void> {
		// A close() that overlaps a previous close() waits for it first, then re-checks: a
		// pool created in between (a connect() during the previous close built a fresh one)
		// must be closed too, not left behind.
		while (this._closePromise) await this._closePromise
		const pool = this._pool
		if (!pool) return
		// Detach the closing pool BEFORE the first await: a concurrent connect() must get a
		// fresh pool (created on demand by pool()), never the one being torn down - otherwise
		// it queues behind a pool whose end() never drains the wait queue.
		this._pool = undefined
		const run = (async () => {
			// Reject every waiter bound to this pool instance, then end it. end() itself does
			// not finish queued borrowers, so without this they would hang forever.
			for (const w of [...this._pendingConnects]) {
				if (w.pool === pool) {
					this._pendingConnects.delete(w)
					w.cancel?.() // drop the connectTimeout timer, so it cannot fire after close() settled the waiter
					w.reject(new Error('pg: the connection pool was closed'))
				}
			}
			// Drop this pool's admission state: its queued entries (whose waiters were just
			// rejected) must be disposed, never started by a later _pump, and their counter must
			// not linger to decrement against a fresh pool built by a connect() during this close.
			const admission = this._poolAdmission.get(pool)
			if (admission) {
				for (const e of admission.queue) e.dispose?.()
				this._poolAdmission.delete(pool)
			}
			try { await pool.end() } catch {}
		})()
		this._closePromise = run
		try {
			await run
		} finally {
			this._closePromise = undefined
		}
	}

	private _sslConfig() {
		const ssl = this.p.ssl
		if (!ssl) return undefined
		if (ssl === true) return { rejectUnauthorized: false }
		// trustServerCertificate is the same flag mssql uses: true = accept the server
		// certificate without verifying it. The driver speaks rejectUnauthorized, so invert.
		return {
			rejectUnauthorized: ssl.trustServerCertificate !== true,
			...(ssl.ca ? { ca: ssl.ca } : {}),
		}
	}

	private _clientConfig() {
		return {
			host:     this.p.host,
			port:     this.p.port ?? 5432,
			database: this.p.database,
			user:     this.p.user,
			password: this.p.password,
			ssl:      this._sslConfig(),
			...(this.p.connectTimeout ? { connectionTimeoutMillis: this.p.connectTimeout } : {}),
			options:  '-c client_encoding=UTF8 -c standard_conforming_strings=on',
		}
	}

	// A backend does not notice its client is gone until it has something to send, so a
	// query cut off on our side would go on to its very end on the server. It is cancelled
	// from a connection of its own; a server that does not answer that either is given up
	// on after a while - this runs in the background and nobody waits for it.
	private _cancelBackend(pid: number): void {
		const c = new Client({ ...this._clientConfig(), connectionTimeoutMillis: 30_000, query_timeout: 30_000 })
		c.on('error', () => {})
		void c.connect()
			.then(() => c.query('SELECT pg_cancel_backend($1)', [pid]))
			.catch(() => {})
			.finally(() => { void c.end().catch(() => {}) })
	}

	// Cancel the running query on the server and rip the socket. A graceful end() would
	// send Terminate, which the backend reads only after the running query has finished -
	// so a stuck query would outlive it. Cancel + destroy is the instant exit shared by
	// execStream's abort and execTxDynamic's timeout teardown, so the two paths cannot
	// drift apart (previously each carried its own copy of these three lines).
	private _teardownClient(client: PoolClient): void {
		const internals = client as unknown as { processID?: number; connection?: { stream?: { destroy(): void } } }
		if (internals.processID) this._cancelBackend(internals.processID)
		try { internals.connection?.stream?.destroy() } catch {}
	}

	async execStream(query: string, params: TDbParam[], callback: (event: TDbStreamEvent) => void, signal?: AbortSignal): Promise<void> {
		// Validate params and rewrite the query before borrowing a pool slot: buildQuery
		// throws on a missing param, and a throw after connect() would occupy the slot
		// (and route the error through a client that was never needed). Same order as
		// mssql, ora and fb.
		let q: ReturnType<typeof buildQuery>
		try {
			q = buildQuery(query, params)
		} catch (err) {
			try { callback({ kind: 'finish', error: toDbError(err, 'query') }) } catch { /* the consumer's finish handler threw */ }
			return
		}
		// A caller that aborted before connect() must not queue a pool slot at all.
		if (signal?.aborted) {
			try { callback({ kind: 'finish', error: abortError(signal.reason) }) } catch { /* the consumer's finish handler threw */ }
			return
		}
		let client: PoolClient
		// Race the slot wait against the signal so an abort during connect() ends the call at
		// once instead of waiting out the queue. The connect() promise keeps running; if it
		// later resolves, that client is returned to the pool (it is healthy - no query ran).
		const connectP = this.connect(signal)
		try {
			client = signal ? await awaitWithSignal(connectP, signal) : await connectP
		} catch (err) {
			if (signal?.aborted) {
				void connectP.then((c) => c.release(false), () => {})
				try { callback({ kind: 'finish', error: abortError(signal.reason) }) } catch { /* the consumer's finish handler threw */ }
			} else {
				try { callback({ kind: 'finish', error: toDbError(err, 'connect') }) } catch { /* the consumer's finish handler threw */ }
			}
			return
		}
		// connect() may have resolved after the deadline already fired: the client arrived but
		// is healthy (no query ran on it), so return it to the pool and report the abort. Do NOT
		// tear it down - that would drop a perfectly good slot.
		if (signal?.aborted) {
			client.release(false)
			try { callback({ kind: 'finish', error: abortError(signal.reason) }) } catch { /* the consumer's finish handler threw */ }
			return
		}
		// The socket is destroyed rather than ended: a graceful end waits for a server
		// that may be the very thing that stopped answering. The query then fails, and the
		// client also emits "error" - with nobody listening that would be thrown. That same
		// event is the one reliable signal that the connection itself died (a SQL error
		// rejects the query but leaves the client healthy), so it also decides whether the
		// client is returned to the pool or dropped.
		let broken = false
		// Once the signal aborts, no further events may reach the consumer (IDbAdapter
		// contract: events that still come after it are not looked at). DbConnection adds
		// its own `settled` guard, but a direct adapter consumer relies on this flag to
		// stop buffered stream rows that a torn-down socket can still deliver before the
		// query rejects.
		let done = false
		// Set when the stream is cancelled mid-flight (a duplicate column in the first
		// row): the query is still streaming on the server, so the client must be dropped
		// in the finally, not handed back as healthy for the next borrower to queue behind
		// the still-running query.
		let dropped = false
		// Set when the query itself rejects: pg can deliver the rejection before processing
		// ReadyForQuery, so getTransactionStatus() may still report the previous 'I' even though a
		// batch like `BEGIN; <stmt that errors>` already opened (and left in a failed state) a
		// transaction. On this path the status read is not trusted - see the finally below.
		let errored = false
		const onError = (): void => { broken = true }
		client.on('error', onError)
		const onAbort = (): void => {
			done = true
			this._teardownClient(client)
		}
		// onAbort/addAbortListener (not addEventListener): a previously-registered listener on the
		// same signal can call stopImmediatePropagation() and silently cancel this one; the
		// disposer is idempotent so the finish/catch/finally paths can each release it.
		const disposeAbort = signal ? addAbortListener(signal, onAbort) : undefined
		try {
			const { text, values } = q
			// Stream one statement's rows over whichever protocol pg picks for it (extended
			// when there are values, simple when not): with a 'row' listener attached pg does
			// not buffer, so rows reach the consumer as they arrive and a huge SELECT does not
			// fill memory. `stream`, not `q`: the outer `q` (the rewritten query) is still in
			// scope here, and shadowing it made the two reads of the name confusing.
			const streamRows = (text: string, values: unknown[]): Promise<void> =>
				new Promise<void>((resolve, reject) => {
					const stream = new Query({ text, values })
					let schemaEmitted = false
					let failed = false
					stream.on('row', (row: Record<string, unknown>, result?: { fields?: FieldDef[] }) => {
						if (done || failed) return
						if (!schemaEmitted) {
							schemaEmitted = true
							const fields = result?.fields ?? []
							const colErr = columnError(fields)
							if (colErr !== undefined) {
								failed = true
								// Reject first, then cancel: the query is still streaming rows on the server,
								// and a plain reject would leave it running while the finally hands the client
								// back as healthy. Cancel it and drop the client (the finally checks `dropped`)
								// so the next borrower never queues behind the still-running query.
								reject(colErr)
								this._teardownClient(client)
								dropped = true
								return
							}
							callback({ kind: 'schema', schema: toSchema(fields) })
							if (done) return
						}

						callback({ kind: 'row', row })
					})
					stream.on('error', (err: Error) => reject(err))
					stream.on('end', (result: { fields?: FieldDef[]; rowCount?: number | null; command?: string }) => {
						if (!done) {
							if (!schemaEmitted) {
								// A zero-row result never fires 'row', so its column check did not run:
								// repeat it here, or `SELECT 1 AS x, 2 AS x WHERE false` would publish a
								// duplicate-name schema and a successful finish.
								const colErr = columnError(result.fields ?? [])
								if (colErr !== undefined) {
									reject(colErr)
									return
								}
								callback({ kind: 'schema', schema: toSchema(result.fields ?? []) })
							}
							// Report rows changed by a DML (whitelist, so FETCH/COPY/CTAS stay out).
							if (!done && result.command !== undefined && isDmlCommand(result.command) && typeof result.rowCount === 'number') {
								callback({ kind: 'rowsAffected', count: result.rowCount })
							}
						}
						resolve()
					})
					client.query(stream)
				})
			if (values.length === 0) {
				// Multi-statement works only on the simple query protocol (no parameters). A
				// single statement streams rows like a parameterized one; a multi-statement
				// batch has no dependable set boundary in the row stream, so it keeps the
				// buffered array-of-results path. Each await is raced against the signal: an
				// abort tears the socket down but the driver's terminal event may arrive late
				// (or never), so the call settles on the signal alone - the stream/query
				// handlers stay attached for that late outcome, and the `done` flag drops it.
				if (isSingleStatement(text)) {
					await awaitWithSignal(streamRows(text, []), signal)
				} else {
					const result = await awaitWithSignal(client.query(text), signal)
					// Abort may have fired during the await: the result was already buffered
					// before the socket was torn down, so the promise still resolved. Skip the
					// emission; the guarded finish below reports the abort instead.
					if (!done) {
						const sets = (Array.isArray(result) ? result : [result]) as QueryResult[]
						for (const rs of sets) {
							const colErr = columnError(rs.fields ?? [])
							if (colErr !== undefined) throw colErr
							callback({ kind: 'schema', schema: toSchema(rs.fields ?? []) })
							if (done) break
							for (const row of rs.rows) {
								callback({ kind: 'row', row })
								if (done) break
							}
							if (done) break
							// Report rows changed by a DML (whitelist, so FETCH/COPY/CTAS stay out).
							if (isDmlCommand(rs.command) && typeof rs.rowCount === 'number') {
								callback({ kind: 'rowsAffected', count: rs.rowCount })
								if (done) break
							}
						}
					}
				}
			} else {
				await awaitWithSignal(streamRows(text, values), signal)
			}
			// Detach the abort handler BEFORE delivering the terminal finish: a consumer that
			// calls abort() from inside its own finish handler must not tear down a connection
			// whose query already completed. The aborted/not-aborted outcome is fixed here.
			disposeAbort?.()
			try {
				if (signal?.aborted) {
					callback({ kind: 'finish', error: abortError(signal.reason) })
				} else {
					callback({ kind: 'finish' })
				}
			} catch { /* the consumer's finish handler threw - nothing left to report */ }
		} catch (err) {
			errored = true
			disposeAbort?.()
			try { callback({ kind: 'finish', error: signal?.aborted ? abortError(signal.reason) : toDbError(err, 'query') }) } catch { /* the consumer's finish handler threw */ }
		} finally {
			// Idempotent safety net for any throw between the paths above and here.
			disposeAbort?.()
			// Decide the release mode first, while the 'error' listener is still attached:
			// a connection-level error during the rollback below must still be captured by
			// onError (the listener is removed only right before the final release/drop).
			let releaseGracefully = true
			if (broken || done || dropped) {
				releaseGracefully = false
			} else if (errored) {
				// The query rejected: pg can deliver the rejection before processing ReadyForQuery,
				// so getTransactionStatus() may still report the previous 'I' even though a batch
				// like `BEGIN; <stmt that errors>` already opened (and left in a failed state) a
				// transaction. Do not trust the status read on an error path: a bounded ROLLBACK
				// clears any leftover transaction AND syncs the protocol before the release decision.
				// On a plain SQL error it is a harmless no-op warning (no transaction was ever open).
				releaseGracefully = await rollbackBounded(client).catch(() => false)
			} else {
				// execStream sends the caller's SQL verbatim, so a batch like `BEGIN; <stmt that
				// errors>` can leave the session in a failed (or open) transaction. ReadyForQuery
				// reports the transaction status: only an idle session may return to the pool. An
				// open/failed/unknown one gets a bounded ROLLBACK, and a stuck or rejected rollback
				// drops the client - the next borrower would otherwise hit 25P02 on a poisoned
				// session left behind by the previous query.
				const status = client.getTransactionStatus()
				if (status !== 'I') {
					releaseGracefully = await rollbackBounded(client).catch(() => false)
				}
			}
			// Remove the error listener before handing the client back: the pool reuses the
			// same PoolClient, so an un-removed listener accumulates one per query and trips
			// MaxListeners (and each stale closure would keep a dead `broken` alive).
			client.removeListener('error', onError)
			// release(true) drops the client from the pool: pass it on a broken connection so
			// a dead socket is not handed to the next query. A plain SQL error keeps the
			// client healthy and is released back normally. A dropped client keeps a no-op
			// 'error' listener (dropClient): the torn-down socket emits 'error' later, and
			// an 'error' on a released, listener-less client would throw.
			// Session state a statement set on the connection (search_path after SET SESSION,
			// timezone, ...) is NOT reset before the client returns to the pool: the next
			// borrower inherits it. Accepted contract limitation - a per-release session reset
			// would cost a round-trip per query and still miss state set outside the adapter.
			if (releaseGracefully) client.release(false)
			else dropClient(client)
		}
	}

	async execTxDynamic<T = void>(cb: TDbTxCb<T>, timeoutMs?: number, external?: AbortSignal): Promise<TResult<T, TDbError>> {
		return withTxTimeout(timeoutMs, async (signal, armCommitDeadline) => {
			let client: PoolClient
			// A caller that aborted before connect() must not queue a pool slot at all.
			if (signal.aborted) return { ok: false, error: abortError(signal.reason) }
			// Race the slot wait against the signal so an abort during connect() ends the call
			// at once instead of waiting out the queue. The connect() promise keeps running; if
			// it later resolves, that client is returned to the pool (it is healthy - no query
			// ran on it).
			const connectP = this.connect(signal)
			try {
				client = await awaitWithSignal(connectP, signal)
			} catch (err) {
				if (signal.aborted) {
					void connectP.then((c) => c.release(false), () => {})
					return { ok: false, error: abortError(signal.reason) }
				}
				return { ok: false, error: toDbError(err, 'connect') }
			}
			// connect() may have resolved after the deadline already fired: the client arrived
			// but is healthy (BEGIN has not run), so return it to the pool and report the abort -
			// tearing it down would drop a perfectly good slot. Checked before any listener or
			// abort subscription is installed, so there is nothing to remove or dispose of: the
			// slot is released directly and the function exits before the cleanup paths exist.
			if (signal.aborted) {
				client.release(false)
				return { ok: false, error: abortError(signal.reason) }
			}
			// A connection lost with no query in flight emits "error" on the client; with
			// nobody listening that would be thrown. Queries reject on their own. The same
			// event marks the connection as broken so release() drops it instead of returning
			// a dead socket to the pool.
			let broken = false
			// A secondary signal so a connection loss unblocks the callback: the callback must
			// observe cancellation when the connection dies too (not only on the deadline or
			// external abort), otherwise a callback that waits on its signal with no deadline
			// would hang the transaction forever with the client stuck borrowed.
			const cbController = new AbortController()
			const disposeLink = addAbortListener(signal, () => cbController.abort(signal.reason))
			// Resolved the moment the connection dies, so the callback can be raced against
			// loss instead of waiting for a callback that may never observe the abort (no
			// deadline), or surfacing the callback's own rejection as the outcome.
			let connLost: TDbError | undefined
			let onConnLost!: (error: TDbError) => void
			const connLostPromise = new Promise<TDbError>((resolve) => { onConnLost = resolve })
			const onError = (err?: unknown): void => {
				broken = true
				// A socket 'error' after a deliberate teardown (the deadline fired and ripped the
				// socket) is not a spontaneous loss: the abort must win, not a connection error.
				// Only a spontaneous loss (signal still pending) sets connLost.
				if (signal.aborted) return
				const msg = err instanceof Error ? err.message : (err == null ? 'the connection was lost' : String(err))
				connLost = { message: `pg: the connection was lost while the transaction was running; it was not committed (${msg})`, kind: 'tx', code: 'CONNECTION_LOST' }
				cbController.abort(connLost)
				onConnLost(connLost)
			}
			client.on('error', onError)
			// On a timeout a graceful end() would send Terminate, which the backend only
			// reads after the running query has finished - so a stuck query would outlive
			// it. Cancel it on the server and rip the socket, as execStream's onAbort does.
			// The slot must be released here, not only in the finally: while the callback
			// still hangs the finally is unreachable, and a torn-down client left held would
			// exhaust the pool. `released` makes the release idempotent so the finally (and
			// the early-abort path) never release twice.
			let released = false
			const teardown = (): void => {
				// Check and set `released` BEFORE the socket rip: a teardown already run (the
				// deadline fired, the socket was destroyed and the client dropped) must not re-rip
				// and re-cancel the same backend when the callback then returns with an exec() still
				// in flight and this runs a second time - _cancelBackend would otherwise send another
				// pg_cancel_backend for the same PID.
				if (released) return
				released = true
				this._teardownClient(client)
				dropClient(client)
			}
			// Best-effort rollback on the way out of a failed transaction. A ROLLBACK that
			// itself errors leaves the session in an unknown state (possibly still inside the
			// transaction): mark the client broken so release() drops it from the pool instead
			// of handing a possibly-open session to the next caller. The original error is
			// untouched - rollback is cleanup, never a replacement for the failure that got us
			// here.
			const rollback = async (): Promise<void> => {
				if (signal.aborted) return
				// Bound the ROLLBACK round-trip: a server that stopped answering must not hold
				// the slot forever behind a graceful ROLLBACK that never completes. rollbackBounded
				// resolves false on timeout and rejects when the driver refused; either way the
				// client is no longer trusted, so mark it broken for release() to drop it (the
				// original operation error is preserved by the callers).
				const ok = await rollbackBounded(client).catch(() => false)
				if (!ok) broken = true
			}
			// addAbortListener (not addEventListener): a previously-registered listener on the
			// same signal can call stopImmediatePropagation() and silently cancel this one. The
			// returned disposer releases the subscription in the finally below.
			const disposeTeardown = addAbortListener(signal, teardown)
			// Set up just before cb() is raced (see below): an abort must also settle the race,
			// not only a connection loss. Declared here so the finally can dispose it even when
			// the callback never starts (the connLost early-return above the race).
			let disposeRaceAbort: (() => void) | undefined
			try {
				await client.query('BEGIN')
				// BEGIN may have resolved after the deadline fired mid-await: teardown already
				// ripped the socket and dropped the client, but re-check so the callback does not
				// run side effects after the caller already holds 'aborted'.
				if (signal.aborted) return { ok: false, error: abortError(signal.reason) }
				let closed = false
				const inFlightExecs = new Set<Promise<TDbTxResult>>()
				// The first exec() that failed outright (buildQuery threw, or the query
				// rejected). A callback that awaited and ignored such a rejection must not
				// commit over a statement the server may not have applied: remember it and
				// fail the COMMIT below.
				let firstExecError: TDbError | undefined
				const exec = (query: string, params: TDbParam[]): Promise<TDbTxResult> => {
					// Lifecycle guard: once the callback has returned (or thrown), exec must
					// reject before touching the driver - the client is about to be released
					// or rolled back, and a late call would run SQL outside this transaction
					// or inside another call's transaction. Not async, so the abort/closed
					// rejections are explicit (an async wrapper would be an untracked second
					// promise a fire-and-forget caller could leave unhandled).
					if (closed) return rejected(toDbError(new Error('pg: transaction is closed; exec cannot be used after the callback returns'), 'tx'))
					if (signal.aborted) return rejected(abortError(signal.reason))
					// A connection already lost has no valid socket: fail now rather than let
					// client.query() hang on a dead connection.
					if (connLost) return rejected(connLost)
					let q: ReturnType<typeof buildQuery>
					try {
						q = buildQuery(query, params)
					} catch (err) {
						// buildQuery throws synchronously on a missing param; the explicit
						// rejection keeps exec(...).catch(...) seeing it, and tagging it
						// 'query' keeps it from being misreported as 'user'. Recorded even
						// though it rejects before joining inFlightExecs: a fire-and-forgot call
						// must not leak an unhandledRejection, and the COMMIT below must not
						// proceed over it.
						const e = toDbError(err, 'query')
						if (firstExecError === undefined) firstExecError = e
						return rejected(e)
					}
					// Forbid statements that end or replace the managed transaction (COMMIT,
					// ROLLBACK, BEGIN, END, START TRANSACTION, ...): a callback running its own
					// COMMIT and then throwing would make the adapter's later ROLLBACK a no-op
					// while the change was already applied - the reported callback error would no
					// longer match what the server did. Block before send (checking the response
					// command tag is too late), on the rewritten text so a keyword inside a string,
					// quoted identifier, dollar-quote or comment is never a hit. Recorded in
					// firstExecError so a callback that swallows the rejection still cannot commit.
					const offending = txControlStatement(q.text)
					if (offending !== undefined) {
						const e = toDbError(new Error(`pg: exec() received a transaction-control statement (${offending}) that would end or replace the managed transaction; COMMIT/ROLLBACK/BEGIN/END and START TRANSACTION are owned by the adapter - run them outside the transaction callback`), 'tx')
						if (firstExecError === undefined) firstExecError = e
						return rejected(e)
					}
					const p = client.query({ text: q.text, values: q.values }).then(
						(res) => {
							// A parameterless multi-statement query runs the simple protocol,
							// whose results pg delivers as an array of per-statement results
							// (each with its own rows/command/rowCount).
							if (Array.isArray(res)) {
								// README contract: a transaction statement returns a single set —
								// the first recordset, the rest dropped (same as mssql). A DML
								// statement contributes no recordset, so "first recordset" = the
								// first result the server sent a RowDescription for. RowDescription
								// receipt is tracked per result (VV_ROW_DESCRIPTION): the command
								// tag alone is not reliable because CREATE TABLE ... AS SELECT
								// reports tag SELECT but sends no RowDescription, so a CTAS must
								// not shadow the first real set. Non-pg mock results carry no
								// marker and fall back to the column/command-tag heuristic.
								const first = res.find((r) => {
									const rd = receivedRowDescription(r)
									return rd !== undefined ? rd : (r.fields?.length ?? 0) > 0 || ROW_RETURNING_COMMANDS.has(r.command)
								})
								const colErr = first ? columnError(first.fields ?? []) : undefined
								if (colErr !== undefined) throw colErr
								const dml = res.filter((r) => isDmlCommand(r.command))
								const affected = dml.reduce((n, r) => n + (r.rowCount ?? 0), 0)
								return {
									rows: (first?.rows ?? []) as Record<string, unknown>[],
									...(dml.length > 0 ? { rowsAffected: affected } : {}),
								}
							}
							const colErr = columnError(res.fields ?? [])
							if (colErr !== undefined) throw colErr
							return {
								rows: res.rows as Record<string, unknown>[],
								// DML only (TDbRes.rowsAffected contract): report the count for
								// INSERT/UPDATE/DELETE/MERGE (RETURNING included), nothing for
								// SELECT/FETCH/COPY/CTAS.
								...(isDmlCommand(res.command) && res.rowCount != null ? { rowsAffected: res.rowCount } : {}),
							}
						},
						// Tag the failure as a DB query error so it stays 'query' even when
						// it bubbles through the user's callback (which may re-throw it).
						// firstExecError is recorded in the common .catch below, which also
						// catches the success handler's own throws (e.g. columnError after a
						// successful INSERT..RETURNING).
						(err) => { throw toDbError(err, 'query') },
					).catch((err) => {
						// One common catch for BOTH the driver rejection and the success
						// handler's throws: firstExecError must be recorded so a callback that
						// swallows exec's rejection cannot commit over a statement that reported
						// a validation failure (the COMMIT below otherwise proceeds because
						// firstExecError is still undefined).
						const e = isDbError(err) ? err : toDbError(err, 'query')
						if (firstExecError === undefined) firstExecError = e
						throw e
					})
					// A callback may fire-and-forget exec() (call it without awaiting). The
					// never-rejecting mirror keeps a rejection handled so it cannot surface as
					// an unhandledRejection; the real promise stays in the set so the COMMIT
					// below waits for its outcome instead of queueing behind it.
					p.catch(() => {})
					inFlightExecs.add(p)
					p.then(() => inFlightExecs.delete(p), () => inFlightExecs.delete(p))
					return p
				}
				let result!: T
				// A connection lost between BEGIN and here (the await gap) must not run the
				// callback at all: its side effects (exec, a decision that reaches COMMIT) would
				// run against a connection that is already dead. Checked synchronously before cb()
				// is invoked - the race below only covers a loss that lands while cb is running.
				if (connLost) return { ok: false, error: connLost }
				// The check above is synchronous, but cb() runs in a later microtask: a loss
				// or abort that lands between here and the invocation would still let the
				// callback run its side effects outside the DB. Re-check both inside the
				// microtask, immediately before cb(), so a callback is never entered once the
				// caller already holds the outcome. The abort is also added to the race itself
				// (not only connection loss): a callback that ignores its signal and never
				// settles would otherwise keep this await - and therefore the finally that
				// releases the client and disposes the listeners - hanging forever, even though
				// the caller already got its error. The abort rejection settles the race and
				// lets the catch below classify the outcome; the finally disposes its listener.
				let rejectOnAbort!: (e: TDbError) => void
				const abortPromise = new Promise<never>((_, reject) => { rejectOnAbort = reject })
				disposeRaceAbort = addAbortListener(signal, () => rejectOnAbort(abortError(signal.reason)))
				try {
					// Race the callback against connection loss and the abort signal: a loss or
					// abort lands as a rejection, so neither a callback that never observes the
					// abort (no deadline) nor one that never settles can keep this await pending.
					// Promise.race keeps its rejection handler on the losers, so a callback that
					// rejects later is still observed (no unhandledRejection).
					result = await Promise.race([
						Promise.resolve().then(() => {
							if (connLost) throw connLost
							if (signal.aborted) throw abortError(signal.reason)
							return cb(exec, cbController.signal)
						}),
						connLostPromise.then((error: TDbError): never => { throw error }),
						abortPromise,
					])
				} catch (err) {
					// A callback that threw may still have saved exec: close it before the
					// ROLLBACK so a late call cannot reach the driver.
					closed = true
					// Connection loss wins over whatever the callback did: a callback that rejects
					// in response to the abort must not surface its own error as the outcome.
					if (connLost) return { ok: false, error: connLost }
					if (inFlightExecs.size > 0) {
						// An exec() is still in flight: a ROLLBACK would queue behind it and hang (no
						// deadline bounds a fire-and-forgot query). Cancel the query on the server and
						// drop the client without waiting; the callback's own error is what this branch
						// reports, and the finally skips the double release.
						teardown()
					} else {
						await rollback()
					}
					return { ok: false, error: isDbError(err) ? err : toDbError(err, 'user') }
				}
				// The callback finished normally: close exec before COMMIT so a saved
				// reference cannot run a statement after the transaction is committed.
				closed = true
				// A callback that fire-and-forgot an exec() (called it without awaiting) leaves a
				// statement in flight here. Forbid it: committing over it would queue behind it and
				// fixate work whose outcome the caller never observed. Don't wait for it (no deadline
				// bounds a fire-and-forgot query) and don't queue a ROLLBACK behind it: cancel the
				// query and drop the client at once, then fail without COMMIT.
				if (inFlightExecs.size > 0) {
					teardown()
					return { ok: false, error: { message: 'pg: the callback returned while an exec() was still in flight; await every exec before returning', kind: 'tx', code: 'UNFINISHED_EXEC' } }
				}

				// A tracked exec() rejected and the callback returned without surfacing it (the
				// rejection settled before the callback returned, so it was no longer "in flight"):
				// fail the transaction rather than commit over a statement that never ran. The
				// aborted case falls through to the signal check inside the try, so an abort always
				// wins over this.
				if (firstExecError !== undefined && !signal.aborted) {
					await rollback()
					return { ok: false, error: firstExecError }
				}
				// Whether COMMIT has actually been handed to the driver. The local abort
				// classification below must distinguish "aborted before COMMIT was sent"
				// (guaranteed not committed -> ABORTED) from "aborted after it was sent"
				// (the server may already have applied it -> COMMIT_ABORTED), even though
				// withTxTimeout's own commitPhase normally settles first and shadows this
				// catch. Keeping the classification correct here makes the two racing paths
				// agree instead of one of them downgrading to a plain abort.
				let commitSent = false
				try {
					// A connection lost after the callback returned must not reach COMMIT: the
					// socket died before COMMIT was sent, so the transaction is definitively NOT
					// committed - report the loss, not a COMMIT that would have to fail (or be
					// mislabelled as the ambiguous COMMIT_ABORTED).
					if (connLost) return { ok: false, error: connLost }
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
					commitSent = true
					const commit = await client.query('COMMIT')
					// pg answers COMMIT with the ROLLBACK tag when the transaction is already
					// in a failed state (an earlier statement errored but the callback swallowed
					// it): nothing was applied. Report it as a tx error, not a silent success.
					if (commit.command === 'ROLLBACK') {
						return { ok: false, error: { message: 'pg: COMMIT was answered with ROLLBACK - the transaction was in a failed state and nothing was applied', kind: 'tx', code: 'COMMIT_ROLLED_BACK' } }
					}
				} catch (err) {
					if (signal.aborted) {
						// Aborted while (or right after) the COMMIT was in flight: the server may
						// already have committed, so this is an ambiguous outcome, not a plain
						// abort that a retry can safely re-run. Drop the client (the teardown has
						// usually already done so) and report COMMIT_ABORTED.
						if (commitSent) {
							broken = true
							return { ok: false, error: commitAbortedError(signal.reason) }
						}
						return { ok: false, error: abortError(signal.reason) }
					}
					// A server ErrorResponse to COMMIT is a confirmed response: the server evaluated
					// it and answered. Distinguish that from a transport failure by the DRIVER's error
					// type - node-postgres wraps a backend ErrorResponse in a pg-protocol DatabaseError
					// (severity/code/detail/... set), while a lost connection or socket error is a
					// plain Error (often a Node system code such as ECONNRESET). The first letter of
					// the SQLSTATE must not decide this: a deferred trigger ending in RAISE EXCEPTION
					// answers P0001, which is a confirmed refusal, not an unknown outcome. The
					// localized `severity` field cannot help either (PostgreSQL sends it in the
					// client's lc_messages language - 'ERREUR', 'FEHLER', ... - and node-postgres does
					// not expose the protocol's non-localized 'V' severity), so classify a server
					// response by its SQLSTATE CLASS.
					const server = err instanceof DatabaseError
					const sqlstate = server ? (err as DatabaseError).code : undefined
					// A server ErrorResponse whose SQLSTATE means the outcome cannot be confirmed:
					// 08007 transaction_resolution_unknown and 40003 statement_completion_unknown say
					// so explicitly, and the connection (08), insufficient-resource (53),
					// operator-intervention (57), system-error (58) and internal-error (XX, e.g. a
					// PANIC) classes mean the session died or the server could not complete the
					// COMMIT, so it may already have been applied. Report COMMIT_ABORTED and drop the
					// client instead of rolling back: a ROLLBACK cannot clarify the outcome and only
					// delays the error.
					if (server && typeof sqlstate === 'string' && (sqlstate === '08007' || sqlstate === '40003' || /^(08|53|57|58|XX)/.test(sqlstate))) {
						broken = true
						const msg = err instanceof Error ? err.message : String(err)
						return { ok: false, error: { message: `pg: COMMIT outcome unknown (${sqlstate}); the server could not confirm whether the transaction was committed (${msg})`, kind: 'tx', code: 'COMMIT_ABORTED' } }
					}
					// Any OTHER server ErrorResponse is a confirmed refusal: the server evaluated the
					// COMMIT and answered "no" (a deferred constraint violation, a deferred trigger's
					// RAISE EXCEPTION P0001, ...), so nothing was applied - roll back and surface the
					// server's own error, keeping its SQLSTATE as the error code.
					if (server && typeof sqlstate === 'string') {
						await rollback()
						return { ok: false, error: toDbError(err, 'tx') }
					}
					// Not a server ErrorResponse: a lost connection (no SQLSTATE, or a Node system
					// code such as ECONNRESET). The server may already have committed, so this is an
					// ambiguous outcome, NOT a confirmed failure (distinguish it from
					// COMMIT_ROLLED_BACK, where the server said nothing was applied). Drop the client
					// without ROLLBACK - a ROLLBACK on a dead socket cannot clarify the outcome and
					// only delays the error.
					broken = true
					const msg = err instanceof Error ? err.message : String(err)
					return { ok: false, error: { message: `pg: COMMIT sent but the connection was lost before the server answered; the transaction may or may not have been committed (${msg})`, kind: 'tx', code: 'COMMIT_ABORTED' } }
				}
				return { ok: true, result }
			} catch (err) {
				// BEGIN failing is the only thing that reaches here now.
				await rollback()
				return { ok: false, error: toDbError(err, 'tx') }
			} finally {
				disposeTeardown()
				disposeLink()
				disposeRaceAbort?.()
				client.removeListener('error', onError)
				// Same as execStream: a client whose socket was ripped emits 'error' later,
				// and a released client has no pool listener - the stub from dropClient keeps
				// that late event from throwing. Skip when teardown already dropped it (the
				// abort path releases the slot itself, so this must not double-release).
				// Session state set by the transaction (SET SESSION, search_path, ...) is NOT
				// reset before the client returns to the pool - the next borrower inherits it
				// (the same accepted contract limitation as execStream).
				if (!released) {
					if (broken) dropClient(client)
					else client.release(false)
				}
			}
		}, external)
	}
}
