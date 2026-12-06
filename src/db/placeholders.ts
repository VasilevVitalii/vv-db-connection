// A string literal, a quoted identifier, a line comment or a block comment - the places
// where what looks like a placeholder is just text. Everything else is code. The
// SQL-standard escape for both kinds of quoted text is a doubled quote ('' inside a
// string, "" inside a quoted identifier); a backslash is an ordinary character in them,
// exactly as it is in MSSQL, Oracle, Firebird and in pg's standard (non-E) strings -
// so 'C:\' is a complete string and \' does not swallow what follows. Only pg's E''
// strings treat a backslash as an escape, and those are recognized separately in
// SQL_ATOM_PG. pg's dollar-quoted strings ($tag$...$tag$ or the empty $$...$$, used by
// DO blocks and function bodies) live in SQL_ATOM_PG only: in the other dialects a $ is
// an ordinary character, so a :name inside $...$ is still a placeholder there.
//
// MSSQL's bracket-quoted identifiers ([...]) are deliberately NOT part of this atom:
// only MSSQL quotes identifiers with brackets, and pg needs the brackets to stay code so
// that ARRAY[:a, :b] and arr[:i] substitute their placeholders. The bracket form lives in
// SQL_ATOM_MSSQL, which the mssql adapter passes explicitly.
export const SQL_ATOM =
	/'(?:[^']|'')*'|"(?:[^"]|"")*"|--[^\n\r]*|\/\*[\s\S]*?\*\//

// SQL_ATOM plus MSSQL's bracket-quoted identifiers, so [a:b] stays a single identifier
// rather than being split into [a and @b]. A ] inside the identifier is escaped by
// doubling it (]]), exactly as T-SQL does - stopping at the first ] would expose the
// rest of the identifier (and a :name right after a ]] pair) as code.
export const SQL_ATOM_MSSQL = new RegExp(`\\[(?:[^\\]]|\\]\\])*\\]|${SQL_ATOM.source}`)

// A pg unquoted-identifier / dollar-quote-tag character, per the server's byte-level
// scanner classes (ident_start = [A-Za-z\200-\377_], ident_cont = [A-Za-z\200-\377_0-9\$]):
// \200-\377 covers every byte >= 0x80, so ANY non-ASCII code point - not only a Unicode
// letter/mark/digit - continues an identifier (e.g. $🙂$ is a valid tag). Kept as source
// fragments so the substitution atoms and maskBlockComments share one definition, or the
// two passes would disagree about where a pg identifier/tag ends.
const PG_IDENT_START = '[A-Za-z_\\x80-\\u{10FFFF}]'
const PG_IDENT_CONT = '[A-Za-z0-9_$\\x80-\\u{10FFFF}]'
// A dollar-quote tag follows unquoted-identifier rules but cannot contain $ (it is the
// delimiter), so its body drops the $ that PG_IDENT_CONT allows.
const PG_TAG_BODY = '[A-Za-z0-9_\\x80-\\u{10FFFF}]'
// Just the OPENING $tag$ (or $$) of a dollar-quote, used by maskBlockComments to find the
// tag and then locate the closer with indexOf. Shares PG_IDENT_START/PG_TAG_BODY with
// PG_DOLLAR_QUOTE so the two passes agree on what a tag is.
const PG_DOLLAR_TAG = new RegExp(String.raw`^\$(?<tag>${PG_IDENT_START}${PG_TAG_BODY}*)?\$`, 'u')

// pg's lexer assumes standard_conforming_strings = on (the default since PostgreSQL 9.1):
// in a plain '...' literal a backslash is an ordinary character and only '' ends the
// string, so a backslash before the closing quote does not escape it. The legacy
// standard_conforming_strings = off mode, where a backslash DOES escape the closing quote
// in an ordinary literal, is not supported: a query scanned under that setting would be
// mis-read (the lexer would take the backslash-quote as the end of the string). Both passes
// (maskBlockComments and mapPlaceholders) therefore accept the mode and reject off before
// touching the text, instead of silently scanning it with on-rules. Callers on such a server
// must set the parameter on.
//
// SQL_ATOM plus pg's escape strings (E'' or e''), the one place where a backslash does
// escape the next character: E'C:\\' holds a single backslash, not the end of the string.
// The escape branch is `\\[\s\S]` (not `\\.`) so a backslash immediately before a line
// break - an escaped newline - is consumed too. The leading E/e must stand alone - a typed
// literal like date'...' or time'...' ends in 'e' too, so without the lookbehind its
// leading token would be mistaken for an E-string. The lookbehind excludes identifier
// characters (PG_IDENT_CONT), so an E after any non-ASCII identifier character is not
// mistaken for a string start. pg concatenates adjacent string constants separated only by
// whitespace that includes a newline - and a -- line comment in that gap counts as one
// whitespace character (its terminating newline satisfies the rule) - and each continuation
// part keeps the E-rules without a repeated E prefix, so the tail `(?:${PG_STRING_GAP}'...')*`
// consumes those parts under the same escape mode (a \' inside a continuation is still an
// escaped quote, not the end). PG_STRING_GAP is shared with the comment-masking pass below so
// the two passes agree on what separates a continuation.
// A pg line comment ends at the first LF or CR (lineCommentEnd returns that index); the
// single terminator char is consumed here and a trailing CRLF's second char is matched as a
// bare newline - exactly as the comment-masking pass scans it. No `(?:\r\n|\n|\r)`
// alternation: a bare `\r` alternative would let every `\r\n` be re-split and give the gap
// exponential backtracking (ReDoS) on a run of comments.
const PG_GAP_COMMENT = String.raw`--[^\r\n]*[\r\n]`
// Horizontal whitespace only: CR and LF are line breaks, not whitespace, so no character in
// this class can be re-split from a comment's terminator. Written out - NOT JS `\s`, which
// also matches a non-breaking space and other Unicode whitespace pg does not treat as
// whitespace - so the substitution atom and the comment-masking pass agree on what separates
// a continuation.
const PG_GAP_WS = String.raw`[ \t\f\v]`
// A bare line break (one character). COMMENT, WS and NL start with disjoint characters (`-`,
// a horizontal blank, CR/LF), so the gap below scans deterministically: no overlapping
// alternatives, no backtracking blowup.
const PG_GAP_NL = String.raw`[\r\n]`
// The gap between two concatenated string constants: whitespace, bare newlines and/or --
// line comments, with at least one newline (a comment's terminator counts). Only horizontal
// whitespace may precede the newline provider, so the FIRST newline or comment is
// deterministically the mandatory one and the gap scans in one forward pass (linear).
const PG_STRING_GAP = String.raw`${PG_GAP_WS}*(?:${PG_GAP_COMMENT}|${PG_GAP_NL})(?:${PG_GAP_WS}|${PG_GAP_COMMENT}|${PG_GAP_NL})*`
const PG_ESCAPE_STRING = new RegExp(String.raw`(?<!${PG_IDENT_CONT})[Ee]'(?:[^'\\]|\\[\s\S]|'')*'(?:${PG_STRING_GAP}'(?:[^'\\]|\\[\s\S]|'')*')*`, 'u')
// pg's dollar-quoted strings ($tag$...$tag$, or the empty tag $$...$$): the tag is
// back-referenced so the closer must match the opener, and - like an unquoted identifier -
// may contain any non-ASCII character. This is pg-only - in mssql, oracle and firebird
// a $ is an ordinary character, so $tag$...$tag$ is code and a :name inside it is still a
// placeholder.
const PG_DOLLAR_QUOTE = new RegExp(String.raw`(?<!${PG_IDENT_CONT})\$(?<tag>${PG_IDENT_START}${PG_TAG_BODY}*)?\$[\s\S]*?\$\k<tag>\$`, 'u')
export const SQL_ATOM_PG = new RegExp(`${PG_ESCAPE_STRING.source}|${PG_DOLLAR_QUOTE.source}|${SQL_ATOM.source}`, 'u')

// Oracle's and Firebird's alternative quoting: q'[text]' for any bracket, or q'XtextX'
// for any other single-byte delimiter X (the closer is the matching bracket, or X again).
// The whole thing is one string literal - an apostrophe inside it does not end it, and a
// :name inside it is plain text, not a placeholder. The leading q/Q is matched without
// regard to case (Oracle accepts q', Q', nq', NQ', ... - an optional leading n/N marks a
// national-character literal; Firebird has no n/N prefix but shares the q/Q syntax).
// A paired delimiter closes only at the FULL closing sequence (matching bracket + '), so
// the bracket itself may appear inside the text - q'{a}b :x}' is text "a}b :x". The
// tempered dot stops at the first "<bracket>'" instead of the first bare bracket, which a
// flat [^}]* would cut short (and a bare bracket + apostrophe pair inside the text would
// otherwise fall through to the generic branch and be misparsed). The bracket forms are
// listed first so a delimiter like [ never falls through to the generic branch, and the
// generic delimiter is a named group (?<q>[\s\S]) so its backreference \k<q> cannot be
// knocked loose by groups added to the atom this one is spliced into (SQL_ATOM_ORA /
// SQL_ATOM_FB). [\s\S] (not `.`) also lets the delimiter be a line terminator: a dot
// without the s flag does not match \n/\r, but any single character - a newline included -
// is a valid Oracle/Firebird delimiter, and mis-reading one would fall through to the
// plain-string atom and expose a :name or /* inside the literal as code.
const Q_QUOTE_ORA = /(?<![\w$])[nN]?[qQ]'(?:\[(?:(?!\]')[\s\S])*\]'|\{(?:(?!\}')[\s\S])*\}'|\((?:(?!\)')[\s\S])*\)'|<(?:(?!>')[\s\S])*>'|(?<q>[\s\S])[\s\S]*?\k<q>')/u
export const SQL_ATOM_ORA = new RegExp(`${Q_QUOTE_ORA.source}|${SQL_ATOM.source}`, 'u')
// Firebird shares the alternative-quoting syntax with Oracle but has NO n/N prefix, and
// its unquoted identifiers may carry Unicode letters — so the atom must match the
// maskBlockComments qQuotes pass (q/Q only, Unicode-aware boundary via isIdentifierChar)
// instead of reusing the Oracle atom, or the two passes would disagree about where a
// literal starts (and whether a /* inside it is text) for inputs like nq'…' or éq'…'.
const Q_QUOTE_FB = /(?<![\p{L}\p{M}\p{N}_$])[qQ]'(?:\[(?:(?!\]')[\s\S])*\]'|\{(?:(?!\}')[\s\S])*\}'|\((?:(?!\)')[\s\S])*\)'|<(?:(?!>')[\s\S])*>'|(?<q>[\s\S])[\s\S]*?\k<q>')/u
export const SQL_ATOM_FB = new RegExp(`${Q_QUOTE_FB.source}|${SQL_ATOM.source}`, 'u')
// Sticky copy of Q_QUOTE_FB for the masking pass: `u` is preserved and the match is
// anchored at lastIndex, so both passes share the same atom AND the same lookbehind
// boundary - rebuilding it from source would drop `u`, and a separate isIdentifierChar()
// gate disagrees with the atom for non-ASCII symbols.
const Q_QUOTE_FB_STICKY = new RegExp(Q_QUOTE_FB.source, 'uy')

// pg identifiers (and dollar-quote tags) may contain ANY non-ASCII code point - the server's
// scanner classes treat every byte >= 0x80 as an identifier character, so JS `\w` (ASCII-only)
// and even `\p{L}\p{M}\p{N}` (letters/marks/digits only) both under-match: a symbol like 🙂 or
// punctuation like · continues an identifier. `$` is included the same way the atoms' lookbehind
// excludes it. The test reads the character ENDING at index i as a full code point, so a code
// point outside the BMP (a surrogate pair) is tested whole, keeping the masking pass in
// agreement with the substitution pass (which shares PG_IDENT_START/PG_IDENT_CONT/PG_TAG_BODY).
function isIdentifierChar(sql: string, i: number): boolean {
	const lo = sql.charCodeAt(i - 1)
	const c =
		i >= 2 && lo >= 0xdc00 && lo <= 0xdfff && sql.charCodeAt(i - 2) >= 0xd800 && sql.charCodeAt(i - 2) <= 0xdbff
			? sql.slice(i - 2, i)
			: sql.charAt(i - 1)
	if (c === '') return false
	if (/[\w$]/.test(c)) return true
	return /[^\x00-\x7F]/u.test(c)
}

// Index just past the end of a line comment that begins with `--` at sql[i]. The comment
// runs to the end of the line; PostgreSQL ends it at the first LF or CR, so a CR-only
// newline must also terminate it - otherwise the next line's :name would stay
// unsubstituted. Returns sql.length when the comment runs to the end of the text.
export function lineCommentEnd(sql: string, i: number): number {
	// Single forward pass: LF and CR both end a line comment, so return whichever comes
	// first. Two separate indexOf calls would each scan the whole tail (O(n) twice).
	for (let j = i; j < sql.length; j++) {
		const c = sql.charCodeAt(j)
		if (c === 0x0a || c === 0x0d) return j
	}
	return sql.length
}

// Calls fn for every :name placeholder that is real code - not inside a string literal, a
// quoted identifier or a comment - and replaces it with whatever fn returns. A colon that
// follows another colon is a cast/scope operator (::), never a placeholder. A name starts
// with a letter or underscore, so a digit-leading slice bound like arr[1:2] is not a
// placeholder either; and a colon inside [ ... ] is a slice separator (not a bind) unless
// it opens a bind right after `[` or `,` - arr[lo:hi] names column hi, while arr[:i] and
// ARRAY[:a, :b] still bind. With
// `quoted` set, a quoted bind name (:"name") is a placeholder too: its name is the quoted
// text between the quotes, passed to fn verbatim (including the quotes), so the caller may
// match it case-preserved. Everything else is left byte for byte as it was. `to` optionally bounds the scan: a
// placeholder at or past that offset is left alone (EXECUTE BLOCK passes the index of its
// AS - the PSQL body after it must not be rewritten). `atom` picks the atoms to skip:
// pg passes SQL_ATOM_PG so its E'' strings are treated as strings, the other dialects use
// the default SQL_ATOM, where a backslash is an ordinary character.
// The scan regex is `atom` plus the placeholder alternative; rebuilding it on every call
// recompiles on each exec (and in a transaction, on every statement). String.replace gathers
// every match of a global regex before it invokes the first callback, so fn may re-enter
// mapPlaceholders freely: once a callback runs, the outer scan's lastIndex is no longer
// consulted. Only the closed set of built-in dialect atoms is cached (see BUILTIN_ATOMS): a
// caller-supplied atom is still compiled and honored, just not stored, so an unbounded stream
// of arbitrary atoms cannot grow the map for the life of the process.
const BUILTIN_ATOMS = new Set([SQL_ATOM, SQL_ATOM_PG, SQL_ATOM_ORA, SQL_ATOM_MSSQL, SQL_ATOM_FB])
const scanCache = new Map<string, RegExp>()
function scanFor(atom: RegExp, quoted: boolean): RegExp {
	// The atom is always one of the dialect atoms (SQL_ATOM[_PG|_ORA|_MSSQL|_FB]), which
	// carry at most the `u` flag. An arbitrary regex would be wrong here: the rebuilt scan
	// keeps only `u`/`g`, so an atom with `i`/`m`/`s` would silently stop matching the way
	// the caller wrote it and let placeholders fire inside what it meant to skip. Reject
	// unsupported flags up front instead of substituting inside case-insensitive matches.
	if (atom.flags !== '' && atom.flags !== 'u') {
		throw new TypeError(`scanFor: unsupported atom flags "${atom.flags}" (only "u" is allowed)`)
	}
	const cacheable = BUILTIN_ATOMS.has(atom)
	const key = `${quoted ? 'q' : 'n'}:${atom.source}:${atom.flags}`
	if (cacheable) {
		const cached = scanCache.get(key)
		if (cached !== undefined) return cached
	}
	// `quoted` adds a quoted bind-name alternative (:"name") alongside the plain :name. Only
	// Oracle has quoted bind names: the name may contain spaces and characters a plain
	// identifier cannot, and the caller matches it case-preserved. Both variants share ONE
	// named `ph` group (duplicate names in separate alternatives throw on older engines), and
	// the two cannot overlap (one starts with a letter/underscore, the other with a quote).
	// Placeholder names are ASCII-only: [A-Za-z_][A-Za-z0-9_]* in every dialect.
	const name = quoted ? '[A-Za-z_][A-Za-z0-9_]*|"(?:[^"]|"")*"' : '[A-Za-z_][A-Za-z0-9_]*'
	const scan = new RegExp(`${atom.source}|(?<!:):(?<ph>${name})`, atom.flags.includes('u') ? 'gu' : 'g')
	if (cacheable) scanCache.set(key, scan)
	return scan
}

// PostgreSQL operator characters (the server's `self`/`op` scanner classes): + - * / < > =
// ~ ! @ # % ^ & | ` ?. An operator is a MAXIMAL run of these, so a user-defined operator -
// any such run - is recognised whole instead of a fixed list of single characters. Every
// operator is followed by an operand, so a :name right after one inside [ ... ] is a bind:
// ARRAY[1 # :mask] (bitwise XOR #), arr[1 + :delta], arr[1: :hi] (the slice separator `:`
// is itself an operator, leaving the upper bound in operand position). `[`, `(` and `,`
// precede an operand too but are not operator characters and are handled by the caller
// before this test.
function isOperatorChar(code: number): boolean {
	return (
		code === 0x2b /* + */ || code === 0x2d /* - */ || code === 0x2a /* * */ ||
		code === 0x2f /* / */ || code === 0x3c /* < */ || code === 0x3e /* > */ ||
		code === 0x3d /* = */ || code === 0x7e /* ~ */ || code === 0x21 /* ! */ ||
		code === 0x40 /* @ */ || code === 0x23 /* # */ || code === 0x25 /* % */ ||
		code === 0x5e /* ^ */ || code === 0x26 /* & */ || code === 0x7c /* | */ ||
		code === 0x60 /* ` */ || code === 0x3f /* ? */ || code === 0x3a /* : */
	)
}

// Keywords that precede an expression: after one, the next :name inside [ ... ] is in operand
// position (a bind) - ARRAY[CASE WHEN x THEN :v END] binds :v. Compared via keywordOf
// (ASCII-only uppercase), because pg folds unquoted identifiers and every word here is
// reserved, so a bare identifier can never collide with one - and neither can a non-ASCII
// token (e.g. `lıke`, whose Turkish dotless ı uppercase-folds to I). `CASE` precedes the
// case operand (simple CASE) or the first WHEN.
const OPERAND_KEYWORDS = new Set(['CASE', 'WHEN', 'THEN', 'ELSE', 'AND', 'OR', 'NOT', 'IN', 'BETWEEN', 'LIKE', 'ILIKE', 'IS'])
// Operand keywords that start a fresh expression and therefore END an open LIKE/ILIKE/
// SIMILAR predicate, popping its ESCAPE arm. CASE/WHEN/THEN/ELSE are operand keywords too
// but they live INSIDE the pattern expression (CASE opens it, its arms are values), so a
// LIKE predicate stays open across them: x LIKE CASE WHEN ... THEN ... ELSE ... END ESCAPE :e.
const PREDICATE_TERMINATORS = new Set(['AND', 'OR', 'NOT', 'IN', 'BETWEEN', 'IS'])
// An identifier-continuation code unit for the token scan in mapPlaceholders: ASCII letters,
// digits, `_` and `$`, plus any non-ASCII code unit (pg continues an identifier on every byte
// >= 0x80). Used only to read one word at a time so a keyword (THEN/ELSE/...) is told apart
// from an identifier (a value) - a word carrying a non-ASCII unit never equals an ASCII
// keyword, which is exactly right.
function isIdentCont(code: number): boolean {
	return (code >= 0x30 && code <= 0x39) || (code >= 0x41 && code <= 0x5a) ||
		(code >= 0x61 && code <= 0x7a) || code === 0x5f || code === 0x24 || code >= 0x80
}

// PostgreSQL keywords are ASCII-only: the server folds unquoted identifiers byte-wise and
// none of the words compared against keywords carries a non-ASCII character. JS toUpperCase()
// applies Unicode case mapping, so a non-ASCII token like `lıke` (Turkish dotless ı) would
// fold to `LIKE` and a column named `lıke` would be misread as the keyword. keywordOf()
// therefore returns the ASCII-uppercased word only when every code unit is an ASCII letter;
// anything else (digits, `_`, `$`, any non-ASCII byte) returns null - never a keyword.
function keywordOf(word: string): string | null {
	let up = ''
	for (let i = 0; i < word.length; i++) {
		const c = word.charCodeAt(i)
		if (c >= 0x61 && c <= 0x7a) up += String.fromCharCode(c - 0x20)
		else if (c >= 0x41 && c <= 0x5a) up += word[i]
		else return null
	}
	return up
}

export function mapPlaceholders(query: string, fn: (name: string) => string, to?: number, atom: RegExp = SQL_ATOM, quoted = false, standardConformingStrings = true, skip?: (s: string, i: number) => number): string {
	// A plain '...' literal is scanned with standard_conforming_strings = on rules (a
	// backslash is an ordinary character). The off mode would need a different string atom, so
	// a caller on such a server must be rejected here rather than have its query silently
	// mis-read as code. Rejecting before scanFor() also keeps the cache clean.
	if (!standardConformingStrings) {
		throw new Error('mapPlaceholders: standard_conforming_strings = off is not supported')
	}
	const scan = scanFor(atom, quoted)
	// Bracket depth and operand position, tracked BETWEEN matches so a comment that is skipped
	// whole (matched as an atom) still leaves the bind position intact: in ARRAY[/* note */ :a]
	// the comment is whitespace, not a token, and :a binds because the previous significant
	// character is still `[`. A string or quoted identifier IS a significant token - a :name
	// right after it is not a bind position - so it clears the operand flag. Inside [ ... ] a
	// colon is a slice separator only when it follows a completed value (arr[lo:hi] names
	// column hi, the upper bound); in operand position it is a bind: arr[:i], ARRAY[:a, :b],
	// and an operand after an operator or `(` (ARRAY[1 + :delta], arr[(:idx)]) all bind. `last`
	// is the offset just past the previous match.
	let depth = 0
	// Parenthesis depth, tracked so a colon inside a nested call (EXTRACT(YEAR FROM :d), a
	// subquery, a parenthesised expression) is never read as the slice separator: the
	// separator exists only at the subscript's own level. A bare whole-query count is not
	// enough - a `(` opened BEFORE the `[` must not count against the subscript, or a slice
	// upper bound inside coalesce(arr[lo:hi], ...) would look like it sits inside a nested
	// call and the hi column reference would be mis-bound. Each `[` therefore records the
	// paren depth at the moment it opens (bracketParen below), and the separator applies only
	// when the current paren depth equals the depth recorded for the current `[`.
	let paren = 0
	// Paren depth at each open `[`, one entry per bracket (kept parallel to `depth`).
	const bracketParen: number[] = []
	let last = 0
	let operandExpected = true
	// An unfinished SIMILAR awaiting its TO, carried ACROSS match boundaries: a line comment
	// is itself an atom match, so `SIMILAR -- c\n TO :p` splits SIMILAR and TO into two
	// different `between` slices. The flag lets the TO (skipping comments as whitespace) still
	// complete the operator; any other significant token resets it (SIMILAR was a value).
	let pendingSimilar = false
	// An unfinished IS [NOT] DISTINCT awaiting its remaining words, carried ACROSS match
	// boundaries the same way as pendingSimilar: `IS -- c\n DISTINCT FROM :v` splits the
	// operator across slices because a comment is itself an atom match and never lands in
	// `between`. State 1 = after IS, 2 = after IS NOT, 3 = after IS [NOT] DISTINCT (awaiting
	// FROM); a continuation word (NOT/DISTINCT/FROM) advances it, FROM completes it and leaves
	// the next token in operand position, and any other significant token drops it (IS was a
	// plain operand keyword: IS NULL / IS NOT NULL).
	let pendingIs: 0 | 1 | 2 | 3 = 0
	// An unfinished AT awaiting its TIME ZONE, carried ACROSS match boundaries the same way
	// as pendingSimilar: `AT -- c\n TIME ZONE :z` splits the operator across slices because a
	// comment is itself an atom match and never lands in `between`. State 1 = after AT,
	// 2 = after AT TIME (awaiting ZONE); ZONE completes the operator and leaves the next token
	// in operand position. ZONE is NOT an unconditional operand marker - a bare `zone` can be
	// a column name - so only the pending state (a real AT TIME before it) arms it.
	let pendingAt: 0 | 1 | 2 = 0
	// A matching operator (LIKE/ILIKE/SIMILAR TO) has been seen and its predicate is still
	// open, so a following ESCAPE keyword (that operator's escape clause) leaves its escape
	// character in operand position: ARRAY[x LIKE :p ESCAPE :e] binds both. ESCAPE is NOT an
	// operand keyword either - a bare `escape` can be a column name - so it fires only while
	// a predicate is open at the current level. Predicates can nest (x LIKE (CASE WHEN y
	// LIKE 'a' THEN ... END) ESCAPE :e), so each open predicate pushes its nesting level
	// (paren + depth) onto a stack; a terminator pops everything at-or-deeper than its own
	// level (a comma, a slice separator, another operand keyword, or a closing `]`/`)` that
	// exits below it). ESCAPE fires only for the innermost predicate - the top of the stack
	// equals the current level. The stack is strictly increasing, like a call stack.
	const escapeStack: number[] = []
	// OPERATOR(schema.op) names a (possibly qualified) operator: pendingOperator is set on
	// the OPERATOR word and resolved at the next significant token - only a `(` commits it
	// (the qualifier paren records its level in operatorQualifier, so its `)` still expects
	// the right operand); any other token means OPERATOR was an ordinary identifier, since
	// OPERATOR is a type_func_name keyword (not reserved) and a column may be named it.
	let pendingOperator = false
	let operatorQualifier = -1
	// CASE ... END is a scope that parens/brackets do not track: caseDepth shifts the
	// effective predicate level (paren + depth + caseDepth) while a CASE is open, so a
	// terminator inside a WHEN clause does not pop the LIKE predicate whose pattern the
	// CASE itself is. END closes the scope and pops predicates opened inside it.
	let caseDepth = 0
	return query.replace(scan, (...args: unknown[]): string => {
		const match = args[0] as string
		// With a named group the callback args are (match, ...captures, offset, string,
		// groups), so the name comes from groups and the offset sits two before the end.
		const groups = args[args.length - 1] as { ph?: string }
		const offset = args[args.length - 3] as number
		// Advance depth over the code since the previous match and remember whether the last
		// significant code token expects an operand. A masked-comment token
		// (`<sep><idx><sep> `) is skipped as whitespace, so a comment inside brackets does not
		// move the bind position. `skip` is the masker's own closure: it jumps only the tokens
		// this maskBlockComments call recorded (with its exact separator), never an identifier
		// that merely resembles one. There is no heuristic fallback: without `skip`, a
		// `<sep><digits><sep>` run is ordinary code (a private-use char is a legal pg
		// identifier byte), so callers that mask MUST thread the closure through.
		const between = query.slice(last, offset)
		for (let k = 0; k < between.length; ) {
			if (skip) {
				const tokenEnd = skip(between, k)
				if (tokenEnd !== -1) { k = tokenEnd; continue }
			}
			const ch = between.charAt(k)
			if (ch === ' ' || ch === '	' || ch === '\n' || ch === '\r' || ch === '\f' || ch === '\v') { k++; continue }
			if (pendingSimilar) {
				// An unfinished SIMILAR waits for its TO. Comments were skipped as whitespace
				// (a line comment is itself an atom match and so never lands in `between`; a
				// masked block-comment token was skipped above), so the first significant token
				// decides: a literal TO completes the operator, anything else means SIMILAR was
				// an ordinary identifier (a value) and the pending state is dropped.
				const pc = between.charCodeAt(k)
				if (isIdentCont(pc)) {
					let wEnd = k
					while (wEnd < between.length && isIdentCont(between.charCodeAt(wEnd))) wEnd++
					if (keywordOf(between.slice(k, wEnd)) === 'TO') {
						operandExpected = true
						pendingSimilar = false
						// SIMILAR TO is a matching operator: its pattern may carry an ESCAPE
						// clause, so open a predicate exactly like LIKE/ILIKE do.
						escapeStack.push(paren + depth + caseDepth)
						k = wEnd
						continue
					}
				}
				pendingSimilar = false
				operandExpected = false
				// Fall through: process this significant token normally (it may re-set the flag).
			}
			if (pendingIs !== 0) {
				// An unfinished IS [NOT] DISTINCT awaits its remaining words. The first
				// significant token decides: after IS, NOT or DISTINCT continue the compound;
				// after IS NOT only DISTINCT; after IS [NOT] DISTINCT only FROM completes it
				// (and the operand after FROM is then in operand position). Anything else means
				// IS was an ordinary operand keyword (IS NULL, IS NOT NULL) — drop the pending
				// state and process the token normally below.
				const pc = between.charCodeAt(k)
				if (isIdentCont(pc)) {
					let wEnd = k
					while (wEnd < between.length && isIdentCont(between.charCodeAt(wEnd))) wEnd++
					const w = keywordOf(between.slice(k, wEnd))
					if (pendingIs === 1) {
						if (w === 'NOT') { pendingIs = 2; k = wEnd; continue }
						if (w === 'DISTINCT') { pendingIs = 3; k = wEnd; continue }
					} else if (pendingIs === 2) {
						if (w === 'DISTINCT') { pendingIs = 3; k = wEnd; continue }
					} else {
						if (w === 'FROM') { operandExpected = true; pendingIs = 0; k = wEnd; continue }
					}
					pendingIs = 0
					// Fall through: the identifier branch below reads the same word (the operand).
				} else {
					pendingIs = 0
				}
			}
			if (pendingAt !== 0) {
				// An unfinished AT awaits its TIME ZONE. The first significant token decides:
				// TIME (after AT) and ZONE (after AT TIME) continue the compound; ZONE
				// completes it and leaves the next token in operand position. Anything else
				// means AT was an ordinary token (a value), so the pending state is dropped
				// and the token is processed normally below.
				const pc = between.charCodeAt(k)
				if (isIdentCont(pc)) {
					let wEnd = k
					while (wEnd < between.length && isIdentCont(between.charCodeAt(wEnd))) wEnd++
					const w = keywordOf(between.slice(k, wEnd))
					if (pendingAt === 1 && w === 'TIME') {
						pendingAt = 2
						k = wEnd
						continue
					}
					if (pendingAt === 2 && w === 'ZONE') {
						operandExpected = true
						pendingAt = 0
						k = wEnd
						continue
					}
					pendingAt = 0
					// Fall through: the identifier branch below reads the same word.
				} else {
					pendingAt = 0
				}
			}
			if (pendingOperator) {
				// A `(` right after OPERATOR opens the qualifier paren of OPERATOR(schema.op): its
				// `)` is the operator token's end, so the token after it is the right operand. Any
				// other token means OPERATOR was an ordinary identifier (a column may be named
				// `operator`) - a value, so operand position ends and the token is reprocessed below.
				if (between.charCodeAt(k) === 0x28 /* ( */) {
					operatorQualifier = paren
					pendingOperator = false
					paren++
					operandExpected = true
					k++
					continue
				}
				pendingOperator = false
				operandExpected = false
			}
			if (ch === '[') { depth++; bracketParen.push(paren); operandExpected = true; k++; continue }
			if (ch === ']') { if (depth > 0) { depth--; bracketParen.pop() } operandExpected = false; while (escapeStack.length > 0 && escapeStack[escapeStack.length - 1]! > paren + depth + caseDepth) escapeStack.pop(); k++; continue }
			if (ch === '(') { paren++; operandExpected = true; k++; continue }
			if (ch === ')') { if (paren > 0) paren--; operandExpected = false; if (operatorQualifier !== -1 && paren === operatorQualifier) { operandExpected = true; operatorQualifier = -1 } while (escapeStack.length > 0 && escapeStack[escapeStack.length - 1]! > paren + depth + caseDepth) escapeStack.pop(); k++; continue }
			const code = between.charCodeAt(k)
			if (isIdentCont(code)) {
				let end = k
				while (end < between.length && isIdentCont(between.charCodeAt(end))) end++
				// keywordOf returns the ASCII-uppercased word, or null when the token carries a
				// non-ASCII code unit - which can never equal an ASCII keyword (see its comment).
				const word = keywordOf(between.slice(k, end))
				if (word === 'SIMILAR') {
					// SIMILAR TO is one multi-word operator: the pattern after it is an operand,
					// so a :name there binds. Record the unfinished SIMILAR and defer the decision
					// to the pendingSimilar check above - only a following TO completes the
					// operator, and it may sit past a comment (i.e. in the next match slice).
					// Without a TO the word is an ordinary identifier (a value), so a :name right
					// after it inside [ ... ] is a slice separator, not a bind. Advancing k past
					// the word also guarantees the loop terminates (re-reading SIMILAR would hang).
					pendingSimilar = true
					operandExpected = false
					k = end
					continue
				}
				// ESCAPE is not an operand keyword: only in the escape-clause of a matching
				// operator (LIKE/ILIKE/SIMILAR TO) does it precede an operand. The predicate
				// drops once the escape character is positioned.
				if (word === 'ESCAPE' && escapeStack.length > 0 && escapeStack[escapeStack.length - 1]! === paren + depth + caseDepth) {
					operandExpected = true
					escapeStack.pop()
					k = end
					continue
				}
				// SYMMETRIC / ASYMMETRIC are reserved modifiers of BETWEEN [NOT]: in
				// BETWEEN SYMMETRIC lo AND hi the lower bound still follows, so the modifier
				// must not reset operandExpected. Both are reserved keywords, so a bare one
				// is never a column name (a value).
				if (word === 'SYMMETRIC' || word === 'ASYMMETRIC') { k = end; continue }
				// OPERATOR may open OPERATOR(schema.op); resolve it at the next significant token (see
				// the pendingOperator check above). Advancing k past the word guarantees loop
				// termination, matching the SIMILAR/AT/IS compounds.
				if (word === 'OPERATOR') { pendingOperator = true; operandExpected = false; k = end; continue }
				operandExpected = word !== null && OPERAND_KEYWORDS.has(word)
				// LIKE and ILIKE are matching operators whose pattern may carry an ESCAPE
				// clause; open a predicate so a later ESCAPE leaves its operand in bind
				// position. A predicate-terminating keyword (AND/OR/NOT/IN/BETWEEN/IS) starts a
				// new expression and pops the predicate (a column named `escape` after AND/OR is
				// not an escape clause); CASE/WHEN/THEN/ELSE live inside the pattern and leave it open.
				if (word === 'LIKE' || word === 'ILIKE') {
					escapeStack.push(paren + depth + caseDepth)
				} else if (word !== null && PREDICATE_TERMINATORS.has(word)) {
					while (escapeStack.length > 0 && escapeStack[escapeStack.length - 1]! >= paren + depth + caseDepth) escapeStack.pop()
				}
				// CASE opens the pattern-expression scope (shift the level), END closes it and pops
				// any predicate opened inside (a nested LIKE in a WHEN arm must not leave its level
				// behind once the CASE ends).
				if (word === 'CASE') caseDepth++
				if (word === 'END') {
					if (caseDepth > 0) caseDepth--
					while (escapeStack.length > 0 && escapeStack[escapeStack.length - 1]! > paren + depth + caseDepth) escapeStack.pop()
				}
				// IS also opens the IS [NOT] DISTINCT FROM compound (tracked by pendingIs): IS
				// alone still precedes an operand (it stays in OPERAND_KEYWORDS), and the pending
				// state lets NOT/DISTINCT/FROM complete the operator across comments.
				if (word === 'IS') pendingIs = 1
				// AT opens the AT TIME ZONE compound (tracked by pendingAt): AT alone is a
				// value, and only a following TIME then ZONE completes the operator.
				if (word === 'AT') pendingAt = 1
				k = end
				continue
			}
			if (code === 0x2c /* , */) { operandExpected = true; while (escapeStack.length > 0 && escapeStack[escapeStack.length - 1]! >= paren + depth + caseDepth) escapeStack.pop(); k++; continue }
			if (isOperatorChar(code)) {
				// The whole operator token - one char or a user-defined run like #, ->>
				// or <@ - is followed by an operand, so the next :name binds.
				do { k++ } while (k < between.length && isOperatorChar(between.charCodeAt(k)))
				operandExpected = true
				continue
			}
			operandExpected = false
			k++
		}
		last = offset + match.length
		if (groups.ph === undefined) {
			// An atom match: a comment is whitespace (leaves operandExpected and a pending
			// SIMILAR untouched), a string/quoted identifier (any other atom) is a significant
			// token - a value - so it clears both.
			if (!match.startsWith('--') && !match.startsWith('/*')) {
				operandExpected = false
				pendingSimilar = false
				pendingIs = 0
				pendingAt = 0
			}
			return match
		}
		if (to !== undefined && offset >= to) return match
		// A colon after a completed value inside [ ... ] is the slice separator, not a bind;
		// in operand position (after `[`, `,`, an operator or `(`) it is a bind. The separator
		// exists only at the subscript's own level: inside a nested call the current paren
		// depth exceeds the depth recorded when this `[` opened (bracketParen), so a colon
		// there is never a slice separator and EXTRACT(YEAR FROM :d) still binds :d. A
		// placeholder is itself a significant token, so it drops any pending SIMILAR.
		if (depth > 0 && paren === bracketParen[depth - 1] && !operandExpected) {
			pendingSimilar = false
			pendingIs = 0
			pendingAt = 0
			while (escapeStack.length > 0 && escapeStack[escapeStack.length - 1]! >= paren + depth + caseDepth) escapeStack.pop()
			return match
		}
		// A bind parameter is a significant token (a value): after :lo the next colon in
		// arr[:lo:hi] is a slice separator (hi names a column), not another bind.
		operandExpected = false
		pendingSimilar = false
		pendingIs = 0
		pendingAt = 0
		return fn(groups.ph)
	})
}

// SQL Server, Firebird and pg nest block comments (/* /* x */ y */); Oracle does not. The
// flat SQL_ATOM block-comment alternative stops at the first */ and would expose the tail
// of an outer comment, letting a :name inside it be rewritten. This pre-pass masks every
// well-formed block comment - nesting included - to a `<sep><index><sep>` token (no colon,
// so the placeholder scan cannot see into it); the caller restores the tokens after
// mapPlaceholders. Strings, quoted identifiers and line comments are copied through verbatim
// and stay in place for the dialect atom to handle, so a /* inside a string or identifier is
// not treated as a comment. An unterminated block comment is masked whole - the flat
// placeholder scan would otherwise stop at an inner */ (or, with no inner */, fail to
// recognise the comment) and rewrite a :name in the tail as a placeholder - so the server
// reports its own unterminated-comment error instead. The separator is picked below from
// control characters absent from
// the input, so it cannot collide with the text being masked - including a literal NUL, which
// would otherwise break restore().
//
// `opts` turns on the dialect-specific literals that must also be skipped so a /* inside
// them is not read as a comment: escapeStrings/`dollarQuotes` for pg (E'' and $tag$),
// brackets for SQL Server ([...] quoted identifiers), qQuotes for Firebird (q'...'
// alternative quoting - an apostrophe inside it does not end a string, and a /* inside it
// is text). Oracle needs none of these here (it does not nest block comments).
export function maskBlockComments(
	sql: string,
	opts: { escapeStrings?: boolean; dollarQuotes?: boolean; brackets?: boolean; qQuotes?: boolean; standardConformingStrings?: boolean } = {},
): { masked: string; sep: string; restore: (s: string) => string; skip: (s: string, i: number) => number } {
	// A plain '...' literal is copied below with standard_conforming_strings = on rules (a
	// backslash is an ordinary character). The off mode would need a different scan, so reject
	// it here rather than mis-read the query.
	if (opts.standardConformingStrings === false) {
		throw new Error('maskBlockComments: standard_conforming_strings = off is not supported')
	}
	const comments: string[] = []
	// The mask token is `<sep><index><sep>`. sep must never occur in the input, or
	// restore() would split a literal copy of it and rewrite that text into a comment.
	// NUL is the usual choice (illegal in SQL text), but rather than assume, take the
	// first control character absent from sql - control characters other than the SQL
	// whitespace \t \n \r \f \v are not legal SQL, so the first free one is guaranteed unique. The private-use
	// fallback only covers a degenerate input made entirely of control characters.
	const CONTROL = '\u0000\u0001\u0002\u0003\u0004\u0005\u0006\u0007\u0008\u000E\u000F\u0010\u0011\u0012\u0013\u0014\u0015\u0016\u0017\u0018\u0019\u001A\u001B\u001C\u001D\u001E\u001F'
	let sep = [...CONTROL].find((c) => !sql.includes(c))
	if (sep === undefined) {
		// Degenerate input containing every control character: the old fixed '\uE000' fallback
		// could itself appear in the input, and restore() would then split a literal copy of it.
		// Scan the private-use plane for a code point the input does not contain instead.
		for (let cp = 0xe000; cp <= 0xf8ff; cp++) {
			const c = String.fromCodePoint(cp)
			if (!sql.includes(c)) { sep = c; break }
		}
		// An input holding every control char AND all 6400 private-use code points is not SQL
		// text; refuse rather than corrupt it with a colliding separator.
		if (sep === undefined) throw new Error('maskBlockComments: no free separator in input')
	}
	let out = ''
	let i = 0
	while (i < sql.length) {
		const c = sql[i]
		if (opts.escapeStrings && (c === 'E' || c === 'e') && sql[i + 1] === "'" && !isIdentifierChar(sql, i)) {
			// pg escape string (E''): a backslash escapes the next character, so \' is
			// not the end of the string. Skipped verbatim so a /* inside it stays text.
			// This is the one place a backslash escapes: plain '...' strings rely on
			// standard_conforming_strings = on (see SQL_ATOM_PG), whose off mode is not
			// implemented.
			out += c + "'"; i += 2
			while (i < sql.length) {
				out += sql[i]
				if (sql[i] === '\\') { out += sql[i + 1] ?? ''; i += 2; continue }
				if (sql[i] === "'") {
					if (sql[i + 1] === "'") { out += "'"; i += 2; continue }
					i++
					// pg concatenates adjacent constants separated only by whitespace that
					// includes a newline; a -- line comment in that gap counts as one whitespace
					// character (its terminating newline satisfies the rule), so it is skipped
					// too, or the continuation part would be re-scanned as a fresh literal.
					// Each continuation part keeps the E-rules.
					let k = i
					let nl = false
					while (k < sql.length) {
						const ch = sql[k]
						if (ch === ' ' || ch === '	' || ch === '\f' || ch === '\v') { k++; continue }
						if (ch === '\n' || ch === '\r') { nl = true; k++; continue }
						if (ch === '-' && sql[k + 1] === '-') {
							// The comment runs to the next newline (or EOF); lineCommentEnd
							// returns the index of the terminator, which the next iteration
							// consumes as the newline.
							k = lineCommentEnd(sql, k)
							continue
						}
						break
					}
					if (nl && sql[k] === "'") { out += sql.slice(i, k + 1); i = k + 1; continue }
					break
				}
				i++
			}
			continue
		}
		if (opts.qQuotes && (c === 'q' || c === 'Q') && sql[i + 1] === "'") {
			// Firebird q'...' alternative quoting: the closer is a matching bracket (q'[x]')
			// or a repeated single-byte delimiter (q'XxX'), so an apostrophe inside it does
			// not end the literal and a /* inside it is plain text. Reuse the SAME Q_QUOTE_FB
			// atom (sticky, `u` kept) so this pass and the substitution pass share one boundary:
			// the old `new RegExp('^'+source)` dropped `u`, and the `!isIdentifierChar` gate
			// disagreed with the atom's lookbehind for non-ASCII symbols.
			Q_QUOTE_FB_STICKY.lastIndex = i
			const m = Q_QUOTE_FB_STICKY.exec(sql)
			if (m) {
				out += m[0]
				i += m[0].length
				continue
			}
			// malformed/unterminated: fall through and copy the q literally.
		}
		if (c === "'") {
			// String literal: '' doubles the quote; a backslash is an ordinary character
			// in a standard string. For pg that holds only with standard_conforming_strings
			// = on (the default since PostgreSQL 9.1) - the off mode, where a backslash
			// escapes the closing quote, is not implemented (see SQL_ATOM_PG).
			out += c; i++
			while (i < sql.length) {
				out += sql[i]
				if (sql[i] === "'") {
					if (sql[i + 1] === "'") { out += "'"; i += 2; continue }
					i++; break
				}
				i++
			}
			continue
		}
		if (c === '"') {
			// Quoted identifier: "" doubles the quote.
			out += c; i++
			while (i < sql.length) {
				out += sql[i]
				if (sql[i] === '"') {
					if (sql[i + 1] === '"') { out += '"'; i += 2; continue }
					i++; break
				}
				i++
			}
			continue
		}
		if (opts.brackets && c === '[') {
			// SQL Server bracket-quoted identifier: ]] escapes ] (same as SQL_ATOM_MSSQL).
			out += c; i++
			while (i < sql.length) {
				out += sql[i]
				if (sql[i] === ']') {
					if (sql[i + 1] === ']') { out += ']'; i += 2; continue }
					i++; break
				}
				i++
			}
			continue
		}
		if (opts.dollarQuotes && c === '$' && !isIdentifierChar(sql, i)) {
			// pg dollar-quoted string: $tag$...$tag$ or the empty $$...$$. The closer
			// must repeat the tag, so a /* inside it is plain text, not a comment. The tag
			// follows identifier rules and may contain any non-ASCII code point.
			const dq = PG_DOLLAR_TAG.exec(sql.slice(i))
			if (dq) {
				const close = `$${dq.groups!.tag ?? ''}$`
				const end = sql.indexOf(close, i + dq[0].length)
				if (end >= 0) {
					out += sql.slice(i, end + close.length)
					i = end + close.length
					continue
				}
				// unterminated: fall through and copy the $ literally.
			}
		}
		if (c === '-' && sql[i + 1] === '-') {
			const end = lineCommentEnd(sql, i)
			out += sql.slice(i, end)
			i = end
			continue
		}
		if (c === '/' && sql[i + 1] === '*') {
			// Block comment, possibly nested: balance /* against */.
			let depth = 1
			let j = i + 2
			while (j < sql.length && depth > 0) {
				if (sql[j] === '/' && sql[j + 1] === '*') { depth++; j += 2; continue }
				if (sql[j] === '*' && sql[j + 1] === '/') { depth--; j += 2; continue }
				j++
			}
			if (depth === 0) {
				comments.push(sql.slice(i, j))
				// An ASCII space after the token terminates it for the pg atoms: a non-ASCII
				// separator (the private-use fallback) reads as an identifier continuation and
				// would glue a following E'…' or $tag$…$tag$ to the token, leaking its :name.
				// The space is swallowed by restore()/skip(), so the round-trip is unchanged.
				out += `${sep}${comments.length - 1}${sep} `
				i = j
				continue
			}
			// Unterminated: everything from the opener to the end of the input is comment text
			// (a SQL error, not this parser's to fix). Mask the whole tail regardless of whether
			// an inner */ closes some nested level: the flat placeholder scan would otherwise
			// stop at that inner */ - or, with no inner */ at all, fail to recognise the comment
			// - and rewrite a :name in the tail as a placeholder. restore() puts the tail back
			// unchanged, so the server reports its unterminated-comment error, not this parser's
			// missing-parameter error.
			comments.push(sql.slice(i))
			out += `${sep}${comments.length - 1}${sep} `
			break
		}
		out += c
		i++
	}
	return {
		masked: out,
		sep,
		restore: (s: string): string => {
			// Restore every comment in one pass, positionally. Only a genuine `<sep><idx><sep>`
			// token whose index is a valid integer in comments[] is swapped for its comment
			// text; any other occurrence of sep is copied verbatim. This is what keeps restore
			// correct when the caller's rewritten text (mapPlaceholders' output) contains the
			// separator itself: split() would silently drop such a copy and misalign the odd
			// slots, splicing the wrong comment (or none) into the result. A single pass stays
			// O(n); no regex replace, since a comment may contain `$` (`$tag$`, `$1`).
			let out = ''
			let i = 0
			const sepChar = sep.charCodeAt(0)
			while (i < s.length) {
				if (s.charCodeAt(i) === sepChar) {
					let j = i + 1
					while (j < s.length && s.charCodeAt(j) >= 0x30 && s.charCodeAt(j) <= 0x39) j++
					if (j > i + 1 && s.charCodeAt(j) === sepChar) {
						const idx = Number(s.slice(i + 1, j))
						if (Number.isInteger(idx) && idx >= 0 && idx < comments.length) {
							out += comments[idx]!
							i = j + 2 // also swallow the ASCII space the masker appended after the token
							continue
						}
					}
				}
				out += s.charAt(i)
				i++
			}
			return out
		},
		// Skip one masked-comment token at `i`, closed over the exact separator this call
		// picked AND the comments it recorded: only a token whose index actually exists in
		// comments[] is accepted, so a control character that merely resembles a token in
		// the caller's input (or a token produced by a different mask run) is not skipped.
		skip: (s: string, i: number): number => {
			const sepChar = sep.charCodeAt(0)
			if (s.charCodeAt(i) !== sepChar) return -1
			let j = i + 1
			while (j < s.length && s.charCodeAt(j) >= 0x30 && s.charCodeAt(j) <= 0x39) j++
			if (j > i + 1 && s.charCodeAt(j) === sepChar) {
				const idx = Number(s.slice(i + 1, j))
				if (Number.isInteger(idx) && idx >= 0 && idx < comments.length) return j + 2 // past the token and its appended space
			}
			return -1
		},
	}
}

// pg-specific wrapper: pg nests block comments and adds E'' strings and $tag$ dollar quotes
// on top of the common literals. `skip` is forwarded so the substitution pass can skip only
// the tokens this run actually recorded (see mapPlaceholders' `skip` parameter).
export function maskPgBlockComments(sql: string, standardConformingStrings = true): { masked: string; restore: (s: string) => string; skip: (s: string, i: number) => number } {
	return maskBlockComments(sql, { escapeStrings: true, dollarQuotes: true, standardConformingStrings })
}
