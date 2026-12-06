import { test } from 'node:test'
import assert from 'node:assert/strict'
import { mapPlaceholders, maskPgBlockComments, maskBlockComments, SQL_ATOM_PG, SQL_ATOM_ORA, SQL_ATOM_MSSQL, SQL_ATOM_FB } from '../src/db/placeholders'

const toAt = (name: string): string => `@${name}`

test('replaces :name in plain code', () => {
	assert.equal(mapPlaceholders('SELECT :v', toAt), 'SELECT @v')
	assert.equal(mapPlaceholders('SELECT :a, :a, :b', toAt), 'SELECT @a, @a, @b')
	assert.equal(mapPlaceholders(':a :b', toAt), '@a @b')
})

test('leaves a single-quoted string literal alone', () => {
	assert.equal(mapPlaceholders("SELECT 'a:b' AS x", toAt), "SELECT 'a:b' AS x")
	assert.equal(mapPlaceholders("SELECT '12:30'", toAt), "SELECT '12:30'")
	assert.equal(mapPlaceholders("SELECT ':v'", toAt), "SELECT ':v'")
})

test('handles doubled quotes inside a string literal', () => {
	assert.equal(mapPlaceholders("SELECT 'it''s :v'", toAt), "SELECT 'it''s :v'")
})

test('leaves a double-quoted identifier alone', () => {
	assert.equal(mapPlaceholders('SELECT "a:b" AS x', toAt), 'SELECT "a:b" AS x')
})

test('leaves a line comment alone', () => {
	assert.equal(mapPlaceholders('SELECT 1 -- :v\nFROM t', toAt), 'SELECT 1 -- :v\nFROM t')
})

test('leaves a block comment alone', () => {
	assert.equal(mapPlaceholders('SELECT /* :v */ 1', toAt), 'SELECT /* :v */ 1')
})

test('only real placeholders are replaced', () => {
	const q = "SELECT :a, ':b', \":c\", '12:30' -- :d\nFROM t /* :e */"
	const want = "SELECT @a, ':b', \":c\", '12:30' -- :d\nFROM t /* :e */"
	assert.equal(mapPlaceholders(q, toAt), want)
})

test('replaces a placeholder right after a literal', () => {
	assert.equal(mapPlaceholders("SELECT 'x'||:v", toAt), "SELECT 'x'||@v")
})

test('leaves a :: cast alone', () => {
	assert.equal(mapPlaceholders('SELECT 1::int', toAt), 'SELECT 1::int')
	assert.equal(mapPlaceholders('SELECT :v::int', toAt), 'SELECT @v::int')
})

test('bounds the rewrite at an offset (EXECUTE BLOCK body)', () => {
	assert.equal(mapPlaceholders('SELECT :a, :b', toAt, 11), 'SELECT @a, :b')
	assert.equal(mapPlaceholders(':a :b :c', toAt, 3), '@a :b :c')
})

test('does not treat a digit-leading name as a placeholder (array slice)', () => {
	assert.equal(mapPlaceholders('SELECT arr[1:2]', toAt), 'SELECT arr[1:2]')
})

test('leaves a bracket-quoted identifier alone (MSSQL)', () => {
	assert.equal(mapPlaceholders('SELECT [a:b] AS x', toAt, undefined, SQL_ATOM_MSSQL), 'SELECT [a:b] AS x')
})

test('substitutes placeholders inside brackets for the other dialects', () => {
	// pg arrays/slices keep brackets as code, so :a/:b/:i must still be substituted.
	assert.equal(mapPlaceholders('SELECT ARRAY[:a, :b]', toAt, undefined, SQL_ATOM_PG), 'SELECT ARRAY[@a, @b]')
	assert.equal(mapPlaceholders('SELECT arr[:i]', toAt), 'SELECT arr[@i]')
})

test('leaves a dollar-quoted string alone (pg DO block)', () => {
	assert.equal(mapPlaceholders('DO $$ SELECT :v $$', toAt, undefined, SQL_ATOM_PG), 'DO $$ SELECT :v $$')
	assert.equal(mapPlaceholders('SELECT $body$ :x $body$', toAt, undefined, SQL_ATOM_PG), 'SELECT $body$ :x $body$')
})

test('treats $...$ as code in the non-pg dialects', () => {
	// Dollar-quoting is pg-only: in mssql/oracle/firebird a $ is an ordinary character,
	// so a :name inside $...$ is a real placeholder, not text.
	assert.equal(mapPlaceholders('SELECT $body$ :x $body$', toAt), 'SELECT $body$ @x $body$')
})

test('handles a backslash-escaped quote in a pg E string', () => {
	assert.equal(mapPlaceholders("SELECT E'it\\'s :v'", toAt, undefined, SQL_ATOM_PG), "SELECT E'it\\'s :v'")
	assert.equal(mapPlaceholders("SELECT e'it\\'s :v'", toAt, undefined, SQL_ATOM_PG), "SELECT e'it\\'s :v'")
})

test('treats a backslash as an ordinary character in a string (MSSQL/Oracle/Firebird)', () => {
	const q = "WHERE path = 'C:\\' AND id = :id AND name = 'x'"
	assert.equal(mapPlaceholders(q, toAt), "WHERE path = 'C:\\' AND id = @id AND name = 'x'")
})

test('pg: a backslash is ordinary in a standard string, an escape only in an E string', () => {
	const q = "WHERE path = 'C:\\' AND id = :id AND name = 'x'"
	assert.equal(mapPlaceholders(q, toAt, undefined, SQL_ATOM_PG), "WHERE path = 'C:\\' AND id = @id AND name = 'x'")
})

test('does not treat a backslash-quote as an escape in a quoted identifier', () => {
	assert.equal(mapPlaceholders('SELECT "C:\\" AS p, :v', toAt), 'SELECT "C:\\" AS p, @v')
})

// review2 §4 (group C): Oracle alternative quoting q'[...]' is one string literal, so a
// :name inside it is plain text, not a placeholder - for every delimiter form.
test('leaves an Oracle q-quote string alone', () => {
	assert.equal(mapPlaceholders("SELECT q'[it's a :name]' AS s", toAt, undefined, SQL_ATOM_ORA), "SELECT q'[it's a :name]' AS s")
	assert.equal(mapPlaceholders("SELECT q'!it's a :name!' AS s", toAt, undefined, SQL_ATOM_ORA), "SELECT q'!it's a :name!' AS s")
	assert.equal(mapPlaceholders("SELECT q'{has :x inside}' AS s", toAt, undefined, SQL_ATOM_ORA), "SELECT q'{has :x inside}' AS s")
	assert.equal(mapPlaceholders("SELECT q'(a:b)' AS s", toAt, undefined, SQL_ATOM_ORA), "SELECT q'(a:b)' AS s")
	assert.equal(mapPlaceholders("SELECT q'<a:b>' AS s", toAt, undefined, SQL_ATOM_ORA), "SELECT q'<a:b>' AS s")
})

test('replaces placeholders outside an Oracle q-quote', () => {
	assert.equal(mapPlaceholders("SELECT q'[a :y]', :v FROM dual", toAt, undefined, SQL_ATOM_ORA), "SELECT q'[a :y]', @v FROM dual")
})

// review3 §2.9: Oracle's q-quote accepts any case (q'/Q') and an optional national
// prefix (nq'/NQ'/Nq'/...). The atom must recognise all of them, or a :name inside such
// a literal is wrongly substituted.
test('leaves uppercase and national Oracle q-quotes alone', () => {
	assert.equal(mapPlaceholders("SELECT Q'[it's :x]' AS s", toAt, undefined, SQL_ATOM_ORA), "SELECT Q'[it's :x]' AS s")
	assert.equal(mapPlaceholders("SELECT nq'[it's :x]' AS s", toAt, undefined, SQL_ATOM_ORA), "SELECT nq'[it's :x]' AS s")
	assert.equal(mapPlaceholders("SELECT NQ'{has :x}' AS s", toAt, undefined, SQL_ATOM_ORA), "SELECT NQ'{has :x}' AS s")
	assert.equal(mapPlaceholders("SELECT Q'!a :b!' AS s", toAt, undefined, SQL_ATOM_ORA), "SELECT Q'!a :b!' AS s")
})

// review3 §2.10: date'...' / time'...' are pg typed literals whose leading token ends in
// 'e' - they must not be parsed as E'' escape strings (backslash would then escape), and
// a placeholder right after them must still bind.
test('does not mistake a pg date/time typed literal for an E-string', () => {
	assert.equal(mapPlaceholders("SELECT date'2020-01-01' AS d, :v", toAt, undefined, SQL_ATOM_PG), "SELECT date'2020-01-01' AS d, @v")
	assert.equal(mapPlaceholders("SELECT time'12:30:00' AS t, :v", toAt, undefined, SQL_ATOM_PG), "SELECT time'12:30:00' AS t, @v")
})

// pg nests block comments; the flat SQL_ATOM block-comment alternative would stop at the
// first */ and expose a :name inside the outer comment. maskPgBlockComments (used by pg's
// buildQuery) must hide the whole nested comment from the placeholder scan, then restore it.
function pgRewrite(sql: string): string {
	const { masked, restore } = maskPgBlockComments(sql)
	return restore(mapPlaceholders(masked, toAt, undefined, SQL_ATOM_PG))
}

test('pg: a nested block comment hides a :name inside it', () => {
	assert.equal(pgRewrite('SELECT 1 /* outer /* inner */ :v */ , :a'), 'SELECT 1 /* outer /* inner */ :v */ , @a')
})

test('pg: a nested comment containing $ is restored verbatim', () => {
	assert.equal(pgRewrite('SELECT 1 /* outer /* inner */ $1 $tag$ :x */ , :a'), 'SELECT 1 /* outer /* inner */ $1 $tag$ :x */ , @a')
})

test('pg: a /* inside a string literal is not a comment', () => {
	assert.equal(pgRewrite("SELECT 'a/*b*/c' , :a"), "SELECT 'a/*b*/c' , @a")
	assert.equal(pgRewrite('SELECT "a/*b*/c" , :a'), 'SELECT "a/*b*/c" , @a')
})

test('pg: a placeholder after a comment still binds', () => {
	assert.equal(pgRewrite('SELECT /* c */ :a'), 'SELECT /* c */ @a')
})

// review9 §2.3: maskPgBlockComments must not mistake a /* inside an E'' escape string
// or a $tag$...$tag$ dollar-quote for a block comment - the masked scan would stop at a
// phantom */ and expose a :name inside what is actually one string literal.
test('pg: a /* inside an E string is not a comment', () => {
	assert.equal(pgRewrite("SELECT E'a/*b*/c' , :a"), "SELECT E'a/*b*/c' , @a")
})

test('pg: an escaped quote in an E string does not end it early', () => {
	assert.equal(pgRewrite("SELECT E'it\\'s /* not a comment */' , :a"), "SELECT E'it\\'s /* not a comment */' , @a")
})

test('pg: a /* inside a dollar-quoted string is not a comment', () => {
	assert.equal(pgRewrite('SELECT $$ a/*b*/ :x $$ , :a'), 'SELECT $$ a/*b*/ :x $$ , @a')
	assert.equal(pgRewrite('SELECT $body$ a/*b*/ :x $body$ , :a'), 'SELECT $body$ a/*b*/ :x $body$ , @a')
})

// review-fix: the escape branch must consume a backslash immediately before a line break,
// otherwise the regex ends the E string early and rewrites a :name on the next line.
test('pg: a backslash before a line break in an E string does not end it', () => {
	assert.equal(pgRewrite("SELECT E'foo\\\n\\':not_a_param' , :a"), "SELECT E'foo\\\n\\':not_a_param' , @a")
})

// review-fix: a dollar-quote tag follows unquoted-identifier rules, so a non-ASCII tag
// like $тег$ is valid; the :name inside it is plain text and only the real param binds.
test('pg: a dollar-quoted string with a non-ASCII tag is still one string', () => {
	assert.equal(pgRewrite('SELECT $тег$ :not_a_param $тег$ , :a'), 'SELECT $тег$ :not_a_param $тег$ , @a')
})

// The test above exercises a non-ASCII tag's body, not its boundary: a $ directly after a
// non-ASCII identifier character must not open a dollar-quote, or the :x after it would be
// swallowed as dollar-quoted text and stay unbound. The negative lookbehind covers
// Unicode identifier boundaries, so the first $t$ (after 'а') is code, the trailing lone $t$
// is an unterminated opener that falls through, and :x still binds.
test('pg: a $ right after a non-ASCII identifier char is not a dollar-quote opener', () => {
	assert.equal(pgRewrite('SELECT цена$t$ :x $t$'), 'SELECT цена$t$ @x $t$')
})

// A typed literal (date'/time'/text') whose body ends with a backslash right before the
// closing quote: in a non-E string the backslash is ordinary, so the quote still closes and
// the next :name binds. Misreading the prefix as E'' would escape the quote and swallow the
// placeholder. The trailing 'x' literal supplies the closing quote such a misread E-string
// would need to reach :v — without it the bogus E-string runs off the end and fails to
// match, so the buggy branch could never swallow :v and the test passed either way.
test('pg: a backslash before the closing quote of a typed literal is not an E-string', () => {
	assert.equal(pgRewrite("SELECT date'2020-01-01\\' , :v 'x'"), "SELECT date'2020-01-01\\' , @v 'x'")
	assert.equal(pgRewrite("SELECT time'12:30:00\\' , :v 'x'"), "SELECT time'12:30:00\\' , @v 'x'")
	assert.equal(pgRewrite("SELECT text'abc\\' , :v 'x'"), "SELECT text'abc\\' , @v 'x'")
})

// The masking pass's dollar-quote tag regex and PG_DOLLAR_QUOTE must agree on Unicode tags:
// a combining mark (U+0301, \p{M}), a non-BMP letter (U+10400, a surrogate pair) or a
// symbol like € (U+20AC — neither letter, digit nor combining mark) in the tag tail is
// still one tag, so the :name inside stays text and only :v binds.
test('pg: a dollar-quote tag with a combining mark, a non-BMP letter or a symbol stays one string', () => {
	assert.equal(pgRewrite('SELECT $a\u0301$ :not_a_param $a\u0301$ , :v'), 'SELECT $a\u0301$ :not_a_param $a\u0301$ , @v')
	// The non-BMP tag must also be recognised by the MASKING pass, not only by the
	// substitution pass: a /* :x */ inside its body is text, so masked must equal the
	// input (the comment is not masked out).
	const nonBmp = 'SELECT $\u{10400}$ /* :x */ $\u{10400}$ , :v'
	assert.equal(maskPgBlockComments(nonBmp).masked, nonBmp)
	assert.equal(pgRewrite(nonBmp), 'SELECT $\u{10400}$ /* :x */ $\u{10400}$ , @v')
	assert.equal(pgRewrite('SELECT $a€$ :not_a_param $a€$ , :v'), 'SELECT $a€$ :not_a_param $a€$ , @v')
})

// isIdentifierChar must read the whole code point: a $ right after a combining mark, a
// non-BMP letter or a symbol like € (neither letter, digit nor combining mark) is not a
// dollar-quote opener, or the :x after it would be swallowed.
test('pg: a $ after a combining mark, a non-BMP letter or a symbol is not a dollar-quote opener', () => {
	assert.equal(pgRewrite('SELECT a\u0301$t$ :x $t$'), 'SELECT a\u0301$t$ @x $t$')
	assert.equal(pgRewrite('SELECT \u{10400}$t$ :x $t$'), 'SELECT \u{10400}$t$ @x $t$')
	assert.equal(pgRewrite('SELECT €$t$ :x $t$'), 'SELECT €$t$ @x $t$')
})

// A /* inside a dollar-quote whose tag carries a combining mark is text, not a comment: the
// masking and substitution passes must agree, or the /*...*/ would be masked and :x lost.
// The masking pass must leave the literal verbatim — masked equals the input — and a symbol
// tag (€) must be handled identically, or restore() would hide a wrongly-masked /* :x */.
test('pg: a /* inside a dollar-quote with a combining-mark tag is text, not a comment', () => {
	assert.equal(pgRewrite('SELECT $a\u0301$ /* :x */ $a\u0301$ , :v'), 'SELECT $a\u0301$ /* :x */ $a\u0301$ , @v')
	const sql = 'SELECT $a\u0301$ /* :x */ $a\u0301$ , :v'
	assert.equal(maskPgBlockComments(sql).masked, sql)
	const euro = 'SELECT $a€$ /* :x */ $a€$ , :v'
	assert.equal(maskPgBlockComments(euro).masked, euro)
	assert.equal(pgRewrite(euro), 'SELECT $a€$ /* :x */ $a€$ , @v')
})

// review12 §4: the old masker tagged every comment with a fixed NUL token (`\0<i>\0`), so
// a literal copy of that token in the input was rewritten into a comment on restore. The
// separator is now picked from control characters absent from the input, so a literal NUL
// (or the old token) survives the round-trip unchanged.
test('pg: a literal NUL token in the input is not mistaken for a comment mask', () => {
	assert.equal(pgRewrite('SELECT 1 /* a */ \u00000\u0000 :x'), 'SELECT 1 /* a */ \u00000\u0000 @x')
})

test('pg: an exhausted separator set keeps the token boundary flush before a dollar-quote', () => {
	// Every control character the masker tries as a separator is present, forcing the
	// private-use fallback: a non-ASCII code point that pg reads as an identifier
	// continuation. The space the masker appends after the token must still terminate it,
	// so the $tag$...$tag$ flush after `*/` stays one literal (its :x stays text), the
	// comment round-trips verbatim, and only :v binds.
	// The comment is NESTED with a :z after the inner close: if, after exhausting the
	// control characters, the masker returned the input unmasked, the flat block-comment
	// alternative on the substitution pass would stop at the inner `*/` and rewrite :z. Only
	// a correctly masked outer comment keeps :z text, so the test proves the comment was
	// actually masked - not merely that a flat comment happened to survive both passes.
	const controls = '\u0000\u0001\u0002\u0003\u0004\u0005\u0006\u0007\u0008\u000B\u000C\u000E\u000F\u0010\u0011\u0012\u0013\u0014\u0015\u0016\u0017\u0018\u0019\u001A\u001B\u001C\u001D\u001E\u001F'
	const sql = `SELECT '${controls}' AS ctl, 1 /* a /* inner */ :z */$tag$ :x $tag$ , :v`
	assert.equal(pgRewrite(sql), `SELECT '${controls}' AS ctl, 1 /* a /* inner */ :z */$tag$ :x $tag$ , @v`)
})

// The q-quote alternative lists the bracket forms first and falls back to the generic
// "any delimiter" branch. A bracket of another kind inside the literal is plain text, and
// the generic branch must close on its own delimiter, not on the first bracket it meets.
test('Oracle q-quote: a bracket of another kind inside the literal stays text', () => {
	assert.equal(mapPlaceholders("SELECT q'!a]b :x!' AS s", toAt, undefined, SQL_ATOM_ORA), "SELECT q'!a]b :x!' AS s")
	assert.equal(mapPlaceholders("SELECT q'[a)b :x]' AS s", toAt, undefined, SQL_ATOM_ORA), "SELECT q'[a)b :x]' AS s")
	assert.equal(mapPlaceholders("SELECT q'{a}b :x}' AS s", toAt, undefined, SQL_ATOM_ORA), "SELECT q'{a}b :x}' AS s")
})

// A paired delimiter closes only at the FULL "<bracket>'" sequence, so the matching
// bracket inside the text is not the end of the literal - and an apostrophe inside must
// not push the literal into the plain-string fallback (which would stop at the apostrophe
// and expose :x as a placeholder).
test('Oracle q-quote: the matching bracket and an apostrophe inside the text do not end it', () => {
	assert.equal(mapPlaceholders("SELECT q'{a}b it's :x}' AS s", toAt, undefined, SQL_ATOM_ORA), "SELECT q'{a}b it's :x}' AS s")
	assert.equal(mapPlaceholders("SELECT q'(a)b :x)' AS s", toAt, undefined, SQL_ATOM_ORA), "SELECT q'(a)b :x)' AS s")
	assert.equal(mapPlaceholders("SELECT q'[a]b :x]' AS s", toAt, undefined, SQL_ATOM_ORA), "SELECT q'[a]b :x]' AS s")
})

// An unterminated q'...' is not a string literal at all: ORA_Q_QUOTE requires its closer,
// so the atom does not match and the scan falls through - the :name after it is a real
// placeholder (a SQL error either way, not this parser's to fix).
test('Oracle q-quote: an unterminated literal falls through to plain code', () => {
	assert.equal(mapPlaceholders("SELECT q'[abc, :v", toAt, undefined, SQL_ATOM_ORA), "SELECT q'[abc, @v")
})

// An unterminated block comment is now masked whole, so a :name inside it is comment text and
// stays verbatim - the server reports its own unterminated-comment error. An unterminated
// $tag$ dollar-quote, by contrast, copies its characters literally, so the :name after it is
// a real placeholder.
test('pg: an unterminated block comment is masked whole', () => {
	assert.equal(pgRewrite('SELECT 1 /* unterminated :v'), 'SELECT 1 /* unterminated :v')
})

test('pg: an unterminated dollar-quote falls through', () => {
	assert.equal(pgRewrite('SELECT $tag$ :x'), 'SELECT $tag$ @x')
})

// scan-20261205-0010 #5: pg concatenates adjacent string constants separated only by
// whitespace that includes a newline; each continuation part keeps the E-rules without a
// repeated E prefix. Both passes (the substitution scan and the comment masker) must treat
// E'foo' <newline> 'bar\'baz :name' as ONE string, so the escaped quote does not end the
// literal and the :name inside it stays text.
test('pg: a newline-joined E string continuation keeps the escape mode', () => {
	const q = "SELECT E'foo'\n'bar\\'baz :not_a_param' , :a"
	assert.equal(mapPlaceholders(q, toAt, undefined, SQL_ATOM_PG), "SELECT E'foo'\n'bar\\'baz :not_a_param' , @a")
	// The masking pass must not end the string at the escaped quote of the continuation
	// part, or the /* inside it would be mistaken for a comment.
	const withComment = "SELECT E'foo'\n'bar\\'baz /* not a comment */' , :a"
	assert.equal(maskPgBlockComments(withComment).masked, withComment)
	assert.equal(pgRewrite(withComment), "SELECT E'foo'\n'bar\\'baz /* not a comment */' , @a")
})

// scan-20261205-0010 #6: after a bind parameter is recognized, lastSignificant must mark it
// as a significant token, so the second colon in the pg array slice arr[:lo:hi] is the
// slice's upper-bound separator (hi names a column), not another bind. Without the mark,
// :hi was wrongly rewritten too (arr[@lo@hi]). arr[:lo:hi] is valid pg slice syntax: the
// lower bound is the :lo bind, the upper bound is the hi column reference.
test('pg: a bind right after [ makes the next :name a slice bound, not a bind', () => {
	assert.equal(mapPlaceholders('SELECT arr[:lo:hi]', toAt, undefined, SQL_ATOM_PG), 'SELECT arr[@lo:hi]')
	// A space after the lower bound leaves the rule unchanged.
	assert.equal(mapPlaceholders('SELECT arr[:lo :hi]', toAt, undefined, SQL_ATOM_PG), 'SELECT arr[@lo :hi]')
})

// scan-20261205-0010 #7: pg treats form feed (\f) and vertical tab (\v) as whitespace, so
// the bind-position pass must too — a :name separated from '[' only by \f/\v still binds.
test('pg: form feed and vertical tab are whitespace for the bind position', () => {
	assert.equal(mapPlaceholders('SELECT arr[\f:i]', toAt, undefined, SQL_ATOM_PG), 'SELECT arr[\f@i]')
	assert.equal(mapPlaceholders('SELECT arr[\v:i]', toAt, undefined, SQL_ATOM_PG), 'SELECT arr[\v@i]')
})
// scan-20261205-0011 #4: pg concatenates adjacent string constants separated by whitespace
// that includes a newline, and a -- line comment in that gap counts as one whitespace
// character (its terminating newline satisfies the rule). The continuation keeps the E-rules,
// so the escaped quote does not end the literal and the :name inside it stays text.
test('pg: a -- line comment between joined E string parts is whitespace', () => {
	const q = "SELECT E'foo' -- a comment\n'bar\\'baz :not_a_param' , :a"
	assert.equal(mapPlaceholders(q, toAt, undefined, SQL_ATOM_PG), "SELECT E'foo' -- a comment\n'bar\\'baz :not_a_param' , @a")
	const withComment = "SELECT E'foo' -- a comment\n'bar\\'baz /* not a comment */' , :a"
	assert.equal(maskPgBlockComments(withComment).masked, withComment)
	assert.equal(pgRewrite(withComment), "SELECT E'foo' -- a comment\n'bar\\'baz /* not a comment */' , @a")
})

// scan-20261205-0011 #5: inside [ ... ] a :name is a bind when it is in operand position
// - after an operator or `(`, not only right after `[` or `,`. ARRAY[1 + :delta] and
// arr[(:idx)] bind :delta/:idx; a colon after a completed value (arr[lo:hi]) is still the
// slice separator.
test('pg: a bind in operand position inside brackets is not a slice separator', () => {
	assert.equal(mapPlaceholders('SELECT ARRAY[1 + :delta]', toAt, undefined, SQL_ATOM_PG), 'SELECT ARRAY[1 + @delta]')
	assert.equal(mapPlaceholders('SELECT arr[(:idx)]', toAt, undefined, SQL_ATOM_PG), 'SELECT arr[(@idx)]')
	// Regression guard: a colon after a value is still the slice separator, not a bind.
	assert.equal(mapPlaceholders('SELECT arr[lo:hi]', toAt, undefined, SQL_ATOM_PG), 'SELECT arr[lo:hi]')
})

// scan-20261205-0012 #6: JS \s also matches a non-breaking space, which pg does NOT treat as
// whitespace. The old gap regex read `\n\u00A0` as a string-continuation gap, glued E'foo' to
// the next literal and applied E-rules to it, swallowing :x as text. With an explicit pg
// whitespace set the E-string ends at E'foo', the continuation is re-scanned as a plain
// string, and :x is a bind again.
test('pg: a non-breaking space is not whitespace in a string-continuation gap', () => {
	const q = "SELECT E'foo'\n\u00A0'it\\'s :x' , :a"
	assert.equal(mapPlaceholders(q, toAt, undefined, SQL_ATOM_PG), "SELECT E'foo'\n\u00A0'it\\'s @x' , @a")
})

// scan-20261205-0012 #8: operand position was read off the last significant CHARACTER, so a
// standalone slice separator (arr[1: :hi]) left the upper bound in "after a value" state and
// :hi was skipped. The separator is now an operator: after it the upper bound is an operand
// and :hi binds, while arr[lo:hi] (a column upper bound) still does not.
test('pg: a standalone slice separator leaves the upper bound in operand position', () => {
	assert.equal(mapPlaceholders('SELECT arr[1: :hi]', toAt, undefined, SQL_ATOM_PG), 'SELECT arr[1: @hi]')
	assert.equal(mapPlaceholders('SELECT arr[lo:hi]', toAt, undefined, SQL_ATOM_PG), 'SELECT arr[lo:hi]')
})

// scan-20261205-0012 #8: keywords that precede an expression (THEN/ELSE/WHEN/AND/...) were
// read as ordinary identifiers, so a bind right after them inside ARRAY[...] stayed in "after
// a value" state and was skipped. They are operators now.
test('pg: a bind after THEN/ELSE/AND inside an array expression binds', () => {
	assert.equal(mapPlaceholders('SELECT ARRAY[CASE WHEN x THEN :v ELSE :w END]', toAt, undefined, SQL_ATOM_PG), 'SELECT ARRAY[CASE WHEN x THEN @v ELSE @w END]')
	assert.equal(mapPlaceholders('SELECT ARRAY[:a AND :b]', toAt, undefined, SQL_ATOM_PG), 'SELECT ARRAY[@a AND @b]')
})

// scan-20261205-0012 #9: mapPlaceholders skipped any `<sep><digits><sep>` run as a mask
// token, but a private-use char is a legal pg identifier byte, so `\uE00012\uE000` as a slice
// lower bound was swallowed and the upper-bound :hi wrongly bound. With the masker's own
// `skip` closure (closed over its real separator AND the recorded comments) only the tokens it
// actually recorded are skipped, and the identifier stays a slice lower bound.
test('pg: a private-use identifier that resembles a mask token is not skipped', () => {
	const sql = 'SELECT arr[\uE00012\uE000:hi] , :a'
	const { masked, restore, skip } = maskPgBlockComments(sql)
	assert.equal(restore(mapPlaceholders(masked, toAt, undefined, SQL_ATOM_PG, false, true, skip)), 'SELECT arr[\uE00012\uE000:hi] , @a')
})

// scan-20261205-0013 #8: operand position was still read off the last significant token, so
// in ARRAY[EXTRACT(YEAR FROM :d)] the keyword FROM (an argument of EXTRACT(YEAR FROM x),
// not an operand keyword) cleared operandExpected and :d was left as a slice separator,
// unbound. Parenthesis depth is tracked now: a colon inside a nested call is never the
// slice separator, so :d binds, while the separator still applies at the subscript's own
// level.
test('pg: a bind inside a nested call in brackets is not a slice separator', () => {
	assert.equal(mapPlaceholders('SELECT ARRAY[EXTRACT(YEAR FROM :d)]', toAt, undefined, SQL_ATOM_PG), 'SELECT ARRAY[EXTRACT(YEAR FROM @d)]')
	// The slice separator still applies outside the call, at the subscript's own level.
	assert.equal(mapPlaceholders('SELECT arr[EXTRACT(YEAR FROM :d):hi]', toAt, undefined, SQL_ATOM_PG), 'SELECT arr[EXTRACT(YEAR FROM @d):hi]')
	// A parenthesised lower bound closes before the separator: hi is still a column.
	assert.equal(mapPlaceholders('SELECT arr[(lo):hi]', toAt, undefined, SQL_ATOM_PG), 'SELECT arr[(lo):hi]')
})

// scan-20261205-0013 #9: the maskTokenEnd heuristic fallback is gone. Without the masker's
// own `skip` closure, mapPlaceholders must NOT recognize any <sep><digits><sep> run as a
// mask: a private-use char is a legal pg identifier byte, so \uE00012\uE000 as a slice
// lower bound stays an identifier and the upper-bound :hi is the separator (only :a binds).
// Callers that mask MUST pass skip from the same maskBlockComments call.
test('pg: without skip, a private-use identifier is never a mask token', () => {
	const sql = 'SELECT arr[\uE00012\uE000:hi] , :a'
	assert.equal(mapPlaceholders(sql, toAt, undefined, SQL_ATOM_PG), 'SELECT arr[\uE00012\uE000:hi] , @a')
})

// scan-20261206-0001 #5: the slice-separator check compared the current paren depth against
// 0 - the depth of the WHOLE query - so a `(` opened before the `[` made every colon inside
// the subscript read as "inside a nested call" and a real slice upper bound was mis-bound as
// a parameter. Each `[` now records the paren depth at the moment it opened, and the
// separator applies only when the current depth equals that recorded depth, so
// coalesce(arr[lo:hi], ARRAY[0]) keeps hi a column reference.
test('pg: a slice bound inside a call opened before [ is not a bind', () => {
	assert.equal(mapPlaceholders('SELECT coalesce(arr[lo:hi], ARRAY[0]) FROM t', toAt, undefined, SQL_ATOM_PG), 'SELECT coalesce(arr[lo:hi], ARRAY[0]) FROM t')
	// Control: a bind inside a nested call within the same subscript still binds - the fix
	// must not over-correct and swallow :d.
	assert.equal(mapPlaceholders('SELECT coalesce(arr[EXTRACT(YEAR FROM :d)], ARRAY[0])', toAt, undefined, SQL_ATOM_PG), 'SELECT coalesce(arr[EXTRACT(YEAR FROM @d)], ARRAY[0])')
})

// scan-20261206-0001 #4: the operand-position heuristic recognised only a fixed set of
// single-character operators, so a PostgreSQL operator missing from it (the bitwise-XOR #,
// or any user-defined operator run ending in such a character) left the flag as "after a
// value" and the :name after it was misread as a slice upper bound. Operators are now read
// as whole tokens (a maximal run of pg operator characters), so any operator - built-in or
// user-defined - leaves the next token in operand position and the bind fires.
test('pg: a bind after a whole operator token binds (XOR #, containment <@)', () => {
	assert.equal(mapPlaceholders('SELECT ARRAY[1 # :mask]', toAt, undefined, SQL_ATOM_PG), 'SELECT ARRAY[1 # @mask]')
	assert.equal(mapPlaceholders('SELECT ARRAY[1 <@ :mask]', toAt, undefined, SQL_ATOM_PG), 'SELECT ARRAY[1 <@ @mask]')
})

// scan-20261206-0002 #6: SIMILAR TO is one multi-word operator, so the pattern after it is
// in operand position and a :name there binds. Reading SIMILAR and TO as two ordinary words
// left TO to reset operandExpected and the pattern was misread as a slice upper bound. TO is
// not a bare operand keyword, so it must be recognised only as the second word of SIMILAR TO.
test('pg: a bind after the multi-word SIMILAR TO operator binds', () => {
	assert.equal(mapPlaceholders("SELECT ARRAY['abc' SIMILAR TO :pattern]", toAt, undefined, SQL_ATOM_PG), "SELECT ARRAY['abc' SIMILAR TO @pattern]")
	assert.equal(mapPlaceholders("SELECT ARRAY['abc' NOT SIMILAR TO :pattern]", toAt, undefined, SQL_ATOM_PG), "SELECT ARRAY['abc' NOT SIMILAR TO @pattern]")
	// Whitespace between the two words of the operator is irrelevant.
	assert.equal(mapPlaceholders("SELECT ARRAY['abc' SIMILAR	TO :pattern]", toAt, undefined, SQL_ATOM_PG), "SELECT ARRAY['abc' SIMILAR	TO @pattern]")
	// The real pg adapter path masks block comments first; a comment between SIMILAR and TO
	// is whitespace there, and the operator still completes.
	const { masked, restore, skip } = maskPgBlockComments("SELECT ARRAY['abc' SIMILAR /* c */ TO :pattern]")
	assert.equal(restore(mapPlaceholders(masked, toAt, undefined, SQL_ATOM_PG, false, true, skip)), "SELECT ARRAY['abc' SIMILAR /* c */ TO @pattern]")
})

// scan-20261206-0004 #5: SIMILAR without a following TO is an ordinary identifier (a
// column named `similar`), not the start of the SIMILAR TO operator. The old branch peeked
// for TO and then `continue`d without advancing k, so the same SIMILAR word was re-read
// forever and the substitution hung (blocking the event loop). k must advance to the end
// of SIMILAR when no TO follows.
test('pg: SIMILAR without TO is an ordinary identifier, not an operator', () => {
	assert.equal(mapPlaceholders('SELECT similar FROM t WHERE id = :id', toAt), 'SELECT similar FROM t WHERE id = @id')
	// Inside brackets the word is a value, so a colon right after it is a slice separator
	// (hi names a column), not a bind — and the scan must still terminate.
	assert.equal(mapPlaceholders('SELECT ARRAY[similar :hi]', toAt, undefined, SQL_ATOM_PG), 'SELECT ARRAY[similar :hi]')
})

// scan-20261206-0004 #6: ILIKE is the case-insensitive LIKE operator, so inside [ ... ] it
// precedes an operand and a :name right after it binds — exactly like LIKE. It was missing
// from OPERAND_KEYWORDS, so the lexer read it as an ordinary value and the :pattern after
// it as a slice separator, leaving the bind in the SQL (the server then rejects it).
test('pg: a bind after ILIKE inside brackets binds', () => {
	assert.equal(mapPlaceholders('SELECT ARRAY[name ILIKE :pattern] FROM users', toAt, undefined, SQL_ATOM_PG), 'SELECT ARRAY[name ILIKE @pattern] FROM users')
	assert.equal(mapPlaceholders("SELECT ARRAY[name NOT ILIKE :pattern]", toAt, undefined, SQL_ATOM_PG), "SELECT ARRAY[name NOT ILIKE @pattern]")
})

// scan-20261206-0003 #5: the generic q-quote delimiter branch was `(?<q>.)`, so a dot
// without the s flag could not match a line terminator and a newline/CR delimiter was not
// recognised. Such a literal then fell through to the plain-string atom, which stops at the
// first apostrophe - exposing the rest of the body (a :name or a /* ) as code. The
// delimiter is now `(?<q>[\s\S])`, so any single character - \n and \r included - is a
// valid Oracle/Firebird delimiter, consistent with the fb adapter's own qQuoteEnd.
test('Oracle/Firebird q-quote: a line-terminator delimiter is one string literal', () => {
	// A newline delimiter: the body carries an apostrophe, which the plain-string fallback
	// would have read as the end of the literal, wrongly substituting :x.
	assert.equal(mapPlaceholders("SELECT q'\nit's :x\n' , :v FROM dual", toAt, undefined, SQL_ATOM_ORA), "SELECT q'\nit's :x\n' , @v FROM dual")
	assert.equal(mapPlaceholders("SELECT q'\nit's :x\n' , :v FROM rdb$database", toAt, undefined, SQL_ATOM_FB), "SELECT q'\nit's :x\n' , @v FROM rdb$database")
	// A carriage-return delimiter behaves the same.
	assert.equal(mapPlaceholders("SELECT q'\rit's :x\r' , :v FROM rdb$database", toAt, undefined, SQL_ATOM_FB), "SELECT q'\rit's :x\r' , @v FROM rdb$database")
	// The Oracle national prefix combines with a newline delimiter too.
	assert.equal(mapPlaceholders("SELECT nq'\nit's :x\n' , :v FROM dual", toAt, undefined, SQL_ATOM_ORA), "SELECT nq'\nit's :x\n' , @v FROM dual")
})

// scan-20261206-0003 #5: the Firebird masking pass must also read a newline-delimited
// q-quote as one literal, or a /* inside its body is masked as a comment and its :name is
// lost. With the delimiter recognised, masked equals the input (nothing is masked out).
test('Firebird q-quote: a /* inside a newline-delimited literal is not a comment', () => {
	const sql = "q'\nit's /* :x */\n'"
	assert.equal(maskBlockComments(sql, { qQuotes: true }).masked, sql)
})

// scan-20261206-0006 #4: the SIMILAR TO pair was recognised only between two ADJACENT regex
// matches, and a line comment is itself a match - so in `SIMILAR -- c\n TO :pattern` the
// SIMILAR branch peeked for TO within a slice that ended at the comment, saw none, and TO was
// then read as an ordinary word (not an operand keyword), leaving :pattern unsubstituted. The
// unfinished SIMILAR now survives across match boundaries: comments are skipped as whitespace
// and only a real TO completes the operator.
test('pg: SIMILAR TO split by a line comment still completes the operator', () => {
	assert.equal(mapPlaceholders("SELECT ARRAY['abc' SIMILAR -- коммент\n TO :pattern]", toAt, undefined, SQL_ATOM_PG), "SELECT ARRAY['abc' SIMILAR -- коммент\n TO @pattern]")
	// No space between the comment's newline and TO: the operator still completes.
	assert.equal(mapPlaceholders("SELECT ARRAY['abc' SIMILAR -- c\nTO :pattern]", toAt, undefined, SQL_ATOM_PG), "SELECT ARRAY['abc' SIMILAR -- c\nTO @pattern]")
	// NOT SIMILAR TO across a comment too.
	assert.equal(mapPlaceholders("SELECT ARRAY['abc' NOT SIMILAR -- c\n TO :pattern]", toAt, undefined, SQL_ATOM_PG), "SELECT ARRAY['abc' NOT SIMILAR -- c\n TO @pattern]")
})

// scan-20261206-0006 #4: the pending SIMILAR must reset on any significant token that is not
// TO, or a later TO would wrongly complete it. A string literal is significant: SIMILAR is
// then a value, and a :name after the string is a slice upper bound (a column), not a bind.
test('pg: a pending SIMILAR does not complete across a significant non-TO token', () => {
	assert.equal(mapPlaceholders("SELECT ARRAY['a' SIMILAR 'x' :hi]", toAt, undefined, SQL_ATOM_PG), "SELECT ARRAY['a' SIMILAR 'x' :hi]")
	// Without a TO, SIMILAR is a value: the :hi after it is a slice upper bound, not a bind.
	assert.equal(mapPlaceholders('SELECT ARRAY[similar :hi]', toAt, undefined, SQL_ATOM_PG), 'SELECT ARRAY[similar :hi]')
})

// scan-20261206-0006 #5: toUpperCase() applies Unicode case mapping, but PostgreSQL keywords
// are ASCII-only. A column named `lıke` (Turkish dotless ı) folded to `LIKE`, so the slice
// upper bound `hi` in `arr[lıke:hi]` was misread as an operand and wrongly substituted.
// Keywords are now compared ASCII-only (keywordOf), so a non-ASCII token never equals one.
test('pg: a non-ASCII identifier is never an ASCII keyword (lıke ≠ LIKE)', () => {
	assert.equal(mapPlaceholders('SELECT arr[lıke:hi]', toAt, undefined, SQL_ATOM_PG), 'SELECT arr[lıke:hi]')
	// Same guard for the SIMILAR lookalike: `sımılar` must not start the SIMILAR TO operator.
	assert.equal(mapPlaceholders('SELECT arr[sımılar:hi]', toAt, undefined, SQL_ATOM_PG), 'SELECT arr[sımılar:hi]')
	// A real (ASCII) LIKE still precedes an operand: the bind after it fires.
	assert.equal(mapPlaceholders('SELECT ARRAY[name LIKE :p]', toAt, undefined, SQL_ATOM_PG), 'SELECT ARRAY[name LIKE @p]')
})

// scan-20261206-0007 #5: IS [NOT] DISTINCT FROM is one multi-word operator, so the operand
// after FROM is in operand position and a :name there binds inside [ ... ]. The old lexer
// read DISTINCT and FROM as ordinary identifiers (values), so FROM reset operandExpected and
// the :value after it was misread as a slice separator and left unsubstituted. Both forms are
// recognised as compound operators, with the pending state carried across comments exactly
// like SIMILAR TO.
test('pg: a bind after IS [NOT] DISTINCT FROM inside brackets binds', () => {
	assert.equal(mapPlaceholders('SELECT ARRAY[x IS DISTINCT FROM :value]', toAt, undefined, SQL_ATOM_PG), 'SELECT ARRAY[x IS DISTINCT FROM @value]')
	assert.equal(mapPlaceholders('SELECT ARRAY[x IS NOT DISTINCT FROM :value]', toAt, undefined, SQL_ATOM_PG), 'SELECT ARRAY[x IS NOT DISTINCT FROM @value]')
})

// The operator's words can be split by comments (whitespace): the pending state must survive
// match boundaries and only a real FROM completes the operator.
test('pg: IS [NOT] DISTINCT FROM split by a comment still binds the operand', () => {
	assert.equal(mapPlaceholders("SELECT ARRAY[x IS -- c\n DISTINCT FROM :value]", toAt, undefined, SQL_ATOM_PG), "SELECT ARRAY[x IS -- c\n DISTINCT FROM @value]")
	assert.equal(mapPlaceholders("SELECT ARRAY[x IS NOT -- c\n DISTINCT FROM :value]", toAt, undefined, SQL_ATOM_PG), "SELECT ARRAY[x IS NOT -- c\n DISTINCT FROM @value]")
	// The masked-comment path (the real pg adapter): a block comment between the operator's
	// words is whitespace and the operator still completes.
	const { masked, restore, skip } = maskPgBlockComments('SELECT ARRAY[x IS /* c */ DISTINCT /* d */ FROM :value]')
	assert.equal(restore(mapPlaceholders(masked, toAt, undefined, SQL_ATOM_PG, false, true, skip)), 'SELECT ARRAY[x IS /* c */ DISTINCT /* d */ FROM @value]')
})

// IS alone is still an operand keyword (IS NULL / IS NOT NULL): the pending state must not
// complete the operator without a real DISTINCT + FROM, so the operand of a plain IS is
// dropped from the pending state and never leaves a false operand position behind.
test('pg: IS alone (IS NULL / IS NOT NULL) is not the DISTINCT FROM operator', () => {
	assert.equal(mapPlaceholders('SELECT ARRAY[x IS NULL]', toAt, undefined, SQL_ATOM_PG), 'SELECT ARRAY[x IS NULL]')
	assert.equal(mapPlaceholders('SELECT ARRAY[x IS NOT NULL]', toAt, undefined, SQL_ATOM_PG), 'SELECT ARRAY[x IS NOT NULL]')
})

// scan-20261206-0008 #5: LIKE/ILIKE/SIMILAR TO take an optional ESCAPE clause, and the
// escape character after ESCAPE is in operand position - so a :name there binds inside
// [ ... ]. ESCAPE was read as an ordinary identifier (a value), leaving the escape char
// misread as a slice upper bound. ESCAPE is recognised only in the matching-operator
// context (armed by LIKE/ILIKE/SIMILAR TO): a bare `escape` can be a column name.
test('pg: a bind after the ESCAPE clause of LIKE/ILIKE/SIMILAR TO binds', () => {
	assert.equal(mapPlaceholders('SELECT ARRAY[x LIKE :pattern ESCAPE :escape_char]', toAt, undefined, SQL_ATOM_PG), 'SELECT ARRAY[x LIKE @pattern ESCAPE @escape_char]')
	assert.equal(mapPlaceholders('SELECT ARRAY[x ILIKE :pattern ESCAPE :escape_char]', toAt, undefined, SQL_ATOM_PG), 'SELECT ARRAY[x ILIKE @pattern ESCAPE @escape_char]')
	assert.equal(mapPlaceholders('SELECT ARRAY[x NOT LIKE :pattern ESCAPE :escape_char]', toAt, undefined, SQL_ATOM_PG), 'SELECT ARRAY[x NOT LIKE @pattern ESCAPE @escape_char]')
	assert.equal(mapPlaceholders('SELECT ARRAY[x SIMILAR TO :pattern ESCAPE :escape_char]', toAt, undefined, SQL_ATOM_PG), 'SELECT ARRAY[x SIMILAR TO @pattern ESCAPE @escape_char]')
	// A string escape character is a value, not a bind: the pattern binds, the string stays text.
	assert.equal(mapPlaceholders("SELECT ARRAY[x LIKE :pattern ESCAPE '!']", toAt, undefined, SQL_ATOM_PG), "SELECT ARRAY[x LIKE @pattern ESCAPE '!']")
})

// scan-20261206-0008 #5: ESCAPE is armed by the matching operator and kept across match
// boundaries (a line comment is itself an atom match), so a comment between the pattern and
// ESCAPE is whitespace and the escape character still binds.
test('pg: ESCAPE split by a comment still marks the escape character operand', () => {
	assert.equal(mapPlaceholders("SELECT ARRAY[x LIKE :pattern -- c\n ESCAPE :escape_char]", toAt, undefined, SQL_ATOM_PG), "SELECT ARRAY[x LIKE @pattern -- c\n ESCAPE @escape_char]")
})

// scan-20261206-0008 #5: a bare `escape` is a column name, not an escape clause - only a
// matching operator arms the flag, so a :name after `escape` in a slice is the upper bound
// (a column), not a bind.
test('pg: a bare escape is a column name, not an escape clause', () => {
	assert.equal(mapPlaceholders('SELECT arr[escape:hi]', toAt, undefined, SQL_ATOM_PG), 'SELECT arr[escape:hi]')
	// Once the predicate ends (a comma), a following `escape` is a column again.
	assert.equal(mapPlaceholders('SELECT ARRAY[x LIKE :p, escape:hi]', toAt, undefined, SQL_ATOM_PG), 'SELECT ARRAY[x LIKE @p, escape:hi]')
})

// scan-20261206-0012 #2: the LIKE/ILIKE pattern can be a subscript expression, and closing
// that nested `]` must NOT reset the ESCAPE context of the outer predicate - the `]` closes
// a subscript (a value, the operand), not the predicate, so a following ESCAPE still marks
// its character as an operand and the bind fires.
test('pg: ESCAPE survives a subscripted LIKE pattern', () => {
	assert.equal(mapPlaceholders('SELECT ARRAY[x LIKE patterns[1] ESCAPE :e]', toAt, undefined, SQL_ATOM_PG), 'SELECT ARRAY[x LIKE patterns[1] ESCAPE @e]')
	assert.equal(mapPlaceholders('SELECT ARRAY[x ILIKE patterns[1] ESCAPE :e]', toAt, undefined, SQL_ATOM_PG), 'SELECT ARRAY[x ILIKE patterns[1] ESCAPE @e]')
	assert.equal(mapPlaceholders('SELECT arr[x LIKE y[1] ESCAPE :e] FROM t', toAt, undefined, SQL_ATOM_PG), 'SELECT arr[x LIKE y[1] ESCAPE @e] FROM t')
})

// scan-20261206-0013 #2: BETWEEN [NOT] SYMMETRIC|ASYMMETRIC - the modifier must not reset
// operand position, or the lower bound after it is misread as a slice separator.
test('pg: BETWEEN SYMMETRIC/ASYMMETRIC keep the lower bound in operand position', () => {
	assert.equal(mapPlaceholders('SELECT ARRAY[x BETWEEN SYMMETRIC :lo AND :hi]', toAt, undefined, SQL_ATOM_PG), 'SELECT ARRAY[x BETWEEN SYMMETRIC @lo AND @hi]')
	assert.equal(mapPlaceholders('SELECT ARRAY[x BETWEEN ASYMMETRIC :lo AND :hi]', toAt, undefined, SQL_ATOM_PG), 'SELECT ARRAY[x BETWEEN ASYMMETRIC @lo AND @hi]')
	assert.equal(mapPlaceholders('SELECT ARRAY[x BETWEEN :lo AND :hi]', toAt, undefined, SQL_ATOM_PG), 'SELECT ARRAY[x BETWEEN @lo AND @hi]')
})

// scan-20261206-0013 #3: a comma or slice inside a nested expression of the pattern
// (coalesce(...), greatest(...), a[b, c], y[lo:hi]) is deeper than the predicate and must
// not drop the outer ESCAPE flag.
test('pg: ESCAPE survives nested expressions in the LIKE pattern', () => {
	assert.equal(mapPlaceholders('SELECT ARRAY[x LIKE coalesce(p1, p2) ESCAPE :e]', toAt, undefined, SQL_ATOM_PG), 'SELECT ARRAY[x LIKE coalesce(p1, p2) ESCAPE @e]')
	assert.equal(mapPlaceholders('SELECT ARRAY[x LIKE greatest(p1, p2, p3) ESCAPE :e]', toAt, undefined, SQL_ATOM_PG), 'SELECT ARRAY[x LIKE greatest(p1, p2, p3) ESCAPE @e]')
	assert.equal(mapPlaceholders('SELECT ARRAY[x LIKE a[1, 2] ESCAPE :e]', toAt, undefined, SQL_ATOM_PG), 'SELECT ARRAY[x LIKE a[1, 2] ESCAPE @e]')
	assert.equal(mapPlaceholders('SELECT ARRAY[x LIKE y[lo:hi] ESCAPE :e]', toAt, undefined, SQL_ATOM_PG), 'SELECT ARRAY[x LIKE y[lo:hi] ESCAPE @e]')
})

// scan-20261206-0013 #3: once the predicate's bracket closes, the ESCAPE flag must drop -
// a later `escape` is a column again, not the escape clause of the finished predicate.
test('pg: ESCAPE flag does not leak past a closed bracket', () => {
	assert.equal(mapPlaceholders('SELECT ARRAY[x LIKE :p], ARRAY[escape:hi]', toAt, undefined, SQL_ATOM_PG), 'SELECT ARRAY[x LIKE @p], ARRAY[escape:hi]')
})

// scan-20261206-0014 #2: a nested LIKE/ILIKE/SIMILAR TO inside the pattern (a CASE branch
// or parenthesised sub-expression) is a separate predicate and must not clobber the outer
// ESCAPE; each open predicate tracks its own level, and the outer one survives the close.
test('pg: nested predicate does not clobber the outer ESCAPE', () => {
	assert.equal(mapPlaceholders("SELECT ARRAY[x LIKE (CASE WHEN y LIKE 'a' THEN 'b' ELSE 'c' END) ESCAPE :e]", toAt, undefined, SQL_ATOM_PG), "SELECT ARRAY[x LIKE (CASE WHEN y LIKE 'a' THEN 'b' ELSE 'c' END) ESCAPE @e]")
	assert.equal(mapPlaceholders('SELECT ARRAY[x LIKE (a LIKE b) ESCAPE :e]', toAt, undefined, SQL_ATOM_PG), 'SELECT ARRAY[x LIKE (a LIKE b) ESCAPE @e]')
	assert.equal(mapPlaceholders('SELECT ARRAY[x LIKE (a LIKE b ESCAPE :x) ESCAPE :e]', toAt, undefined, SQL_ATOM_PG), 'SELECT ARRAY[x LIKE (a LIKE b ESCAPE @x) ESCAPE @e]')
	assert.equal(mapPlaceholders("SELECT ARRAY[x LIKE (CASE WHEN y SIMILAR TO 'a%' THEN 'b' END) ESCAPE :e]", toAt, undefined, SQL_ATOM_PG), "SELECT ARRAY[x LIKE (CASE WHEN y SIMILAR TO 'a%' THEN 'b' END) ESCAPE @e]")
})

// scan-20261206-0015 #1: OPERATOR(schema.op) is a single (qualified) operator token, so the
// right operand after the qualifier's `)` still binds inside [ ... ]; a bare `operator` is a
// legal column name (type_func_name keyword) and must not trigger the construct.
test('pg: OPERATOR(schema.op) keeps the right operand in bind position', () => {
	assert.equal(mapPlaceholders('SELECT ARRAY[1 OPERATOR(pg_catalog.+) :delta]', toAt, undefined, SQL_ATOM_PG), 'SELECT ARRAY[1 OPERATOR(pg_catalog.+) @delta]')
	assert.equal(mapPlaceholders('SELECT ARRAY[1 OPERATOR ( pg_catalog . + ) :delta]', toAt, undefined, SQL_ATOM_PG), 'SELECT ARRAY[1 OPERATOR ( pg_catalog . + ) @delta]')
	assert.equal(mapPlaceholders('SELECT a OPERATOR(schema.=) :b FROM t', toAt, undefined, SQL_ATOM_PG), 'SELECT a OPERATOR(schema.=) @b FROM t')
	assert.equal(mapPlaceholders('SELECT operator, (x + :y) FROM t', toAt, undefined, SQL_ATOM_PG), 'SELECT operator, (x + @y) FROM t')
})

// scan-20261206-0016 #1: in a slice arr[operator:hi] the bounds are column names, so `operator`
// is a value and the `:hi` after it is the slice separator, not a placeholder. Only a following
// `(` confirms the OPERATOR(schema.op) operator construct.
test('pg: OPERATOR as a slice bound is not a placeholder', () => {
	assert.equal(mapPlaceholders('SELECT arr[operator:hi] FROM t', toAt, undefined, SQL_ATOM_PG), 'SELECT arr[operator:hi] FROM t')
	assert.equal(mapPlaceholders('SELECT arr[lo:hi] FROM t', toAt, undefined, SQL_ATOM_PG), 'SELECT arr[lo:hi] FROM t')
})

// scan-20261206-0016 #2: CASE starts the pattern expression, so CASE/WHEN/THEN/ELSE inside it
// must not end the LIKE predicate - the ESCAPE after END still binds. The same holds when a
// nested LIKE/ILIKE opens its own predicate inside the CASE.
test('pg: CASE pattern does not clobber the outer ESCAPE', () => {
	assert.equal(mapPlaceholders("SELECT ARRAY[x LIKE CASE WHEN flag THEN 'a' ELSE 'b' END ESCAPE :e]", toAt, undefined, SQL_ATOM_PG), "SELECT ARRAY[x LIKE CASE WHEN flag THEN 'a' ELSE 'b' END ESCAPE @e]")
	assert.equal(mapPlaceholders("SELECT ARRAY[x LIKE CASE WHEN y LIKE 'a' THEN 'b' ELSE 'c' END ESCAPE :e]", toAt, undefined, SQL_ATOM_PG), "SELECT ARRAY[x LIKE CASE WHEN y LIKE 'a' THEN 'b' ELSE 'c' END ESCAPE @e]")
	assert.equal(mapPlaceholders("SELECT ARRAY[x LIKE CASE WHEN y LIKE 'a' ESCAPE :x THEN 'b' ELSE 'c' END ESCAPE :e]", toAt, undefined, SQL_ATOM_PG), "SELECT ARRAY[x LIKE CASE WHEN y LIKE 'a' ESCAPE @x THEN 'b' ELSE 'c' END ESCAPE @e]")
})

// scan-20261206-0017 #1: a terminator (AND/OR) inside a WHEN clause is deeper than the LIKE
// predicate whose pattern is the CASE itself - CASE...END is its own scope, so the terminator
// must not pop the outer ESCAPE. Nested CASE...END works the same way.
test('pg: terminator inside CASE does not pop the outer ESCAPE', () => {
	assert.equal(mapPlaceholders("SELECT ARRAY[x LIKE CASE WHEN a AND b THEN 'a' ELSE 'b' END ESCAPE :e] FROM t", toAt, undefined, SQL_ATOM_PG), "SELECT ARRAY[x LIKE CASE WHEN a AND b THEN 'a' ELSE 'b' END ESCAPE @e] FROM t")
	assert.equal(mapPlaceholders("SELECT ARRAY[x LIKE CASE WHEN a OR b THEN 'a' ELSE 'b' END ESCAPE :e]", toAt, undefined, SQL_ATOM_PG), "SELECT ARRAY[x LIKE CASE WHEN a OR b THEN 'a' ELSE 'b' END ESCAPE @e]")
	assert.equal(mapPlaceholders("SELECT ARRAY[x LIKE CASE WHEN a THEN CASE WHEN b THEN 'b' END ELSE 'c' END ESCAPE :e]", toAt, undefined, SQL_ATOM_PG), "SELECT ARRAY[x LIKE CASE WHEN a THEN CASE WHEN b THEN 'b' END ELSE 'c' END ESCAPE @e]")
})

// scan-20261206-0008 #5: AT TIME ZONE is one multi-word operator, so the timezone operand
// after ZONE is in operand position and a :name there binds inside [ ... ]. The old lexer
// read AT, TIME and ZONE as ordinary identifiers, so ZONE reset operandExpected and the
// :zone after it was misread as a slice separator. ZONE is recognised only as the third
// word of AT TIME ZONE - a bare `zone` can be a column name.
test('pg: a bind after AT TIME ZONE inside brackets binds', () => {
	assert.equal(mapPlaceholders('SELECT ARRAY[ts AT TIME ZONE :zone]', toAt, undefined, SQL_ATOM_PG), 'SELECT ARRAY[ts AT TIME ZONE @zone]')
	// Whitespace between the operator's words is irrelevant.
	assert.equal(mapPlaceholders('SELECT ARRAY[ts AT	TIME	ZONE :zone]', toAt, undefined, SQL_ATOM_PG), 'SELECT ARRAY[ts AT	TIME	ZONE @zone]')
	// A string timezone is a value, not a bind: it stays text and a trailing bind still fires.
	assert.equal(mapPlaceholders("SELECT ARRAY[ts AT TIME ZONE 'UTC', :v]", toAt, undefined, SQL_ATOM_PG), "SELECT ARRAY[ts AT TIME ZONE 'UTC', @v]")
})

// scan-20261206-0008 #5: the operator's words can be split by comments (whitespace): the
// pending AT state must survive match boundaries and only a real TIME then ZONE completes
// the operator.
test('pg: AT TIME ZONE split by a comment still binds the timezone operand', () => {
	assert.equal(mapPlaceholders("SELECT ARRAY[ts AT -- c\n TIME ZONE :zone]", toAt, undefined, SQL_ATOM_PG), "SELECT ARRAY[ts AT -- c\n TIME ZONE @zone]")
	assert.equal(mapPlaceholders("SELECT ARRAY[ts AT TIME -- c\n ZONE :zone]", toAt, undefined, SQL_ATOM_PG), "SELECT ARRAY[ts AT TIME -- c\n ZONE @zone]")
	// The masked-comment path (the real pg adapter): a block comment between the operator's
	// words is whitespace and the operator still completes.
	const { masked, restore, skip } = maskPgBlockComments('SELECT ARRAY[ts AT /* c */ TIME ZONE :zone]')
	assert.equal(restore(mapPlaceholders(masked, toAt, undefined, SQL_ATOM_PG, false, true, skip)), 'SELECT ARRAY[ts AT /* c */ TIME ZONE @zone]')
})

// scan-20261206-0008 #5: a bare `zone` is a column name, not the tail of AT TIME ZONE - only
// a real AT TIME before it arms the pending state, so a :name after `zone` in a slice is the
// upper bound (a column), not a bind. A lone AT that is never followed by TIME ZONE drops the
// pending state the same way.
test('pg: a bare zone (or a lone AT) is not the AT TIME ZONE operator', () => {
	assert.equal(mapPlaceholders('SELECT arr[zone:hi]', toAt, undefined, SQL_ATOM_PG), 'SELECT arr[zone:hi]')
	assert.equal(mapPlaceholders('SELECT arr[at:hi]', toAt, undefined, SQL_ATOM_PG), 'SELECT arr[at:hi]')
})

// scan-20261206-0009: a run of line comments after an E-string that is NOT followed by a
// continuation string must not make the gap regex backtrack exponentially (ReDoS). The
// terminator uses `\r(?!\n)` so each CRLF is atomic; a bare `\r` let every CRLF be
// re-split and 40 comments blew up to effectively-forever on the old regex.
test('pg: line comments after an E-string, then code, do not backtrack exponentially', { timeout: 2000 }, () => {
	const gap = '-- c\r\n'.repeat(40)
	const q = "SELECT E'a'" + gap + ':v'
	assert.equal(mapPlaceholders(q, toAt, undefined, SQL_ATOM_PG), "SELECT E'a'" + gap + '@v')
})

