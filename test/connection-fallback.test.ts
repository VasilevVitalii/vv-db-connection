import { test } from 'node:test'
import assert from 'node:assert/strict'
import { dbTitle, dbUser } from '../src/db/connection'
import type { TConnectionParam } from '../src/db/connection'

// dbTitle has a runtime fallback for a kind it does not know (DbConnection accepts such an
// object at runtime - see the `default` branch in src/db/connection.ts). It must return a
// string (the declared return type), never undefined, and must not invent an endpoint it
// cannot know. The fallback is what those branches are for; pin it.
test('dbTitle/dbUser fall back to the kind for an unknown connection kind', () => {
	const unknown = { kind: 'unknown' } as unknown as TConnectionParam
	assert.equal(dbTitle(unknown), 'unknown')
	assert.equal(dbUser(unknown), '')
})
