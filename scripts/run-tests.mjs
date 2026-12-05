// Expands `test/*.test.ts` into explicit file arguments before handing them to the test
// runner. `cmd.exe` on Windows does not glob, and Node <20's test runner does not expand a
// glob pattern itself, so a bare `test/*.test.ts` in the npm script would look for a file
// literally named `*.test.ts`.
import { spawnSync } from 'node:child_process'
import { readdirSync } from 'node:fs'
import { dirname, join, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..')
const files = readdirSync(join(root, 'test'))
	.filter((f) => f.endsWith('.test.ts'))
	.sort()
	.map((f) => join(root, 'test', f))

const res = spawnSync(
	process.execPath,
	['--import', 'tsx', '--test', '--test-concurrency=1', ...files],
	{ stdio: 'inherit' },
)
if (res.error) {
	console.error(res.error)
	process.exit(1)
}
process.exit(res.status ?? 1)
