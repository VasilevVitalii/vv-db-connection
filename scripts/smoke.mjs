// Pack-level smoke test (review #153): build, `npm pack`, install the archive into a
// throwaway driver-free project and import it from there. Importing from the working tree
// cannot catch a mandatory import of an optional driver, nor a file missing from the
// published archive — this can.
import { execFile } from 'node:child_process'
import { mkdtemp, writeFile, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { dirname, join, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'
import { promisify } from 'node:util'

const run = promisify(execFile)
const root = resolve(dirname(fileURLToPath(import.meta.url)), '..')

const check = `import('vv-db-connection').then((m) => {
	if (!m.DbConnection) { console.error('smoke: missing exports'); process.exit(1) }
	console.log('smoke ok: ' + Object.keys(m).join(', '))
}).catch((e) => { console.error(e); process.exit(1) })`

try {
	await run('npm', ['run', 'build'], { cwd: root })
	const dir = await mkdtemp(join(tmpdir(), 'vv-db-conn-smoke-'))
	try {
		const pack = await run('npm', ['pack', '--json', '--pack-destination', dir], { cwd: root })
		const parsed = JSON.parse(pack.stdout)
		const entry = Array.isArray(parsed) ? parsed[0] : parsed[Object.keys(parsed)[0]]
		const tgz = entry && entry.filename
		if (!tgz || !String(tgz).endsWith('.tgz')) throw new Error('npm pack produced no tarball')
		await writeFile(join(dir, 'package.json'), JSON.stringify({ name: 'smoke', private: true, type: 'module' }))
		await run('npm', ['install', '--no-audit', '--no-fund', '--ignore-scripts', '--no-save', join(dir, tgz)], { cwd: dir })
		await run('node', ['-e', check], { cwd: dir })
	} finally {
		await rm(dir, { recursive: true, force: true })
	}
	console.log('smoke ok')
} catch (e) {
	console.error('smoke failed:', e instanceof Error ? e.message : e)
	process.exit(1)
}
