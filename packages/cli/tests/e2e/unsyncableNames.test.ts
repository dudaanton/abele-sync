import { execFile } from 'node:child_process'
import { readdir, rename, writeFile } from 'node:fs/promises'
import { uptime } from 'node:os'
import { join, resolve } from 'node:path'
import { promisify } from 'node:util'
import { afterAll, beforeAll, expect, it } from 'vitest'
import { cleanupFolders, folder, SETUP_MS } from './helpers/folders.js'
import { spawnServer, type SpawnedServer } from './helpers/spawnServer.js'

const execute = promisify(execFile)
let server: SpawnedServer
const program = resolve('packages/cli/dist/index.js')
const boot = Date.now() - 60_000
const preload: string[] = []
try {
  uptime()
} catch {
  // A sandbox may deny the boot-time call; the lock itself stays as it ships.
  const source = `import os from 'node:os'; import { syncBuiltinESMExports } from 'node:module'; os.uptime = () => (Date.now() - ${boot}) / 1000; syncBuiltinESMExports();`
  preload.push('--import', 'data:text/javascript,' + encodeURIComponent(source))
}
const cli = async (...args: string[]): Promise<string> =>
  (await execute(process.execPath, [...preload, program, ...args], { timeout: 30_000 })).stdout

beforeAll(async () => {
  server = await spawnServer()
}, SETUP_MS)
afterAll(async () => {
  try {
    await server?.kill()
  } finally {
    await cleanupFolders()
  }
}, SETUP_MS)

it('keeps a note renamed to a name that cannot sync, and says which name to change', async () => {
  const a = await folder()
  const b = await folder()
  await cli('connect', '--dir', a, '--token', server.tokenFor('Names', 'A'))
  await cli('connect', '--dir', b, '--token', server.tokenFor('Names', 'B'))
  await writeFile(join(a, 'note.md'), 'text\n')
  const once = (dir: string) => cli('run', '--dir', dir, '--once')
  await once(a)
  await once(b)
  await rename(join(a, 'note.md'), join(a, ' note.md'))

  const line =
    '" note.md": this name cannot sync (leading space); rename it; ' +
    'the server keeps "note.md" until then'
  expect(await once(a)).toContain(line)
  await once(b)
  expect(await readdir(b)).toContain('note.md')
  expect(await cli('status', '--dir', a)).toContain(`misnamed   ${line}`)
  expect(JSON.parse(await cli('status', '--dir', a, '--json'))).toMatchObject({
    pending: 0,
    misnamed: [{ path: ' note.md', keeps: ['note.md'] }],
  })

  await rename(join(a, ' note.md'), join(a, 'renamed.md'))
  expect(await once(a)).not.toContain('cannot sync')
  await once(b)
  expect(await readdir(b)).toContain('renamed.md')
})
