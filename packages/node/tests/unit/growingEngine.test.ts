import { afterEach, beforeEach, expect, it } from 'vitest'
import { appendFile, mkdtemp, readFile, rename, rm, unlink, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { createUser } from '@abele/sync-server/src/access/tokens.js'
import { v2Server, type V2Server } from '@abele/sync-server/tests/helpers/v2Server.js'
import { V2SyncClient } from '@abele/sync-server/tests/helpers/v2SyncClient.js'
import { openNodeReplica, type NodeReplica } from '../../src/index.js'

/**
 * The production replica over a file that is still being written. That is a pause and not a
 * choice about what this device syncs, so once it is over a delete or a rename of the file is
 * one like any other, and so is one made while it was still growing.
 */

let server: V2Server
let root: string
let owner: V2SyncClient
let token: string
const open: Array<{ replica: NodeReplica; engine: ReturnType<NodeReplica['buildEngine']> }> = []

beforeEach(async () => {
  root = await mkdtemp(join(tmpdir(), 'abele-growing-engine-'))
  server = await v2Server()
  const user = await createUser(
    { db: server.db, pepper: server.config.tokenPepper },
    'Example',
    server.address
  )
  token = user.token
  owner = new V2SyncClient(token)
})
afterEach(async () => {
  for (const { engine, replica } of open.splice(0)) {
    await engine.stop()
    replica.close()
  }
  await server.close()
  await rm(root, { recursive: true, force: true })
})

async function device(name: string) {
  const dir = join(root, name)
  const replica = await openNodeReplica({ dir, stateDir: join(root, `${name}-state`), key: token })
  const engine = replica.buildEngine({ fallbackMs: 300_000, log() {} })
  open.push({ replica, engine })
  let growing: string | null = null
  const list = replica.disk.list.bind(replica.disk)
  // A little longer at every listing, and never settled while it is being written.
  replica.disk.list = async function* () {
    if (growing !== null) await appendFile(join(dir, growing), '.')
    yield* list()
  }
  const stable = replica.disk.sizeStable.bind(replica.disk)
  replica.disk.sizeStable = (path) => (path === growing ? Promise.resolve(false) : stable(path))
  return { dir, engine, replica, grow: (path: string | null) => void (growing = path) }
}
const files = async () =>
  (await owner.manifest()).items.filter((i) => i.kind !== 'directory').map((i) => i.path)

/** A synced recording that has been met growing by two syncs. */
async function growingRecording() {
  const d = await device('a')
  await writeFile(join(d.dir, 'Recording.m4a'), '1')
  await writeFile(join(d.dir, 'note.md'), 'note\n')
  await d.engine.sync()
  expect((await files()).sort()).toEqual(['Recording.m4a', 'note.md'])
  d.grow('Recording.m4a')
  await d.engine.sync()
  await d.engine.sync()
  d.grow(null)
  return d
}

it('sends the delete of a file deleted right after it was growing', async () => {
  const d = await growingRecording()
  await unlink(join(d.dir, 'Recording.m4a'))
  for (let n = 0; n < 3; n++) await d.engine.sync()
  expect(await files()).toEqual(['note.md'])
})

it('sends the rename of a file renamed right after it was growing', async () => {
  const d = await growingRecording()
  await rename(join(d.dir, 'Recording.m4a'), join(d.dir, 'Talk.m4a'))
  for (let n = 0; n < 3; n++) await d.engine.sync()
  expect((await files()).sort()).toEqual(['Talk.m4a', 'note.md'])
})

it('sends the delete of a file that settled and was sent', async () => {
  const d = await growingRecording()
  expect((await d.engine.sync()).push.applied).toBe(1)
  await unlink(join(d.dir, 'Recording.m4a'))
  const report = await d.engine.sync()
  expect(report.pull.bootstrapped).toBe(false)
  expect(await files()).toEqual(['note.md'])
})

it('keeps the history of a file that settled, was sent and then renamed', async () => {
  const d = await growingRecording()
  await d.engine.sync()
  const id = (await d.replica.state.get('Recording.m4a'))!.fileId
  await rename(join(d.dir, 'Recording.m4a'), join(d.dir, 'Talk.m4a'))
  await d.engine.sync()
  expect((await files()).sort()).toEqual(['Talk.m4a', 'note.md'])
  expect((await d.replica.state.get('Talk.m4a'))?.fileId).toBe(id)
})

it('writes nothing over a growing file, and takes the change up once it settles', async () => {
  const d = await growingRecording()
  const other = await device('b')
  await other.engine.sync()
  d.grow('Recording.m4a')
  await writeFile(join(other.dir, 'Recording.m4a'), 'from elsewhere')
  await writeFile(join(other.dir, 'note.md'), 'edited elsewhere\n')
  await other.engine.sync()

  await d.engine.sync()
  const text = (path: string) => readFile(join(d.dir, path), 'utf8')
  expect(await text('Recording.m4a')).toMatch(/^1\.+$/)
  // Nothing else is kept waiting for the file being written.
  expect(await text('note.md')).toBe('edited elsewhere\n')

  d.grow(null)
  const mine = await text('Recording.m4a')
  for (let n = 0; n < 2; n++) for (const one of [d, other]) await one.engine.sync()
  // The later write is the file on both, and the other side's bytes are a version of it.
  for (const { dir } of [d, other])
    expect(await readFile(join(dir, 'Recording.m4a'), 'utf8')).toBe(mine)
  const id = (await d.replica.state.get('Recording.m4a'))!.fileId
  const versions = await d.replica.client.versions(id)
  expect(versions.map((one) => one.size)).toContain('from elsewhere'.length)
})
