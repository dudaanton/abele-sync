import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import { V2SyncClient } from '@abele/sync-server/tests/helpers/v2SyncClient.js'
import { AccessClient } from '../../src/index.js'
import { acceptanceFixture, type AcceptanceDevice, type AcceptanceFixture } from './fixture.js'

/** A full content check beside a file the server will never take at its size. */

const S = 'server-1'
let f: AcceptanceFixture
let a: AcceptanceDevice
let server: V2SyncClient

// Real servers and disks: a loaded machine takes longer than a unit test may.
vi.setConfig({ testTimeout: 90_000 })
beforeEach(async () => {
  f = await acceptanceFixture(undefined, undefined, undefined, { connectRoots: false })
  a = f.devices[0]!
  const root = f.roots[0]!
  server = new V2SyncClient(root.token)
  const owner = AccessClient.fromToken(root.token, { fetch })
  const scope = { kind: root.info.scope.kind, id: root.info.scope.id }
  await a.paste((await owner.issue({ scope, label: a.name })).token, S)
  await a.write('F/a.md', 'one\n')
  await a.write('pic.bin', 'small')
  await a.sync(S)
}, 90_000)
afterEach(() => f.close(), 90_000)

const big = 'x'.repeat(200)
const engine = () => a.connection(S).binding.engine
const phase = () => engine().status.reconciliation?.phase
const onServer = async () => (await server.manifest()).items.map((item) => item.path).sort()

async function limit(limits: object): Promise<void> {
  const { db } = f.servers[0]!
  const row = await db.selectFrom('spaces').select(['id', 'settings']).executeTakeFirstOrThrow()
  await db
    .updateTable('spaces')
    .set({ settings: JSON.stringify({ ...JSON.parse(row.settings), ...limits }) })
    .where('id', '=', row.id)
    .execute()
}

it.each([
  ['a new file', 'big.bin'],
  ['an edit', 'pic.bin'],
])('finishes beside %s over the cap, and folders go out again', async (_what, path) => {
  await limit({ max_file_bytes: 100 })
  await a.write(path, big)
  const report = await engine().reconcile()
  expect(report.push.rejected).toMatchObject([{ path, code: 'too_large' }])
  expect(phase()).toBe('complete')

  await a.fs.moveDirectory('F', 'G')
  await a.sync(S)
  await a.sync(S)
  expect(await onServer()).toEqual(['G', 'G/a.md', 'pic.bin'])
  const moved = (await server.manifest()).items.find((one) => one.path === 'G/a.md')!
  const versions = await a.connection(S).binding.client.versions(moved.file_id)
  expect(versions.map((version) => version.op)).toEqual(['move', 'create'])
  expect(await a.text(path)).toBe(big)
  expect((await engine().waitingFiles()).map((row) => row.path)).toEqual([path])
})

it('finishes after a restart, before the refused file is due again', async () => {
  await limit({ max_file_bytes: 100 })
  await a.write('big.bin', big)
  await a.sync(S)
  await a.restart()
  await engine().reconcile()
  expect(phase()).toBe('complete')
  expect(await a.text('big.bin')).toBe(big)
})

it('finishes beside an edit over the cap of a file another device has edited', async () => {
  await limit({ max_file_bytes: 100 })
  await a.write('pic.bin', big)
  await a.sync(S)
  const item = (await server.manifest()).items.find((one) => one.path === 'pic.bin')!
  const theirs = Buffer.from('theirs')
  const { sha } = await server.upload(theirs)
  const { file_id, version_id: base_version_id } = item
  await server.commit([
    { op: 'modify', file_id, base_version_id, sha, size: theirs.length, mtime: Date.now() },
  ])
  await a.sync(S)
  await engine().reconcile()
  expect(phase()).toBe('complete')
  await a.sync(S)
  expect(await a.text('pic.bin')).toBe(big)
})

it('stays open beside a file only the quota keeps out', async () => {
  await limit({ quota_bytes: 100 })
  await a.write('big.bin', big)
  const report = await engine().reconcile()
  expect(report.push.rejected).toMatchObject([{ path: 'big.bin', code: 'quota_exceeded' }])
  expect(phase()).toBe('review')
})
