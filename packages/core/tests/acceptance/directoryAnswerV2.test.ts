import { rm } from 'node:fs/promises'
import { join } from 'node:path'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import { V2SyncClient } from '@abele/sync-server/tests/helpers/v2SyncClient.js'
import { AccessClient } from '../../src/index.js'
import { acceptanceFixture, type AcceptanceDevice, type AcceptanceFixture } from './fixture.js'

/** A folder operation whose answer, or whose request, was lost on the way. */

const S = 'server-1'
let f: AcceptanceFixture
let a: AcceptanceDevice
let b: AcceptanceDevice
let server: V2SyncClient

// Real servers and disks: a loaded machine takes longer than a unit test may.
vi.setConfig({ testTimeout: 90_000 })
beforeEach(async () => {
  f = await acceptanceFixture(undefined, undefined, undefined, { connectRoots: false })
  ;[a, b] = f.devices as [AcceptanceDevice, AcceptanceDevice]
  const root = f.roots[0]!
  server = new V2SyncClient(root.token)
  const owner = AccessClient.fromToken(root.token, { fetch })
  for (const one of [a, b]) {
    const scope = { kind: root.info.scope.kind, id: root.info.scope.id }
    await one.paste((await owner.issue({ scope, label: one.name })).token, S)
  }
  await a.write('F/a.md', 'one\n')
  await a.write('F/Sub/deep.md', 'deep\n')
  await a.fs.mkdir('Empty')
  await a.sync(S)
  await a.sync(S)
}, 90_000)
afterEach(() => f.close(), 90_000)

const onServer = async () => (await server.manifest()).items.map((item) => item.path).sort()
const isCommit = (url: string, method: string) => method === 'POST' && url.endsWith('/v2/commit')
const loseAnswer = () => a.network.dropNextResponse(isCommit)
const status = () => a.connection(S).binding.engine.status
const moves = async (path: string) => {
  const item = (await server.manifest()).items.find((one) => one.path === path)!
  const versions = await a.connection(S).binding.client.versions(item.file_id)
  return versions.map((version) => version.op).filter((op) => op !== 'create')
}

it.each(['goes on running', 'restarts'])(
  'takes the lost answer of a folder rename when the device %s',
  async (how) => {
    await a.fs.moveDirectory('F', 'G')
    loseAnswer()
    await expect(a.sync(S)).rejects.toThrow()
    expect(await onServer()).toContain('G/a.md')
    // The answer is lost once more, and another device has been at work meanwhile.
    loseAnswer()
    await expect(a.sync(S)).rejects.toThrow()
    await server.create('other.md', 'other\n')
    if (how === 'restarts') await a.restart()
    await a.sync(S)
    await a.sync(S)
    const ALL = ['Empty', 'G', 'G/Sub', 'G/Sub/deep.md', 'G/a.md', 'other.md']
    expect(await onServer()).toEqual(ALL)
    expect(await moves('G/a.md')).toEqual(['move'])
    expect(status().reconciliation).toBeNull()
    await b.sync(S)
    expect(await b.text('G/Sub/deep.md')).toBe('deep\n')
    expect(await a.text('other.md')).toBe('other\n')
  }
)

it('sends a folder rename whose request never arrived, though the vault moved on', async () => {
  await a.fs.moveDirectory('F', 'G')
  const { client } = a.connection(S).binding
  const { http } = client as unknown as {
    http: { send: (...args: unknown[]) => Promise<unknown> }
  }
  const send = http.send.bind(http)
  http.send = async (...args) => {
    if (args[1] === '/v2/commit') throw new TypeError('synthetic network disconnected')
    return send(...args)
  }
  await expect(a.sync(S)).rejects.toThrow()
  expect(await onServer()).toContain('F/a.md')
  await server.create('other.md', 'other\n')
  await a.restart()
  await a.sync(S)
  await a.sync(S)
  expect(await onServer()).toEqual(['Empty', 'G', 'G/Sub', 'G/Sub/deep.md', 'G/a.md', 'other.md'])
  expect(await moves('G/a.md')).toEqual(['move'])
  expect(status().reconciliation).toBeNull()
})

it.each([
  ['an empty folder', 'Empty', 0],
  ['the files of a folder', 'F', 0],
  ['the folders in a folder', 'F', 1],
  ['a folder', 'F', 2],
])('takes the lost answer of the delete of %s', async (_what, path, passed) => {
  await rm(join(a.root, path), { recursive: true })
  let seen = 0
  a.network.dropNextResponse((url, method) => isCommit(url, method) && seen++ === passed)
  await expect(a.sync(S)).rejects.toThrow()
  await server.create('other.md', 'other\n')
  await a.restart()
  await a.sync(S)
  await a.sync(S)
  const left = path === 'F' ? ['Empty'] : ['F', 'F/Sub', 'F/Sub/deep.md', 'F/a.md']
  expect(await onServer()).toEqual([...left, 'other.md'])
  expect(status().reconciliation).toBeNull()
  expect(await a.text('other.md')).toBe('other\n')
})
