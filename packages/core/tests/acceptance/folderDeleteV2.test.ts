import { rm } from 'node:fs/promises'
import { join } from 'node:path'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import { V2SyncClient } from '@abele/sync-server/tests/helpers/v2SyncClient.js'
import { AccessClient, type EngineOptions } from '../../src/index.js'
import { acceptanceFixture, type AcceptanceDevice, type AcceptanceFixture } from './fixture.js'

/** A folder deleted on one device while another works in it. */

const S = 'server-1'
let f: AcceptanceFixture
let a: AcceptanceDevice
let b: AcceptanceDevice
let server: V2SyncClient

async function open(engineOptions: Partial<EngineOptions> = {}) {
  f = await acceptanceFixture(undefined, undefined, engineOptions, { connectRoots: false })
  ;[a, b] = f.devices as [AcceptanceDevice, AcceptanceDevice]
  const root = f.roots[0]!
  server = new V2SyncClient(root.token)
  const owner = AccessClient.fromToken(root.token, { fetch })
  for (const one of [a, b]) {
    const scope = { kind: root.info.scope.kind, id: root.info.scope.id }
    await one.paste((await owner.issue({ scope, label: one.name })).token, S)
  }
  await a.write('keep.md', 'keep\n')
  await a.write('F/a.md', 'one\n')
  await a.write('F/Sub/deep.md', 'deep\n')
  await settle()
}
const settle = async () => {
  for (let round = 0; round < 2; round++) for (const one of [a, b]) await one.sync(S)
}
const onServer = async () => (await server.manifest()).items.map((item) => item.path).sort()
const folders = async (one: AcceptanceDevice) => {
  const paths: string[] = []
  for await (const dir of one.fs.listDirectories()) paths.push(dir.path)
  return paths.filter((path) => !path.startsWith('.')).sort()
}
const drop = (path: string) => rm(join(a.root, path), { recursive: true })
const engineOf = (one: AcceptanceDevice) => one.connection(S).binding.engine

/** Run `work` on the server's side just before this device's next commit reaches it. */
function beforeNextCommit(one: AcceptanceDevice, work: () => Promise<unknown>) {
  const { client } = one.connection(S).binding
  const http = (client as unknown as { http: { send: (...args: unknown[]) => Promise<unknown> } })
    .http
  const send = http.send.bind(http)
  http.send = async (...args) => {
    if (args[1] === '/v2/commit') {
      http.send = send
      await work()
    }
    return send(...args)
  }
}
const edit = async (path: string, text: string) => {
  const item = (await server.manifest()).items.find((one) => one.path === path)!
  const blob = await server.upload(Buffer.from(text))
  await server.commit([
    {
      op: 'modify',
      file_id: item.file_id,
      base_version_id: item.version_id,
      ...blob,
      mtime: Date.now(),
    },
  ])
}

// Real servers and disks: a loaded machine takes longer than a unit test may.
vi.setConfig({ testTimeout: 90_000 })
beforeEach(() => open(), 90_000)
afterEach(() => f.close(), 90_000)

it('deletes a folder and everything in it on every device', async () => {
  await drop('F')
  await a.sync(S)
  expect(await onServer()).toEqual(['keep.md'])
  await settle()
  expect(await folders(b)).toEqual([])
  expect(await b.fs.stat('F/a.md')).toBeNull()
  expect(await onServer()).toEqual(['keep.md'])
})

it('keeps a file another device put into a folder deleted here', async () => {
  await drop('F')
  beforeNextCommit(a, () => server.create('F/new.md', 'new\n'))
  await a.sync(S)
  expect(await onServer()).toEqual(['F', 'F/new.md', 'keep.md'])
  await settle()
  expect(await onServer()).toEqual(['F', 'F/new.md', 'keep.md'])
  for (const one of [a, b]) {
    expect(await one.text('F/new.md')).toBe('new\n')
    expect(await folders(one)).toEqual(['F'])
  }
  expect(engineOf(a).status.heldDeletes).toBe(0)
})

it('keeps an edit another device made in a folder deleted here', async () => {
  await drop('F')
  beforeNextCommit(a, () => edit('F/Sub/deep.md', 'deep, edited\n'))
  await a.sync(S)
  await settle()
  expect(await onServer()).toEqual(['F', 'F/Sub', 'F/Sub/deep.md', 'keep.md'])
  for (const one of [a, b]) expect(await one.text('F/Sub/deep.md')).toBe('deep, edited\n')
})

it('keeps a folder another device made in a folder deleted here', async () => {
  await a.sync(S)
  await drop('F')
  beforeNextCommit(a, () => server.commit([{ op: 'mkdir', path: 'F/Other' }]))
  await a.sync(S)
  await settle()
  expect(await onServer()).toEqual(['F', 'F/Other', 'keep.md'])
  for (const one of [a, b]) expect(await folders(one)).toEqual(['F', 'F/Other'])
})

it('keeps a file put into the folder between the deletes of its files and its own', async () => {
  await drop('F')
  beforeNextCommit(a, async () =>
    beforeNextCommit(a, () => server.create('F/Sub/late.md', 'late\n'))
  )
  await a.sync(S)
  await settle()
  expect(await onServer()).toEqual(['F', 'F/Sub', 'F/Sub/late.md', 'keep.md'])
  for (const one of [a, b]) expect(await one.text('F/Sub/late.md')).toBe('late\n')
  const requests = a.network.requests.length
  await a.sync(S)
  expect(a.network.requests.slice(requests).some(({ url }) => url.endsWith('/commit'))).toBe(false)
})

it('never sends a recursive delete an earlier version recorded', async () => {
  const { state } = a.connection(S).binding
  const doc = JSON.parse((await state.getMeta('v2-directories'))!)
  const old = doc.directories.find((dir: { path: string }) => dir.path === 'F')
  doc.pending = {
    key: 'recorded-before',
    op: { op: 'delete_directory', file_id: old.file_id, base_version_id: old.version_id },
    identity: old.identity,
    localPath: 'F',
  }
  await state.setMeta('v2-directories', JSON.stringify(doc))
  await drop('F')
  await server.create('F/new.md', 'new\n')
  await settle()
  expect(await onServer()).toEqual(expect.arrayContaining(['F/new.md', 'keep.md']))
  expect(await b.text('F/new.md')).toBe('new\n')
})

it('deletes a confirmed large folder in few requests', async () => {
  await f.close()
  await open({ deleteGuard: undefined })
  const COUNT = 120
  for (let n = 0; n < COUNT; n++) await a.write(`F/n${n}.md`, `text ${n}\n`)
  await a.sync(S)
  await drop('F')
  const before = a.network.requests.length
  await a.sync(S)
  const held = await engineOf(a).heldDeletes()
  expect(held).toHaveLength(COUNT + 2)
  await engineOf(a).decideDeletes(
    'confirm',
    held.map(({ fileId }) => fileId)
  )
  const commits = a.network.requests.slice(before).filter(({ url }) => url.endsWith('/commit'))
  // A hundred files at a time, the folders inside it, and the folder.
  expect(commits.length).toBeLessThanOrEqual(4)
  expect(engineOf(a).status.heldDeletes).toBe(0)
  expect(await onServer()).toEqual(['keep.md'])
  // What was confirmed is no reason to hold the next file deleted.
  await a.delete('keep.md')
  await a.sync(S)
  expect(engineOf(a).status.heldDeletes).toBe(0)
  expect(await onServer()).toEqual([])
})

it('finishes the delete of a large folder after a restart in the middle of it', async () => {
  for (let n = 0; n < 130; n++) await a.write(`F/n${n}.md`, `text ${n}\n`)
  await a.sync(S)
  await drop('F')
  // The first hundred go, and the connection with them.
  beforeNextCommit(a, async () =>
    beforeNextCommit(a, async () => {
      throw new TypeError('synthetic network disconnected')
    })
  )
  await expect(a.sync(S)).rejects.toThrow()
  const left = (await onServer()).length
  expect(left).toBeGreaterThan(20)
  expect(left).toBeLessThan(50)
  // Stopped between two commits rather than in one: nothing is under way.
  await a.connection(S).binding.state.setJournal(null)
  await a.restart()
  await a.sync(S)
  expect(engineOf(a).status.reconciliation).toBeNull()
  expect(await onServer()).toEqual(['keep.md'])
})

it('counts unconfirmed folder deletes toward the guard when the answer was lost', async () => {
  await f.close()
  await open({ deleteGuard: { count: 123, floor: 123, share: 1 } })
  for (let n = 0; n < 120; n++) await a.write(`F/n${n}.md`, `text ${n}\n`)
  await a.sync(S)
  await drop('F')
  a.network.dropNextResponse((url, method) => method === 'POST' && url.endsWith('/v2/commit'))
  await expect(a.sync(S)).rejects.toThrow()
  await a.restart()
  await a.sync(S)
  await a.sync(S)
  expect(await onServer()).toEqual(['keep.md'])
  await a.delete('keep.md')
  await a.sync(S)
  expect(engineOf(a).status.heldDeletes).toBe(1)
  expect(await onServer()).toEqual(['keep.md'])
})
