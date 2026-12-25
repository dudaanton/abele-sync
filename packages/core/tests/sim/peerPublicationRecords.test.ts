import { expect, it } from 'vitest'
import type { ChangeItem } from '@abele/sync-protocol'
import {
  ExpectedWrites,
  pull,
  recoverPendingPullWrites,
  sha256,
  type EngineClient,
  type StateStore,
} from '../../src/index.js'
import type { PeerPublications, PeerPublicationRecord } from '../../src/peerPublications.js'
import { DurableStateStore } from './durableState.js'
import { MemoryStreamingFS } from './streamingMemoryFs.js'
import { SimScheduler } from './scheduler.js'

it.each(['install', 'remove'])('restarts a rolled-back %s publication', async (cut) => {
  const scheduler = new SimScheduler(1)
  let fs = new MemoryStreamingFS(scheduler)
  let state = new DurableStateStore(scheduler)
  const bytes = new Uint8Array([1])
  const file = {
    file_id: 'f',
    version_id: 'v1',
    path: 'a.bin',
    sha: await sha256(bytes),
    size: 1,
    mtime: 1,
    seq: 1,
    kind: 'attachment' as const,
  }
  const gone: ChangeItem = {
    ...file,
    seq: 2,
    version_id: 'v2',
    op: 'delete',
    prev_path: null,
    sha: null,
    size: null,
    mtime: null,
    actor: { kind: 'system', id: 'test', name: 'test' },
    at: '',
  }
  let deleting = false
  let abortRecord = false
  const client = {
    manifest: async () => ({ items: [file], head_seq: 1, next: null }),
    changes: async (since: number) => ({
      items: deleting && since < 2 ? [gone] : [],
      next_since: deleting ? 2 : 1,
      head_seq: deleting ? 2 : 1,
    }),
    getBlob: async () => bytes,
  } as unknown as EngineClient
  const makePort = (): PeerPublications => ({
    lookup: async () => ({ status: 'none' }),
    record: async (tx: StateStore, publication: PeerPublicationRecord) => {
      await tx.setMeta!('host-publication:f', JSON.stringify(publication))
      if (abortRecord) throw new Error('publication transaction interrupted')
    },
  })
  const sync = () =>
    pull(client, fs, state, {
      filter: { excluded: () => false },
      expected: new ExpectedWrites(),
      dirty: new Set(),
      peerPublications: makePort(),
      onApplied: () => {
        throw new Error('simulated lost notification')
      },
    })
  const restart = () => {
    scheduler.crash()
    fs = fs.reopen()
    state = state.reopen()
  }
  const record = async () => JSON.parse((await state.getMeta('host-publication:f')) ?? 'null')
  if (cut === 'install') {
    abortRecord = true
    await expect(sync()).rejects.toThrow('publication transaction interrupted')
    restart()
    expect(await record()).toBeNull()
    expect(await state.byFileId('f')).toBeNull()
    expect(await state.getMeta('pull-write:f')).not.toBeNull()
    abortRecord = false
    await recoverPendingPullWrites(fs, state, ['f'], client, { peerPublications: makePort() })
  } else await sync()
  restart()
  expect(await record()).toMatchObject({
    status: 'published',
    entry: { fileId: 'f', versionId: 'v1', path: 'a.bin', sha: file.sha },
    seq: 1,
  })
  deleting = true
  if (cut === 'remove') {
    abortRecord = true
    await expect(sync()).rejects.toThrow('publication transaction interrupted')
    restart()
    expect(await record()).toMatchObject({ status: 'published', seq: 1 })
    expect(await state.byFileId('f')).not.toBeNull()
    abortRecord = false
  }
  await sync()
  restart()
  expect(await record()).toMatchObject({
    status: 'removed',
    fileId: 'f',
    versionId: 'v2',
    path: 'a.bin',
    seq: 2,
  })
  expect(await state.byFileId('f')).toBeNull()
})
