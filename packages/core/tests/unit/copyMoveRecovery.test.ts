import { releaseReconciliation, writeReconciliation } from '../../src/pullReconciliation.js'
import { expect, it } from 'vitest'
import { giveUpCopyMoves, noteCopyMove, recoverCopyMoves } from '../../src/conflictCopy.js'
import { FileRetries, fileErrors } from '../../src/fileRetry.js'
import { MemoryFileSystem, MemoryStateStore, type StateEntry } from '../../src/index.js'

const entry = (name: string): StateEntry => ({
  path: `${name}/N.md`,
  wirePath: `${name}/N.md`,
  fileId: name,
  versionId: `${name}-1`,
  sha: 'a'.repeat(64),
  size: 1,
  mtime: 1,
})
const copyOf = (name: string) => `${name}/N (Conflicted copy).md`

/** Files moved to their copies, none of the moves settled; the folders in `closed` do not open. */
async function moved(...names: string[]) {
  const disk = new MemoryFileSystem()
  const state = new MemoryStateStore()
  const closed = new Set<string>()
  const stat = disk.stat.bind(disk)
  disk.stat = async (path) => {
    if (closed.has(path.split('/')[0]!))
      throw Object.assign(new Error('closed'), { code: 'EACCES' })
    return stat(path)
  }
  for (const name of names) {
    await state.put(entry(name))
    await disk.writeAtomic(copyOf(name), new Uint8Array([1]), 1)
    await noteCopyMove(state, entry(name), copyOf(name))
  }
  let now = 0
  const retries = new FileRetries(
    state,
    () => now,
    () => {}
  )
  const recover = async () => {
    await retries.load()
    await recoverCopyMoves(fileErrors(disk), state, retries, () => {})
  }
  return { disk, state, closed, retries, recover, later: () => (now += 3_600_000) }
}

it('finishes the copies it can look at, and leaves both names of the others alone', async () => {
  const { state, closed, retries, recover, later } = await moved('A', 'B', 'C')
  closed.add('B')
  for (let round = 0; round < 4; round++) {
    await recover()
    expect(await state.get('A/N.md')).toBeNull()
    expect(await state.get('C/N.md')).toBeNull()
    expect((await state.get('B/N.md'))?.fileId).toBe('B')
    later()
    for (const path of ['B/N.md', copyOf('B')]) expect(retries.ready(path, 'scan')).toBe(false)
    for (const path of ['A/N.md', copyOf('A')]) expect(retries.ready(path, 'scan')).toBe(true)
  }
  closed.clear()
  await recover()
  expect(await state.get('B/N.md')).toBeNull()
  expect(retries.list()).toEqual([])
  expect(await state.metadataKeys('conflict-copy-move')).toEqual([])
})

it('finishes a copy in a store that cannot list its metadata, and holds one it cannot', async () => {
  const { state, closed, retries, recover } = await moved('A', 'B')
  Object.defineProperty(state, 'metadataKeys', { value: undefined })
  closed.add('B')
  await recover()
  expect(await state.get('A/N.md')).toBeNull()
  expect((await state.get('B/N.md'))?.fileId).toBe('B')
  for (const path of ['B/N.md', copyOf('B')]) expect(retries.ready(path, 'scan')).toBe(false)
  closed.clear()
  await recover()
  expect(await state.get('B/N.md')).toBeNull()
  for (const path of ['B/N.md', copyOf('B')]) expect(retries.ready(path, 'scan')).toBe(true)
})

it('waits on, without a failure, for a file that is at neither name', async () => {
  const { disk, state, retries, recover, later } = await moved('A')
  await disk.remove(copyOf('A'))
  for (let round = 0; round < 4; round++) {
    await recover()
    expect((await state.get('A/N.md'))?.fileId).toBe('A')
    for (const phase of ['scan', 'pull', 'push', 'recovery'] as const)
      for (const path of ['A/N.md', copyOf('A')]) expect(retries.ready(path, phase)).toBe(false)
    expect(retries.list().map((row) => row.path)).toEqual(['A/N.md', copyOf('A')])
    // A retry the person asks for looks again, and is no answer from the disk.
    await retries.retryNow()
    expect(retries.ready('A/N.md', 'scan')).toBe(false)
    later()
  }
  // Put back where it was, it keeps its entry.
  await disk.writeAtomic('A/N.md', new Uint8Array([1]), 1)
  await recover()
  expect((await state.get('A/N.md'))?.fileId).toBe('A')
  expect(retries.ready('A/N.md', 'scan')).toBe(true)
  expect(retries.list()).toEqual([])
  expect(await state.metadataKeys('conflict-copy-move')).toEqual([])
})

it('holds both names from before the move is on record', async () => {
  const state = new MemoryStateStore()
  const retries = new FileRetries(
    state,
    () => 0,
    () => {}
  )
  const { setMeta } = state
  state.setMeta = async (key, value) => {
    for (const path of ['A/N.md', copyOf('A')]) expect(retries.ready(path, 'scan')).toBe(false)
    await setMeta.call(state, key, value)
  }
  await noteCopyMove(state, entry('A'), copyOf('A'), retries)
  expect(await state.metadataKeys('conflict-copy-move:')).toHaveLength(1)
})

it('does not take a broken database for a file that cannot be read', async () => {
  const { state, recover } = await moved('A')
  state.byFileId = async () => {
    throw new Error('database gone')
  }
  await expect(recover()).rejects.toThrow('database gone')
})

/** The same, on a disk whose folders can be listed, with a person who removed the copies. */
async function removedByHand(...names: string[]) {
  const made = await moved(...names)
  const { disk, state } = made
  for (const name of names) await disk.remove(copyOf(name))
  /** The folders that are there, empty or not, and those that cannot be listed. */
  const folders = new Set(names)
  const unlisted = new Set<string>()
  const others = new Set(['Other.md'])
  Object.assign(disk, {
    listChildren: async (parent: string) => {
      if (unlisted.has(parent)) throw Object.assign(new Error('closed'), { code: 'EACCES' })
      const children = new Map<string, 'file' | 'directory'>()
      if (parent === '') {
        for (const name of others) children.set(name, 'file')
        for (const name of folders) children.set(name, 'directory')
      }
      for await (const { path } of disk.list())
        if (path.slice(0, Math.max(0, path.lastIndexOf('/'))) === parent) children.set(path, 'file')
      return [...children].map(([path, kind]) => ({ path, kind }))
    },
  })
  let now = 0
  let retries: FileRetries
  const restart = () => {
    retries = new FileRetries(
      state,
      () => now,
      () => {}
    )
  }
  restart()
  for (const name of names) await noteCopyMove(state, entry(name), copyOf(name), retries!)
  let rewound = 0
  /** One sync; answers the files still waiting. */
  const sync = async (again = false) => {
    await retries.load()
    const gone = await recoverCopyMoves(fileErrors(disk), state, retries, () => {}, again)
    await giveUpCopyMoves(
      state,
      gone,
      retries,
      () => {},
      async (tx) => {
        rewound++
        await tx.setCursor(0)
      }
    )
    return names.filter((name) => retries.copying(name))
  }
  return {
    ...made,
    folders,
    unlisted,
    others,
    restart,
    sync,
    pass: (ms: number) => (now += ms),
    rewound: () => rewound,
    current: () => retries,
  }
}
const MINUTE = 60_000

it('gives a copy up when both names are gone at two syncs, the second after a restart', async () => {
  const { state, sync, restart, current, rewound } = await removedByHand('A')
  await state.setCursor(7)
  expect(await sync()).toEqual(['A'])
  expect((await state.get('A/N.md'))?.fileId).toBe('A')
  restart()
  expect(await sync()).toEqual([])
  expect(await state.get('A/N.md')).toBeNull()
  expect(await state.metadataKeys('conflict-copy-move')).toEqual([])
  expect(current().list()).toEqual([])
  for (const path of ['A/N.md', copyOf('A')]) expect(current().ready(path, 'pull')).toBe(true)
  // The vault is walked again, once, for the version it holds.
  expect(await state.getCursor()).toBe(0)
  expect(await sync()).toEqual([])
  expect(rewound()).toBe(1)
})

it('gives a copy up at two syncs after the restart that cut its move off', async () => {
  const { sync, restart } = await removedByHand('A')
  restart()
  expect(await sync()).toEqual(['A'])
  expect(await sync()).toEqual([])
})

it('gives a copy up without a restart only once ten minutes have passed', async () => {
  const { sync, pass } = await removedByHand('A')
  for (let n = 0; n < 5; n++) {
    expect(await sync()).toEqual(['A'])
    pass(MINUTE)
  }
  pass(5 * MINUTE - 1)
  expect(await sync()).toEqual(['A'])
  pass(1)
  expect(await sync()).toEqual([])
})

it('does not count two looks of one sync as two syncs', async () => {
  const { sync, restart } = await removedByHand('A')
  restart()
  expect(await sync()).toEqual(['A'])
  expect(await sync(true)).toEqual(['A'])
  expect(await sync()).toEqual([])
})

it.each(['unlisted', 'unreadable', 'folder gone with all else'] as const)(
  'counts from the start again after a sync that could not tell: %s',
  async (how) => {
    const { sync, restart, unlisted, closed, folders, others } = await removedByHand('A')
    restart()
    expect(await sync()).toEqual(['A'])
    for (let n = 0; n < 3; n++) {
      if (how === 'unlisted') unlisted.add('A')
      else if (how === 'unreadable') closed.add('A')
      else for (const names of [folders, others]) names.clear()
      restart()
      expect(await sync()).toEqual(['A'])
    }
    unlisted.clear()
    closed.clear()
    folders.add('A')
    others.add('Other.md')
    expect(await sync()).toEqual(['A'])
    expect(await sync()).toEqual([])
  }
)

it('takes a folder that is gone for removed only when the one above it still holds something', async () => {
  const { sync, restart, folders, others } = await removedByHand('A')
  restart()
  folders.clear()
  others.clear()
  for (let n = 0; n < 3; n++) expect(await sync()).toEqual(['A'])
  others.add('Other.md')
  expect(await sync()).toEqual(['A'])
  expect(await sync()).toEqual([])
})

it('waits on while a folder lists a name that cannot be looked at', async () => {
  const { disk, sync, restart } = await removedByHand('A')
  await disk.writeAtomic(copyOf('A'), new Uint8Array([1]), 1)
  disk.stat = async () => null
  restart()
  for (let n = 0; n < 3; n++) expect(await sync()).toEqual(['A'])
})

it('gives up wholly or not at all', async () => {
  const { state, sync, restart } = await removedByHand('A')
  restart()
  await sync()
  const transaction = state.transaction.bind(state)
  state.transaction = (async (work: (tx: typeof state) => Promise<unknown>) =>
    transaction(async (tx) => {
      await work(tx as typeof state)
      if ((await state.getMeta('conflict-copy-move:A')) !== null) throw new Error('the app closed')
    })) as typeof state.transaction
  await expect(sync()).rejects.toThrow('the app closed')
  expect((await state.get('A/N.md'))?.fileId).toBe('A')
  expect(await state.metadataKeys('conflict-copy-move')).toHaveLength(1)
  state.transaction = transaction
  expect(await sync()).toEqual([])
})

it('keeps copy move records behind overlapping recovery claims or journals', async () => {
  const { state, retries, recover } = await moved('A', 'B', 'C')
  await writeReconciliation(state, 'other', {
    schema: 1,
    connection: 'local',
    generation: null,
    revision: 'move',
    fileId: 'other',
    paths: [copyOf('A')],
    baseline: null,
    incoming: null,
    artifacts: [],
  })
  await state.setJournal({
    batchId: 'batch',
    idempotencyKey: 'key',
    startedAt: '',
    ops: [{ op: 'delete', file_id: 'B', base_version_id: 'B-1' }],
  })
  await recover()
  expect(await state.byFileId('A')).toEqual(entry('A'))
  expect(await state.byFileId('B')).toEqual(entry('B'))
  expect(await state.byFileId('C')).toBeNull()
  expect(retries.ready(copyOf('A'), 'scan')).toBe(false)
  expect(retries.ready(copyOf('B'), 'scan')).toBe(false)
  await releaseReconciliation(state, 'other', 'move')
  await state.setJournal(null)
  await recover()
  expect(await state.byFileId('A')).toBeNull()
  expect(await state.byFileId('B')).toBeNull()
})
