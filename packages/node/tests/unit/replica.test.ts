import { mkdir, mkdtemp, rm, readFile, readdir, symlink, unlink } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { expect, it, vi } from 'vitest'
import {
  ExpectedWrites,
  GENERATION_KEY,
  pull,
  reconcileGeneration,
  recoverPullIntents,
  selectiveDefaults,
  sha256,
  SyncEngine,
  type EngineClient,
} from '@abele/sync-core'
import { encodeAccessToken, type ChangeItem, type CommitOp } from '@abele/sync-protocol'
import releasedPulls from '../../../core/tests/fixtures/released-pull-5ee4498.json' with { type: 'json' }
import {
  openNodeReplica,
  writeConfig,
  readConfig,
  acquireLock,
  SqliteStateStore,
  stateDbFile,
} from '../../src/index.js'
import { NodeFileSystem } from '../../src/nodeFs.js'

// A stable boot clock keeps these composition checks independent of host OS permissions.
vi.mock('node:os', async (original) => ({
  ...(await original<typeof import('node:os')>()),
  uptime: () => 1000,
}))

const key = encodeAccessToken({
  v: 1,
  address: 'http://localhost:8787',
  key: 'a'.repeat(43),
  scope: { kind: 'folder', id: 'root', path: '/' },
})
const connection = {
  protocol: 2,
  token_id: 'd1',
  space_id: 'v1',
  scope: { kind: 'folder', id: 'root', path: '/' },
  status: 'active',
  limits: { max_file_bytes: 200 * 1024 * 1024, quota_bytes: null },
}

it.each(['startup only', 'B restored', 'empty restore', 'A restored', 'occupied target'])(
  'recovers the released buffered move checkpoint (%s)',
  async (scenario) => {
    const dir = await mkdtemp(join(tmpdir(), 'abele-pull-startup-'))
    const image = releasedPulls.find(({ phase }) => phase === 'buffered-move')!
    const transport = vi.fn(async () => Response.json(connection))
    const options = { dir, key, fetch: transport }
    try {
      const replica = await openNodeReplica(options)
      try {
        await replica.state.put(image.base)
        if (scenario !== 'startup only')
          await replica.state.setMeta(GENERATION_KEY, 'displaced-generation')
        replica.state.setMeta(`pull-write:${image.base.fileId}`, image.intent)
        for (const file of image.files)
          await replica.fs.writeAtomic(file.path, Uint8Array.from(file.bytes), file.mtime)
      } finally {
        replica.close()
      }
      transport.mockClear()
      const reopened = await openNodeReplica(options)
      try {
        expect(transport).toHaveBeenCalledTimes(1)
        expect(reopened.state.getMeta(`pull-write:${image.base.fileId}`)).toBeNull()
        expect(await reopened.state.byFileId(image.base.fileId)).toEqual(image.base)
        for (const file of image.files)
          expect(await readFile(join(dir, file.path))).toEqual(Buffer.from(file.bytes))
        if (scenario !== 'startup only') await settleRestoredBufferedMove(reopened, scenario)
      } finally {
        reopened.close()
      }
    } finally {
      await rm(dir, { recursive: true, force: true })
    }
  }
)

it.each(['acknowledged', 'queued', 'released stale reference', 'unexplained artifact'])(
  'restores over a receipt-only interrupted move (%s)',
  async (scenario) => {
    const dir = await mkdtemp(join(tmpdir(), 'abele-move-receipt-'))
    const image = releasedPulls.find(({ phase }) => phase === 'buffered-move')!
    const receiptId = 'a'.repeat(32)
    const claimKey = 'reconciliation:v1:file:file'
    const options = { dir, key, fetch: async () => Response.json(connection) }
    try {
      let replica = await openNodeReplica(options)
      try {
        await replica.state.put(image.base)
        await replica.state.setMeta(GENERATION_KEY, 'displaced-generation')
        await replica.state.setMeta(
          `pull-write:${image.base.fileId}`,
          JSON.stringify({ ...JSON.parse(image.intent), format: 2, receiptId })
        )
        for (const file of image.files)
          await replica.fs.writeAtomic(file.path, Uint8Array.from(file.bytes), file.mtime)
        if (scenario === 'queued') {
          await recoverPullIntents(replica.fs, replica.state, [image.base.fileId])
        } else {
          replica.close()
          replica = await openNodeReplica(options)
        }

        expect(await replica.state.getMeta(`pull-write:${image.base.fileId}`)).toBeNull()
        expect(replica.state.metadataKeys('pull-cleanup:')).toHaveLength(
          scenario === 'queued' ? 1 : 0
        )
        const claim = JSON.parse((await replica.state.getMeta(claimKey))!)
        if (scenario === 'released stale reference' || scenario === 'unexplained artifact') {
          if (scenario === 'unexplained artifact')
            await mkdir(join(dir, '.abele-sync', 'installations', receiptId), { recursive: true })
          await replica.state.setMeta(
            claimKey,
            JSON.stringify({ ...claim, artifacts: [{ kind: 'receipt', id: receiptId }] })
          )
        } else {
          expect(claim.artifacts).toEqual([])
        }
        if (scenario === 'unexplained artifact') {
          expect(
            await reconcileGeneration(replica.state, 'restored-generation', { fs: replica.fs })
          ).toBe(true)
          expect(await replica.state.getMeta(claimKey)).toMatch(receiptId)
          expect(await replica.fs.read('new.bin')).toEqual(Uint8Array.from(image.files[0]!.bytes))
          return
        }
        await settleRestoredBufferedMove(replica, 'B restored')
      } finally {
        replica.close()
      }
      const restarted = await openNodeReplica(options)
      try {
        expect(await restarted.fs.read('new.bin')).toEqual(Uint8Array.of(7, 8, 9))
        expect(await restarted.state.byFileId('other')).toMatchObject({ versionId: 'edited' })
        expect(restarted.state.metadataKeys('reconciliation:v1:')).toEqual([])
        expect(restarted.state.metadataKeys('pull-cleanup:')).toEqual([])
      } finally {
        restarted.close()
      }
    } finally {
      await rm(dir, { recursive: true, force: true })
    }
  }
)

async function settleRestoredBufferedMove(
  replica: Awaited<ReturnType<typeof openNodeReplica>>,
  scenario: string
) {
  const { fs, state } = replica
  const checkpoint = releasedPulls.find(({ phase }) => phase === 'buffered-move')!
  const old = checkpoint.base
  const moved = checkpoint.files[0]!
  const object = await fs.fileIdentity?.(moved.path)
  expect(JSON.parse((await state.getMeta('reconciliation:v1:file:file'))!)).toMatchObject({
    schema: 1,
    generation: 'displaced-generation',
    interruptedMove: true,
  })
  expect(await reconcileGeneration(state, 'restored-generation', { fs })).toBe(true)
  expect(await state.byFileId(old.fileId)).toBeNull()
  expect(state.metadataKeys('reconciliation:v1:')).toEqual([])
  expect(await state.getMeta('reconciliation-current-head')).toBeNull()
  const restoredBytes = Uint8Array.from(checkpoint.bytes)
  const head: ChangeItem = {
    file_id: scenario === 'B restored' ? 'other' : old.fileId,
    version_id: 'restored-version',
    path: scenario === 'B restored' || scenario === 'occupied target' ? moved.path : old.path,
    sha: scenario === 'B restored' ? old.sha : await sha256(restoredBytes),
    size: old.size,
    mtime: moved.mtime,
    seq: 1,
    op: 'create',
    prev_path: null,
    kind: 'attachment',
    actor: { kind: 'system', id: 'server', name: 'server' },
    at: '',
  }
  const history: ChangeItem[] = scenario === 'empty restore' ? [] : [head]
  const outbound: CommitOp[] = []
  const commitRaw: EngineClient['commitRaw'] = async (ops) => {
    outbound.push(...ops)
    const results = ops.map((op) => {
      if (op.op !== 'modify' && op.op !== 'create')
        throw new Error(`unexpected outbound operation: ${op.op}`)
      // The binary create race keeps the restored head when mtimes are equal.
      if (op.op === 'create' && op.path === head.path)
        return {
          ...head,
          sha: head.sha!,
          mtime: head.mtime!,
          size: head.size!,
          status: 'merged' as const,
        }
      const row = {
        ...head,
        ...op,
        file_id: op.op === 'create' ? 'preserved' : op.file_id,
        version_id: 'edited',
        seq: (history.at(-1)?.seq ?? 0) + 1,
      }
      history.push(row)
      return { ...row, status: 'applied' as const }
    })
    return { body: { head_seq: history.at(-1)?.seq ?? 0, results }, replayed: false }
  }
  const headSeq = () => history.at(-1)?.seq ?? 0
  const client = {
    commitRaw,
    hasBlob: async () => true,
    getBlob: async () => restoredBytes,
    versionBytes: async () => restoredBytes,
    state: async () => ({
      head_seq: headSeq(),
      settings: { max_file_bytes: 10000, quota_bytes: null },
    }),
    manifest: async () => ({ items: history, next: null, head_seq: headSeq() }),
    versions: async (id: string) => history.filter(({ file_id }) => file_id === id).reverse(),
    changes: async (cursor: number) => ({
      items: history.filter(({ seq }) => seq > cursor),
      next_since: headSeq(),
      head_seq: headSeq(),
    }),
  } as unknown as EngineClient
  const engine = new SyncEngine({ fs, state, client, selective: selectiveDefaults() })
  if (scenario === 'occupied target') {
    await engine.sync()
    await engine.sync()
    expect(await fs.read(moved.path)).toEqual(restoredBytes)
    const survivors = []
    for await (const info of fs.list()) if (info.path !== moved.path) survivors.push(info.path)
    expect(survivors).toHaveLength(1)
    expect(await fs.read(survivors[0]!)).toEqual(Uint8Array.from(moved.bytes))
    expect(await state.byFileId(old.fileId)).toMatchObject({
      versionId: head.version_id,
      path: moved.path,
    })
    expect(outbound).toHaveLength(2)
    expect(outbound).toEqual(
      expect.arrayContaining([
        expect.objectContaining({ op: 'create', path: survivors[0], sha: old.sha }),
        expect.objectContaining({ op: 'create', path: moved.path, sha: old.sha }),
      ])
    )
    expect(state.metadataKeys('reconciliation:v1:')).toEqual([])
    expect(await state.getMeta('reconciliation-current-head')).toBeNull()
    return
  }
  const filter = { excluded: () => false }
  await pull(client, fs, state, { expected: new ExpectedWrites(), dirty: new Set(), filter })
  expect(state.metadataKeys('reconciliation:v1:')).toEqual([])
  expect(await state.getMeta('reconciliation-current-head')).toBeNull()
  expect(await fs.fileIdentity?.(moved.path)).toBe(object)
  expect(await fs.read(moved.path)).toEqual(Uint8Array.from(moved.bytes))
  const names: string[] = []
  for await (const info of fs.list()) names.push(info.path)
  expect(names.sort()).toEqual(
    scenario === 'A restored' ? [moved.path, old.path].sort() : [moved.path]
  )
  if (scenario === 'A restored') {
    expect(await fs.read(old.path)).toEqual(restoredBytes)
    expect(await state.byFileId(old.fileId)).toMatchObject({
      versionId: head.version_id,
      path: old.path,
    })
  } else {
    expect(await fs.stat(old.path)).toBeNull()
    expect(await state.byFileId(old.fileId)).toBeNull()
  }
  if (scenario === 'B restored') {
    const edited = Uint8Array.of(7, 8, 9)
    expect(await state.byFileId(head.file_id)).toMatchObject({
      versionId: head.version_id,
      path: moved.path,
    })
    await fs.writeAtomic(moved.path, edited, 3)
    await engine.sync()
    await engine.sync()
    expect(outbound).toEqual([
      expect.objectContaining({
        op: 'modify',
        file_id: head.file_id,
        base_version_id: head.version_id,
        sha: await sha256(edited),
      }),
    ])
    expect(await state.byFileId(head.file_id)).toMatchObject({ versionId: 'edited' })
  }
}

it.each([false, true])(
  'opens a replica with a staged move handoff (restore=%s)',
  async (restore) => {
    const dir = await mkdtemp(join(tmpdir(), 'abele-staged-move-'))
    const image = releasedPulls.find(({ phase }) => phase === 'sealed-move')!
    const options = { dir, key, fetch: async () => Response.json(connection) }
    let stageId: string
    try {
      const replica = await openNodeReplica(options)
      try {
        await replica.state.put(image.base)
        if (restore) await replica.state.setMeta(GENERATION_KEY, 'displaced-generation')
        const intent = JSON.parse(image.intent)
        const stage = await replica.fs.beginAtomicWrite!('new.bin', 2, null)
        stageId = stage.id
        await stage.append(0, Uint8Array.from(image.bytes))
        await stage.seal({ sha: intent.sha, size: intent.size })
        await replica.state.setMeta(
          `pull-write:${image.base.fileId}`,
          JSON.stringify({ ...intent, stageId: stage.id })
        )
        for (const file of image.files)
          await replica.fs.writeAtomic(file.path, Uint8Array.from(file.bytes), file.mtime)
      } finally {
        replica.close()
      }
      const reopened = await openNodeReplica(options)
      try {
        const saved = reopened.state.getMeta(`pull-write:${image.base.fileId}`)
        expect(JSON.parse(saved!)).toMatchObject({ compatibilityHandoff: true })
        expect(await reopened.state.byFileId(image.base.fileId)).toEqual(image.base)
        expect(await readFile(join(dir, 'new.bin'))).toEqual(Buffer.from(image.files[0]!.bytes))
        if (restore) {
          await settleRestoredBufferedMove(reopened, 'B restored')
          expect(reopened.state.metadataKeys('pull-cleanup:')).toEqual([])
          const stages = []
          for await (const stage of reopened.fs.listStages!()) stages.push(stage.id)
          expect(stages).not.toContain(stageId)
        }
      } finally {
        reopened.close()
      }
      if (restore) {
        const restarted = await openNodeReplica(options)
        try {
          expect(await restarted.fs.read('new.bin')).toEqual(Uint8Array.of(7, 8, 9))
          expect(await restarted.state.byFileId('other')).toMatchObject({ versionId: 'edited' })
          expect(restarted.state.metadataKeys('reconciliation:v1:')).toEqual([])
        } finally {
          restarted.close()
        }
      }
    } finally {
      await rm(dir, { recursive: true, force: true })
    }
  }
)

it.each([
  { saved: false, handedOff: false },
  { saved: true, handedOff: false },
  { saved: false, handedOff: true },
  { saved: true, handedOff: true },
])('reopens a passive staged create twice ($saved, $handedOff)', async ({ saved, handedOff }) => {
  const dir = await mkdtemp(join(tmpdir(), 'abele-passive-create-'))
  const options = { dir, key, fetch: async () => Response.json(connection) }
  const bytes = Uint8Array.of(7)
  let stageId: string
  try {
    const replica = await openNodeReplica(options)
    try {
      const stage = await replica.fs.beginAtomicWrite!('current.bin', 2, null)
      stageId = stage.id
      await stage.append(0, bytes)
      const sha = await sha256(bytes)
      await stage.seal({ sha, size: 1 })
      await replica.fs.writeAtomic('intermediate.bin', bytes, 1)
      if (saved) await replica.fs.writeAtomic('current.bin', Uint8Array.of(9), 3)
      await replica.state.setMeta(
        'reconciliation-current-head',
        JSON.stringify([['file', 'claim']])
      )
      await replica.state.setMeta(
        'reconciliation:v1:file:file',
        JSON.stringify({
          schema: 2,
          fileId: 'file',
          revision: 'claim',
          connection: 'local',
          generation: null,
          paths: handedOff ? ['intermediate.bin', 'current.bin'] : ['intermediate.bin'],
          baseline: null,
          incoming: null,
          artifacts: [],
        })
      )
      await replica.state.setMeta(
        'reconciliation:v1:path:intermediate.bin',
        JSON.stringify(['file'])
      )
      if (handedOff)
        await replica.state.setMeta('reconciliation:v1:path:current.bin', JSON.stringify(['file']))
      await replica.state.setMeta(
        'pull-write:file',
        JSON.stringify({
          format: 2,
          fileId: 'file',
          versionId: 'current',
          seq: 2,
          wirePath: 'current.bin',
          target: 'current.bin',
          from: null,
          base: null,
          sha,
          size: 1,
          mtime: 2,
          stageId,
          ...(handedOff ? { compatibilityHandoff: true } : {}),
        })
      )
    } finally {
      replica.close()
    }
    for (let restart = 0; restart < 2; restart++) {
      const replica = await openNodeReplica(options)
      try {
        expect(await replica.state.getMeta('pull-write:file')).toBeNull()
        expect(replica.state.metadataKeys('pull-cleanup:')).toEqual([])
        expect(await replica.state.byFileId('file')).toBeNull()
        expect(await replica.fs.read('intermediate.bin')).toEqual(bytes)
        if (saved) expect(await replica.fs.read('current.bin')).toEqual(Uint8Array.of(9))
        else expect(await replica.fs.stat('current.bin')).toBeNull()
        expect(
          JSON.parse((await replica.state.getMeta('reconciliation:v1:file:file'))!)
        ).toMatchObject({ schema: 2, paths: ['intermediate.bin', 'current.bin'] })
        const stages = []
        for await (const stage of replica.fs.listStages!()) stages.push(stage.id)
        expect(stages).not.toContain(stageId)
      } finally {
        replica.close()
      }
    }
  } finally {
    await rm(dir, { recursive: true, force: true })
  }
})

it('keeps durable state outside the folder and resumes on restart', async () => {
  const root = await mkdtemp(join(tmpdir(), 'abele-state-'))
  const dir = join(root, 'vault'),
    stateDir = join(root, 'state')
  const transport = vi.fn(async () => Response.json(connection))
  try {
    const replica = await openNodeReplica({ dir, stateDir, key, fetch: transport })
    try {
      await replica.state.setCursor(41)
      await replica.fs.writeAtomic('example.md', new TextEncoder().encode('hello'), 1000)
      expect(await readdir(stateDir)).toEqual(
        expect.arrayContaining(['config.json', 'state.db', 'lock'])
      )
      await expect(
        openNodeReplica({ dir, stateDir: join(root, 'other'), key, fetch: transport })
      ).rejects.toThrow(/another abele-sync/)
      await expect(
        openNodeReplica({ dir: join(root, 'second'), stateDir, key, fetch: transport })
      ).rejects.toThrow()
    } finally {
      replica.close()
    }
    expect(
      (await readdir(join(dir, '.abele-sync'))).filter(
        (name) => !['tmp', 'stages', 'code-approvals'].includes(name)
      )
    ).toEqual([])
    const reopened = await openNodeReplica({ dir, stateDir, key, fetch: transport })
    try {
      expect(await reopened.state.getCursor()).toBe(41)
      expect(transport).toHaveBeenCalledTimes(1)
    } finally {
      reopened.close()
    }
    await expect(
      openNodeReplica({ dir: join(root, 'second'), stateDir, key, fetch: transport })
    ).rejects.toThrow(/another directory/)
  } finally {
    await rm(root, { recursive: true, force: true })
  }
})

it('refuses state directories inside the folder except the default', async () => {
  const dir = await mkdtemp(join(tmpdir(), 'abele-nested-state-'))
  try {
    await expect(openNodeReplica({ dir, stateDir: join(dir, 'private'), key })).rejects.toThrow(
      /inside/
    )
    const replica = await openNodeReplica({
      dir,
      stateDir: join(dir, '.abele-sync'),
      key,
      fetch: async () => Response.json(connection),
    })
    replica.close()
  } finally {
    await rm(dir, { recursive: true, force: true })
  }
})

it('refuses a nested state directory reached through a symlink', async () => {
  const root = await mkdtemp(join(tmpdir(), 'abele-state-alias-'))
  try {
    await symlink(root, join(root, 'alias'))
    await expect(
      openNodeReplica({ dir: root, stateDir: join(root, 'alias', 'private'), key })
    ).rejects.toThrow(/inside/)
  } finally {
    await rm(root, { recursive: true, force: true })
  }
})

it('fences writes when the external state lock is lost', async () => {
  const root = await mkdtemp(join(tmpdir(), 'abele-state-claim-'))
  const stateDir = join(root, 'state')
  try {
    const replica = await openNodeReplica({
      dir: join(root, 'vault'),
      stateDir,
      key,
      fetch: async () => Response.json(connection),
    })
    try {
      await unlink(join(stateDir, 'lock'))
      await expect(async () =>
        replica.fs.writeAtomic('example.md', new Uint8Array(), 1000)
      ).rejects.toThrow(/claim/)
    } finally {
      replica.close()
    }
  } finally {
    await rm(root, { recursive: true, force: true })
  }
})

it('inspects recovery evidence in the external ledger before requesting or writing', async () => {
  const root = await mkdtemp(join(tmpdir(), 'abele-state-safety-'))
  const options = { dir: join(root, 'vault'), stateDir: join(root, 'state'), key }
  try {
    const replica = await openNodeReplica({
      ...options,
      fetch: async () => Response.json(connection),
    })
    try {
      replica.state.setMeta('deferred-changes', JSON.stringify({ staged: [{}] }))
    } finally {
      replica.close()
    }
    const fetch = vi.fn(async () => {
      throw new Error('unexpected request')
    })
    await expect(openNodeReplica({ ...options, fetch })).rejects.toThrow(/malformed deferred queue/)
    expect(fetch).not.toHaveBeenCalled()
  } finally {
    await rm(root, { recursive: true, force: true })
  }
})

it('opens a configured replica and builds an engine without CLI context', async () => {
  const dir = await mkdtemp(join(tmpdir(), 'abele-replica-'))
  const config = {
    serverUrl: 'http://localhost:8787',
    deviceToken: encodeAccessToken({
      v: 1,
      address: 'http://localhost:8787',
      key: 'a'.repeat(43),
      scope: { kind: 'folder', id: 'root', path: '/' },
    }),
    vaultId: 'v1',
    deviceId: 'd1',
    deviceName: 'test',
    selective: selectiveDefaults(),
  }
  try {
    writeConfig(dir, config)
    const replica = openNodeReplica({
      dir,
      config,
      fetch: async () => {
        throw new Error('unexpected request')
      },
    })
    try {
      expect(replica.cfg).toEqual(config)
      expect(replica.buildEngine({ fallbackMs: 300_000, log() {} })).toBeInstanceOf(SyncEngine)
      expect(replica.filter.excluded('.git/config', 0)).toBe(true)
      expect(replica.filter.excluded('notes/example.md', 0)).toBe(false)
      await expect(replica.fs.writeAtomic('example.md', new Uint8Array(), 0)).rejects.toThrow(
        /owned vault lock/
      )
    } finally {
      replica.close()
    }
  } finally {
    await rm(dir, { recursive: true, force: true })
  }
})

it('opens from a key, recovers before writes, and releases its owned lock on close', async () => {
  const dir = await mkdtemp(join(tmpdir(), 'abele-key-replica-'))
  const transport = vi.fn(async () => Response.json(connection))
  try {
    const replica = await openNodeReplica({ dir, key, fetch: transport })
    try {
      expect(transport).toHaveBeenCalledTimes(1)
      expect(readConfig(dir)?.deviceToken).toBe(key)
      const path = 'example.md'
      const body = new TextEncoder().encode('example')
      await replica.fs.writeAtomic(path, body, 1000)
      await replica.state.put({
        ...(await replica.fs.stat(path))!,
        wirePath: path,
        fileId: 'example',
        versionId: 'v1',
        sha: await sha256(body),
      })
      expect(await readFile(join(dir, 'example.md'), 'utf8')).toBe('example')
      await expect(acquireLock(dir)).rejects.toThrow(/another abele-sync/)
    } finally {
      replica.close()
    }
    const lock = await acquireLock(dir)
    lock()
    replica.close()
    const read = vi.spyOn(NodeFileSystem.prototype, 'read')
    const openRead = vi.spyOn(NodeFileSystem.prototype, 'openRead')
    try {
      const reopened = await openNodeReplica({
        dir,
        key,
        fetch: async () => {
          throw new Error('unexpected request')
        },
      })
      try {
        expect(await reopened.state.byFileId('example')).toMatchObject({ path: 'example.md' })
        expect(read.mock.calls.map(([path]) => path)).not.toContain('example.md')
        expect(openRead.mock.calls.map(([path]) => path)).not.toContain('example.md')
      } finally {
        reopened.close()
      }
    } finally {
      read.mockRestore()
      openRead.mockRestore()
    }
  } finally {
    await rm(dir, { recursive: true, force: true })
  }
})

it('releases its lock after failed initialization and preserves a foreign ledger', async () => {
  const dir = await mkdtemp(join(tmpdir(), 'abele-key-foreign-'))
  try {
    const state = SqliteStateStore.open(stateDbFile(dir))
    state.setMeta('token-connection', 'foreign')
    await state.setCursor(41)
    state.close()
    await expect(
      openNodeReplica({ dir, key, fetch: async () => Response.json(connection) })
    ).rejects.toThrow(/another connection ledger/)
    expect(readConfig(dir)).toBeNull()
    const lock = await acquireLock(dir)
    lock()
    const after = SqliteStateStore.open(stateDbFile(dir))
    try {
      expect(await after.getCursor()).toBe(41)
    } finally {
      after.close()
    }
  } finally {
    await rm(dir, { recursive: true, force: true })
  }
})

it('validates supplied configuration before persisting it', async () => {
  const dir = await mkdtemp(join(tmpdir(), 'abele-invalid-config-'))
  try {
    const lock = await acquireLock(dir)
    try {
      expect(() =>
        openNodeReplica({
          dir,
          held: lock.held,
          config: {
            serverUrl: 'http://localhost:9999',
            deviceToken: key,
            vaultId: 'v1',
            deviceId: 'd1',
            deviceName: 'test',
            selective: selectiveDefaults(),
          },
        })
      ).toThrow(/stored token address mismatch/)
      expect(readConfig(dir)).toBeNull()
    } finally {
      lock()
    }
  } finally {
    await rm(dir, { recursive: true, force: true })
  }
})
