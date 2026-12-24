import { expect, it, vi } from 'vitest'
import { MemoryFileSystem } from '../../src/fs.js'
import { sha256 } from '../../src/hash.js'
import { MemoryStateStore } from '../../src/state.js'
import { scan } from '../../src/scanner.js'
import { ScopeMarks } from '../../src/scope.js'
import { selectiveDefaults } from '../../src/selective.js'
import { reconciliationScan } from '../../src/reconciliation.js'
import { ScanWork } from '../../src/scanWork.js'
import { refreshLocalPaths } from '../../src/localPaths.js'
import { SyncEngine } from '../../src/engine.js'
import type { EngineClient } from '../../src/engineClient.js'
import { shaIndex } from '../../src/apply.js'
import { recoverPullEvictions } from '../../src/pullEvictions.js'
import { recoverRemovals } from '../../src/removalRetention.js'
import { reconcileGeneration } from '../../src/restoreGeneration.js'
import { scanSnapshot } from '../../src/scanSnapshot.js'
import { V2EngineClient } from '../../src/v2Client.js'
import { encodeAccessToken } from '@abele/sync-protocol'
const filter = { excluded: () => false }
const scope = { selective: selectiveDefaults(), scriptsFolder: 'Scripts' }
it('yields on the time budget even before 256 paths', async () => {
  const now = vi.spyOn(performance, 'now')
  now.mockReturnValue(0)
  const yieldTask = vi.fn(async () => {})
  const work = new ScanWork({ yieldTask })
  try {
    now.mockReturnValue(9)
    await work.step()
    expect(yieldTask).toHaveBeenCalledTimes(1)
  } finally {
    now.mockRestore()
  }
})

it('drains an issued scheduler task before reporting cancellation', async () => {
  const controller = new AbortController()
  let release!: () => void, entered!: () => void
  const started = new Promise<void>((resolve) => {
    entered = resolve
  })
  const gate = new Promise<void>((resolve) => {
    release = resolve
  })
  const work = new ScanWork({
    signal: controller.signal,
    yieldTask: async () => {
      entered()
      await gate
    },
  })
  let finished = false
  const run = (async () => {
    for (let n = 0; n < 256; n++) await work.step()
  })()
  const outcome = run.finally(() => {
    finished = true
  })
  const rejected = expect(outcome).rejects.toThrow('sync stopped')
  await started
  controller.abort()
  await Promise.resolve()
  expect(finished).toBe(false)
  release()
  await rejected
})
/** What a sync reads of an unchanged vault: a few files of the rolling content check. */
const SWEPT = 16
const CONTENT = new Uint8Array([1])
function expectSwept(fs: MemoryFileSystem) {
  const paths = vi.mocked(fs.read).mock.calls.map(([path]) => path)
  expect(paths).toHaveLength(SWEPT)
  expect(new Set(paths).size).toBe(SWEPT)
}
async function fixture(count: number) {
  const sha = await sha256(CONTENT)
  const fs = new MemoryFileSystem(),
    state = new MemoryStateStore()
  for (let n = 0; n < count; n++) {
    const path = `folder/file${n}.bin`
    await fs.writeAtomic(path, CONTENT, 1)
    await state.put({
      path,
      wirePath: path,
      fileId: path,
      versionId: 'v1',
      sha,
      size: 1,
      mtime: 1,
    })
  }
  await state.setMeta('marked-scope', JSON.stringify(scope))
  fs.read = vi.fn(fs.read.bind(fs))
  const fingerprint = vi.fn(async (path: string) => ({
    ...(await fs.stat(path))!,
    sha,
    generation: 'cached',
  }))
  Object.assign(fs, { fingerprint })
  return { fs, state, fingerprint }
}

it('33k baseline refresh yields a host task inside the cached state iterator', async () => {
  const { fs, state } = await fixture(33000)
  const all = state.all.bind(state)
  let checkpoint = false
  let last = performance.now(),
    longest = 0
  const heartbeat = setInterval(() => {
    const now = performance.now()
    longest = Math.max(longest, now - last)
    last = now
  }, 0)
  state.all = async function* () {
    const timer = setTimeout(() => {
      checkpoint = true
    }, 0)
    try {
      yield* all()
    } finally {
      clearTimeout(timer)
    }
  }
  try {
    await refreshLocalPaths(fs, state)
  } finally {
    clearInterval(heartbeat)
  }
  longest = Math.max(longest, performance.now() - last)
  console.info({ paths: 33000, phase: 'refreshLocalPaths', longest })
  expect(checkpoint).toBe(true)
  expect(longest).toBeLessThan(35)
  expect(fs.read).not.toHaveBeenCalled()
})

it('batches pending-write checks in a 33k unchanged async host', async () => {
  const { fs, state } = await fixture(33000)
  const single = vi.spyOn(state, 'getMeta')
  const keys = vi.fn(async (names: readonly string[]) => {
    await Promise.resolve()
    return new Map(names.map((name) => [name, null]))
  })
  Object.assign(state, { getMetaMany: keys })
  const before = performance.now()
  await refreshLocalPaths(fs, state)
  console.info({
    phase: 'refreshLocalPaths',
    paths: 33000,
    ms: performance.now() - before,
    singleReads: single.mock.calls.filter(([name]) => name.startsWith('pull-write:')).length,
    batches: keys.mock.calls.length,
  })
  expect(single.mock.calls.filter(([name]) => name.startsWith('pull-write:'))).toHaveLength(0)
  expect(keys.mock.calls.length).toBeLessThanOrEqual(130)
  expect(keys.mock.calls.flatMap(([names]) => names)).toHaveLength(33000)
})

it.each(['pending', 'blocked', 'unchanged'] as const)(
  'baseline %s early continuation observes host cancellation',
  async (kind) => {
    const { fs, state } = await fixture(1024)
    const controller = new AbortController()
    let active = false
    const all = state.all.bind(state)
    state.all = async function* () {
      active = true
      try {
        yield* all()
      } finally {
        active = false
      }
    }
    if (kind === 'pending') {
      const get = state.getMeta.bind(state)
      state.getMeta = async (key) => (key.startsWith('pull-write:') ? 'pending' : get(key))
    }
    const { LocalPaths } = await import('../../src/localPaths.js')
    const blocked = vi.spyOn(LocalPaths.prototype, 'blocked')
    if (kind === 'blocked') blocked.mockReturnValue(true)
    const put = vi.spyOn(state, 'put')
    try {
      await expect(
        refreshLocalPaths(fs, state, {
          signal: controller.signal,
          yieldTask: async () => {
            await new Promise<void>((resolve) => setTimeout(resolve, 0))
            if (active) controller.abort()
          },
        })
      ).rejects.toThrow('sync stopped')
      expect(put).not.toHaveBeenCalled()
    } finally {
      blocked.mockRestore()
    }
  }
)

it.each([
  'sha index',
  'eviction fallback',
  'retention fallback',
  'generation',
  'v2 prepare',
] as const)('33k %s startup pass yields inside cached iteration', async (phase) => {
  const { fs, state } = await fixture(33000)
  const all = state.all.bind(state)
  let checkpoint = false
  state.all = async function* () {
    const timer = setTimeout(() => {
      checkpoint = true
    }, 0)
    try {
      yield* all()
    } finally {
      clearTimeout(timer)
    }
  }
  if (phase === 'sha index') await shaIndex(state)
  else if (phase === 'generation') await reconcileGeneration(state, 'fresh')
  else if (phase === 'v2 prepare') {
    const scope = { kind: 'folder' as const, id: 'folder', path: 'folder' }
    const client = new V2EngineClient(
      encodeAccessToken({ v: 1, address: 'https://example.test', key: 'k'.repeat(43), scope }),
      {
        fetch: async () =>
          Response.json({
            protocol: 2,
            token_id: 'token',
            space_id: 'space',
            scope,
            status: 'active',
            limits: { max_file_bytes: 10000, quota_bytes: null },
          }),
      }
    )
    await client.prepare(fs, state, () => false, undefined, true)
  } else {
    Object.defineProperty(state, 'metadataKeys', { value: undefined })
    if (phase === 'eviction fallback') await recoverPullEvictions(fs, state)
    else await recoverRemovals(fs, state)
  }
  expect(checkpoint).toBe(true)
})

it('33k snapshot materialization yields inside the underlying inventory', async () => {
  const { fs } = await fixture(33000)
  const list = fs.list.bind(fs)
  let checkpoint = false
  fs.list = async function* () {
    const timer = setTimeout(() => {
      checkpoint = true
    }, 0)
    try {
      yield* list()
    } finally {
      clearTimeout(timer)
    }
  }
  for await (const _ of scanSnapshot(fs, () => undefined).fs.list()) {
    /* consume */
  }
  expect(checkpoint).toBe(true)
})

it('33k full cached startup gives every baseline pass a task checkpoint', async () => {
  const { fs, state } = await fixture(33000)
  await state.setCursor(1)
  const all = state.all.bind(state)
  const passes: Array<{ count: number; checkpoint: boolean; caller: string | undefined }> = []
  state.all = async function* () {
    const pass = { count: 0, checkpoint: false, caller: new Error().stack?.split('\n')[2] }
    const timer = setTimeout(() => {
      pass.checkpoint = true
    }, 0)
    try {
      for await (const entry of all()) {
        pass.count++
        yield entry
      }
    } finally {
      clearTimeout(timer)
      passes.push(pass)
    }
  }
  const engine = new SyncEngine({
    fs,
    state,
    selective: scope.selective,
    client: {
      state: async () => ({ head_seq: 1, settings: { max_file_bytes: 10000, quota_bytes: null } }),
      changes: async () => ({ items: [], next_since: 1, head_seq: 1 }),
    } as unknown as EngineClient,
  })
  try {
    await engine.sync()
    expect(passes.filter((p) => p.count >= 256 && !p.checkpoint)).toEqual([])
    expectSwept(fs)
  } finally {
    await engine.stop()
  }
})

it('counts async host reads and row passes in a 33k unchanged cycle', async () => {
  const { fs, state } = await fixture(33000)
  await state.setCursor(1)
  const originalAll = state.all.bind(state)
  const passes: number[] = []
  state.all = async function* () {
    let rows = 0
    try {
      for await (const entry of originalAll()) {
        rows++
        yield entry
      }
    } finally {
      passes.push(rows)
    }
  }
  const single = vi.spyOn(state, 'getMeta')
  const batch = vi.fn(async (keys: readonly string[]) => {
    await Promise.resolve()
    return new Map(keys.map((key) => [key, null]))
  })
  Object.assign(state, { getMetaMany: batch })
  const includes = vi.fn(() => true)
  const engine = new SyncEngine({
    fs,
    state,
    selective: scope.selective,
    client: {
      includes,
      state: async () => ({ head_seq: 1, settings: { max_file_bytes: 10000, quota_bytes: null } }),
      changes: async () => ({ items: [], next_since: 1, head_seq: 1 }),
    } as unknown as EngineClient,
  })
  const started = performance.now()
  try {
    const report = await engine.sync()
    console.info({
      phase: 'unchanged-cycle',
      paths: 33000,
      ms: performance.now() - started,
      passes,
      totalRows: passes.reduce((sum, rows) => sum + rows, 0),
      singlePullWrites: single.mock.calls.filter(([key]) => key.startsWith('pull-write:')).length,
      batches: batch.mock.calls.length,
      scopeDecisions: includes.mock.calls.length,
    })
    expect(report).toBeDefined()
    expect(single.mock.calls.filter(([key]) => key.startsWith('pull-write:'))).toHaveLength(0)
    expect(batch.mock.calls.length).toBeLessThanOrEqual(130)
    expect(includes.mock.calls.length).toBeLessThanOrEqual(33100)
    expect(passes.filter((rows) => rows === 33000)).toHaveLength(7)
    expectSwept(fs)
  } finally {
    await engine.stop()
  }
})

it('rechecks scoped paths when the next cycle changes the host scope', async () => {
  const { fs, state } = await fixture(1)
  await state.setCursor(1)
  let included = true
  const includes = vi.fn(() => included)
  const engine = new SyncEngine({
    fs,
    state,
    selective: scope.selective,
    client: {
      includes,
      state: async () => ({ head_seq: 1, settings: { max_file_bytes: 10000, quota_bytes: null } }),
      changes: async () => ({ items: [], next_since: 1, head_seq: 1 }),
    } as unknown as EngineClient,
  })
  try {
    await engine.sync()
    const first = includes.mock.calls.length
    included = false
    await engine.sync()
    expect(includes.mock.calls.length).toBeGreaterThan(first)
    expect(JSON.parse((await state.getMeta('out-of-scope-files')) ?? '[]')).toContain(
      'folder/file0.bin'
    )
  } finally {
    await engine.stop()
  }
})

it.each([0, 300])(
  '33k cached startup bounds calibrated CPU work without clamped timer checkpoints (host delay %i)',
  async (hostDelay) => {
    const { fs, state } = await fixture(33000)
    await state.setCursor(1)
    const timer = globalThis.setTimeout
    // CPU excludes time descheduled by the runner or waiting on host ports.
    // Calibrate a linear pass over this same inventory in this process. The
    // ceiling still rejects seconds of SDK work even on a slow machine.
    const calibrationStart = process.cpuUsage()
    await refreshLocalPaths(fs, state)
    const calibration = process.cpuUsage(calibrationStart)
    const calibrationMs = (calibration.user + calibration.system) / 1000
    const cpuBudget = Math.min(1000, Math.max(250, calibrationMs * 12))
    const all = state.all.bind(state)
    let delayed = false
    state.all = async function* () {
      if (!delayed) {
        delayed = true
        await new Promise<void>((resolve) => timer(resolve, hostDelay))
      }
      yield* all()
    }
    const timers = vi
      .spyOn(globalThis, 'setTimeout')
      .mockImplementation(((callback: () => void, delay?: number) =>
        timer(callback, Math.max(delay ?? 0, 4))) as typeof setTimeout)
    let first = Infinity
    let firstCpu = Infinity
    const started = performance.now()
    const cpuStarted = process.cpuUsage()
    const engine = new SyncEngine({
      fs,
      state,
      selective: scope.selective,
      client: {
        state: async () => {
          first = performance.now() - started
          const cpu = process.cpuUsage(cpuStarted)
          firstCpu = (cpu.user + cpu.system) / 1000
          throw new Error('first request')
        },
      } as unknown as EngineClient,
    })
    try {
      await expect(engine.sync()).rejects.toThrow('first request')
      console.info({
        paths: 33000,
        firstRequestMs: first,
        firstCpu,
        calibrationMs,
        cpuBudget,
        timeoutYields: timers.mock.calls.length,
      })
      expect(firstCpu).toBeLessThan(cpuBudget)
      // Replacing posted messages with a clamped timer per checkpoint adds
      // seconds despite little CPU use. Bound those separately from CPU work.
      expect(timers.mock.calls.length).toBeLessThanOrEqual(4)
      expect(fs.read).not.toHaveBeenCalled()
    } finally {
      await engine.stop()
      timers.mockRestore()
    }
  }
)

it('yields a real host task after at most 256 cached paths and checks cancellation', async () => {
  const controller = new AbortController()
  let tasks = 0
  const work = new ScanWork({
    signal: controller.signal,
    yieldTask: async () => {
      await new Promise<void>((resolve) => setTimeout(resolve, 0))
      tasks++
      controller.abort()
    },
  })
  await expect(
    (async () => {
      for (let n = 0; n < 256; n++) await work.step()
    })()
  ).rejects.toThrow('sync stopped')
  expect(tasks).toBe(1)
})

it.each(['scope', 'scan', 'reconciliation'] as const)(
  'cached %s inventory uses the host scheduler and stops before writes',
  async (phase) => {
    const { fs, state } = await fixture(1024)
    const controller = new AbortController()
    const write = vi.spyOn(state, 'setMeta')
    const yieldTask = vi.fn(async () => {
      controller.abort()
    })
    const opts = { signal: controller.signal, yieldTask }
    const run = () =>
      phase === 'scope'
        ? new ScopeMarks(state).record(fs, scope, filter, opts)
        : phase === 'scan'
          ? scan(fs, state, filter, opts)
          : reconciliationScan(
              fs,
              state,
              filter,
              1,
              undefined,
              undefined,
              true,
              undefined,
              controller.signal,
              undefined,
              undefined,
              yieldTask
            )
    await expect(run()).rejects.toThrow('sync stopped')
    expect(yieldTask).toHaveBeenCalledTimes(1)
    expect(write).not.toHaveBeenCalled()
    expect(fs.read).not.toHaveBeenCalled()
  }
)

it('33k unchanged entries yield with calibrated CPU gaps, read only the swept files and send nothing', async () => {
  const { fs, state, fingerprint } = await fixture(33000)
  const calibrationStart = process.cpuUsage()
  await refreshLocalPaths(fs, state)
  const calibration = process.cpuUsage(calibrationStart)
  const cpuBudget = Math.min(
    500,
    Math.max(50, ((calibration.user + calibration.system) / 1000) * 8)
  )
  let phase = 'record',
    slowest = ''
  let last = performance.now(),
    longest = 0,
    ticks = 0
  let lastCpu = process.cpuUsage(),
    longestCpu = 0
  const timer = setInterval(() => {
    const now = performance.now()
    if (now - last > longest) slowest = phase
    longest = Math.max(longest, now - last)
    last = now
    ticks++
    const cpu = process.cpuUsage(lastCpu)
    longestCpu = Math.max(longestCpu, (cpu.user + cpu.system) / 1000)
    lastCpu = process.cpuUsage()
  }, 0)
  try {
    const marks = new ScopeMarks(state)
    await marks.record(fs, scope, filter)
    phase = 'review'
    await marks.review(fs, filter)
    phase = 'reconciliation'
    const inspected = await reconciliationScan(fs, state, filter, 1)
    expect(inspected.found.ops).toEqual([])
    // The check is by the bytes: the host's index is no proof of them.
    expectSwept(fs)
    expect(fingerprint).not.toHaveBeenCalled()
    vi.mocked(fs.read).mockClear()
    phase = 'scan'
    const result = await scan(fs, state, filter)
    expect(result.ops).toEqual([])
    expect(result.hashes.size).toBe(33000)
  } finally {
    clearInterval(timer)
  }
  longest = Math.max(longest, performance.now() - last)
  const cpu = process.cpuUsage(lastCpu)
  longestCpu = Math.max(longestCpu, (cpu.user + cpu.system) / 1000)
  console.info({ paths: 33000, ticks, longest, longestCpu, cpuBudget, slowest })
  expect(fs.read).not.toHaveBeenCalled()
  expect(ticks).toBeGreaterThan(0)
  expect(longestCpu).toBeLessThan(cpuBudget)
}, 20000)
