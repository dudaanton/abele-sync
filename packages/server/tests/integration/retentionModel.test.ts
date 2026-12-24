import type { CommitOp } from '@abele/sync-protocol'
import fc from 'fast-check'
import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import { createUploadManager } from '../../src/blobs/uploads.js'
import { loadConfig } from '../../src/config.js'
import { commit as post, create, putBlob, shaOf } from '../helpers/ops.js'
import { runRetainedEngineRetention as runRetention } from '../helpers/retainedRetention.js'
import { buildTestApp, TEST_TOKEN_PEPPER, type TestApp } from '../helpers/testApp.js'

/**
 * Retention over many sweeps. One sweep decides from what the sweeps before it left, so a rule
 * that is right for whole history can still drift: here files live through hundreds of days of
 * edits and nightly sweeps, and what is left is held against what each version was promised.
 */

const HOUR = 60 * 60 * 1000
const DAY = 24 * HOUR
const BASE = Date.parse('2026-01-01T00:00:00.000Z')

let t: TestApp
let tok: string
let vaultId: string
let clock: number

const open = async (): Promise<void> => {
  clock = BASE
  t = await buildTestApp({ now: () => new Date(clock) })
  const { accountToken } = await t.account()
  vaultId = (await t.vault(accountToken)).vaultId
  tok = (await t.device(accountToken, vaultId)).deviceToken
}

const sweep = async (): Promise<void> => {
  const now = () => new Date(clock)
  const config = loadConfig({
    ABELE_MASTER_KEY: 'ab'.repeat(32),
    ABELE_TOKEN_PEPPER: TEST_TOKEN_PEPPER,
    ABELE_BLOB_DIR: t.store.dir,
  })
  await runRetention({
    db: t.db,
    dialect: 'sqlite',
    store: t.store,
    uploads: createUploadManager({ config, db: t.db, store: t.store, now }),
    idempotencyTtlMs: DAY,
    now,
  })
}

const one = async (op: CommitOp): Promise<{ file_id: string; version_id: string }> => {
  const { results } = await post(t.app, tok, vaultId, [op])
  expect(results[0]).toMatchObject({ status: 'applied' })
  return results[0]
}

const present = async (): Promise<Set<string>> =>
  new Set((await t.db.selectFrom('versions').select('id').execute()).map((row) => row.id))

describe('across retention classes', () => {
  beforeEach(open)
  afterEach(() => t.close())

  const modify = async (fileId: string, base: string, text: string): Promise<string> => {
    await putBlob(t.app, tok, text)
    const op = { ...create('', text, clock), op: 'modify' as const }
    const { path: _none, ...content } = op
    return (await one({ ...content, file_id: fileId, base_version_id: base })).version_id
  }

  it('lets a note go when its window is over, though its file lives on as an attachment', async () => {
    await putBlob(t.app, tok, 'a note')
    const note = await one(create('n.md', 'a note'))
    clock = BASE + DAY
    const moved = await one({
      op: 'move',
      file_id: note.file_id,
      base_version_id: note.version_id,
      to_path: 'n.bin',
    })
    let head = moved.version_id
    // Every version that could date the note expires long before the note does.
    for (let day = 30; day <= 330; day += 30) {
      clock = BASE + day * DAY
      head = await modify(note.file_id, head, `attachment ${day}`)
      clock += 15 * DAY
      await sweep()
      expect(await present(), `day ${day + 15}`).toContain(note.version_id)
    }
    clock = BASE + 366 * DAY - HOUR
    await sweep()
    expect(await present()).toContain(note.version_id)
    expect(await t.store.has(shaOf('a note'))).toBe(true)

    clock = BASE + 366 * DAY + HOUR
    await sweep()
    expect(await present()).not.toContain(note.version_id)
    clock += 14 * DAY
    await sweep()
    expect(await present()).toEqual(new Set([head]))
    expect(await t.store.has(shaOf('a note'))).toBe(false)
  })
})

/** Days kept, short enough for a run to see many windows end. */
const WINDOWS = { notes: 30, attachments: 5, settings: 12 } as const
type Class = keyof typeof WINDOWS
const CLASSES = Object.keys(WINDOWS) as Class[]
const LONGEST = Math.max(...Object.values(WINDOWS)) * DAY
/** The furthest a step sets the clock back. */
const BACK = 12 * DAY

const pathOf = (file: number, kind: Class): string =>
  ({
    notes: `f${file}.md`,
    attachments: `f${file}.bin`,
    settings: `.obsidian/f${file}.json`,
  })[kind]

/** What the test itself knows of a version it wrote; nothing here is read from the server. */
interface Version {
  id: string
  kind: Class
  at: number
  op: 'create' | 'modify' | 'move' | 'delete' | 'restore'
  sha: string | null
  /** The last sweep that had a reason to leave it, or the moment it was written. */
  wanted: number
  /** A sweep found no promise left on it, so any later one may miss it. */
  released: boolean
}

/** Until when a version is promised: for its window after whatever took it from the user. */
function promisedUntil(own: Version[], index: number): number {
  const version = own[index]!
  let next = index + 1
  let latest = version.at
  if (own[next]?.op === 'delete') {
    // The trash goes on offering what is under a delete.
    latest = Math.max(latest, own[next]!.at)
    next += 1
  }
  if (next < own.length) latest = Math.max(latest, own[next]!.at)
  return latest + WINDOWS[version.kind] * DAY
}

/** The versions `from` cannot do without: a restore keeps the version it was written over. */
function withNeeds(own: Version[], from: (version: Version, index: number) => boolean): boolean[] {
  const held = own.map(from)
  for (let index = own.length - 1; index > 0; index -= 1) {
    if (held[index] && own[index]!.op === 'restore') held[index - 1] = true
  }
  return held
}

async function check(files: Version[][], gone: Set<string>): Promise<void> {
  const there = await present()
  const bytes = new Set<string>()
  const allBytes = new Set<string>()
  for (const [file, own] of files.entries()) {
    const head = own.length - 1
    const promised = withNeeds(
      own,
      (version, index) =>
        index === head ||
        (index === head - 1 && own[head]!.op === 'delete') ||
        (!version.released && clock <= promisedUntil(own, index))
    )
    const allowed = withNeeds(own, (version, index) => promised[index]! || there.has(version.id))
    for (const [index, version] of own.entries()) {
      const what = `file ${file} version ${index + 1} (${version.op}, ${version.kind}) on day ${(clock - BASE) / DAY}`
      if (promised[index] && !there.has(version.id)) throw new Error(`lost: ${what}`)
      // Kept past its promise only to date the one before it or to be read through, and then
      // for at most one window more: two of the longest, whatever else happens to the file.
      const needed = allowed[index + 1] === true && own[index + 1]!.op === 'restore'
      if (promised[index] || needed) version.wanted = Math.max(version.wanted, clock)
      else {
        version.released = true
        if (there.has(version.id) && clock > version.wanted + 2 * LONGEST + BACK) {
          throw new Error(`kept too long: ${what}`)
        }
      }
      if (version.sha === null || gone.has(version.sha)) continue
      allBytes.add(version.sha)
      if (there.has(version.id)) bytes.add(version.sha)
    }
  }
  for (const sha of allBytes) {
    expect(await t.store.has(sha), 'bytes are there exactly while a version names them').toBe(
      bytes.has(sha)
    )
    // Only a version still there can be restored, so these never come back.
    if (!bytes.has(sha)) gone.add(sha)
  }
}

async function run(steps: Step[]): Promise<void> {
  await open()
  try {
    await t.db
      .updateTable('vaults')
      .set({
        settings: JSON.stringify({
          retention: {
            notes_days: WINDOWS.notes,
            attachments_days: WINDOWS.attachments,
            settings_days: WINDOWS.settings,
          },
        }),
      })
      .where('id', '=', vaultId)
      .execute()

    const files: Version[][] = []
    const ids: string[] = []
    const gone = new Set<string>()
    for (const [index, step] of steps.entries()) {
      clock += step.hours * HOUR
      const own = files[step.file]
      const last = own?.at(-1)
      let { action } = step
      if (last === undefined) action = 'edit'
      else if (last.op === 'delete' && action !== 'restore') action = 'edit'

      const write = (
        op: Version['op'],
        id: string,
        rest: { kind: Class; sha: string | null }
      ): void => {
        const version = { id, at: clock, op, wanted: clock, released: false, ...rest }
        if (own === undefined) files[step.file] = [version]
        else own.push(version)
      }
      const file_id = ids[step.file]!

      if (action === 'edit') {
        // A create, an edit, or an offline edit that brings the file back from the trash.
        const text = `bytes ${index}`
        const sha = await putBlob(t.app, tok, text)
        if (last === undefined) {
          const made = await one(create(pathOf(step.file, step.kind), text, clock))
          ids[step.file] = made.file_id
          write('create', made.version_id, { kind: step.kind, sha })
        } else {
          const base = last.op === 'delete' ? own!.at(-2)! : last
          const size = Buffer.byteLength(text)
          const op = { op: 'modify', file_id, base_version_id: base.id, sha, size } as const
          const made = await one({ ...op, mtime: clock })
          write('modify', made.version_id, { kind: last.kind, sha })
        }
      } else if (action === 'rename' && step.kind !== last!.kind) {
        const to_path = pathOf(step.file, step.kind)
        const made = await one({ op: 'move', file_id, base_version_id: last!.id, to_path })
        write('move', made.version_id, { kind: step.kind, sha: last!.sha })
      } else if (action === 'delete') {
        const made = await one({ op: 'delete', file_id, base_version_id: last!.id })
        write('delete', made.version_id, { kind: last!.kind, sha: null })
      } else if (action === 'restore') {
        const there = await present()
        const offered = own!.filter((v) => v !== last && v.sha !== null && there.has(v.id))
        const source = offered.at(-1 - (step.pick % Math.max(1, offered.length)))
        if (source !== undefined) {
          const made = await one({ op: 'restore', file_id, version_id: source.id })
          write('restore', made.version_id, { kind: last!.kind, sha: source.sha })
        }
      }

      if (step.sweep) {
        // Past the hour a blob waits after it was last named.
        clock += 2 * HOUR
        await sweep()
        await check(
          files.filter((entry) => entry !== undefined),
          gone
        )
      }
    }
  } finally {
    await t.close()
  }
}

interface Step {
  file: number
  action: 'edit' | 'rename' | 'delete' | 'restore'
  kind: Class
  hours: number
  pick: number
  sweep: boolean
}

/**
 * Two lives a file can lead. Long runs of edits in one class are where a date can creep later
 * with every sweep; many renames under a clock that is often set back, where it can fall earlier.
 */
const LIVES = {
  edited: { rename: 2, back: 1 },
  unsettled: { rename: 30, back: 3 },
} as const

const stepOf = ({ rename, back }: { rename: number; back: number }): fc.Arbitrary<Step> =>
  fc.record({
    file: fc.nat({ max: 2 }),
    action: fc.oneof(
      { weight: 30, arbitrary: fc.constant('edit' as const) },
      { weight: rename, arbitrary: fc.constant('rename' as const) },
      { weight: 1, arbitrary: fc.constant('delete' as const) },
      { weight: 1, arbitrary: fc.constant('restore' as const) }
    ),
    kind: fc.constantFrom(...CLASSES),
    hours: fc.oneof(
      { weight: 12, arbitrary: fc.integer({ min: 0, max: 96 }) },
      { weight: back, arbitrary: fc.integer({ min: -BACK / HOUR, max: -1 }) }
    ),
    pick: fc.nat({ max: 5 }),
    sweep: fc.boolean(),
  })

// Fixed seeds, so a failure here is the same failure everywhere; another seed is another history.
const SEEDS = (process.env['RETENTION_SEEDS'] ?? '1,2').split(',').map(Number)

describe.each(['edited', 'unsettled'] as const)('over any history of files much %s', (life) => {
  it.each(SEEDS)(
    'keeps every version for its whole window and none for much longer (seed %i)',
    async (seed) => {
      const history = fc.array(stepOf(LIVES[life]), { minLength: 200, maxLength: 200 })
      await run(fc.sample(history, { seed, numRuns: 1 })[0]!)
    },
    300_000
  )
})
