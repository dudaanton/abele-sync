import { expect, it } from 'vitest'
import {
  MemoryFileSystem,
  MemoryStateStore,
  pathAdmission,
  type FileSystem,
  type EngineClient,
} from '@abele/sync-core'
import { SettlingFileSystem } from '../../src/growing.js'
import { fileErrors } from '../../../core/src/fileRetry.js'
import { guarded, stoppableFileEffects, stoppableListings } from '../../../core/src/guard.js'
import { scanSnapshot } from '../../../core/src/scanSnapshot.js'
import { CodeDraft } from '../../src/codeDraft.js'

type Optional = {
  [K in keyof FileSystem]-?: {} extends Pick<FileSystem, K> ? K : never
}[keyof FileSystem]
const ports = {
  [pathAdmission]: 'function',
  listStages: 'function',
  trustedIndexIdentities: 'value',
  conditionalOwnership: 'value',
  conditionalCapture: 'value',
  fileIdentity: 'function',
  pathKey: 'function',
  conditionalFile: 'function',
  installedFile: 'function',
  privateArtifactMissing: 'function',
  verifiedInstallation: 'function',
  fingerprintAfterAcceptance: 'function',
  boundedReadAvailable: 'function',
  discardInstallation: 'function',
  recoverConditionalFiles: 'function',
  listRecoveryFiles: 'function',
  listDirectories: 'function',
  listChildren: 'function',
  trustedPathCandidates: 'value',
  mkdir: 'function',
  moveDirectory: 'function',
  removeDirectory: 'function',
  watch: 'function',
  openRead: 'function',
  fingerprint: 'function',
  beginAtomicWrite: 'function',
  reopenStage: 'function',
  discardStage: 'function',
} satisfies Record<Optional, 'function' | 'value'>
const wrappers = {
  settling: (fs: FileSystem) =>
    new SettlingFileSystem(Object.assign(fs, { sizeStable: async () => true })),
  errors: fileErrors,
  effects: (fs: FileSystem) => stoppableFileEffects(fs, () => undefined),
  listings: (fs: FileSystem) => stoppableListings(fs, () => undefined),
  claim: (fs: FileSystem) =>
    guarded({ fs, state: new MemoryStateStore(), client: {} as EngineClient }, () => true).fs,
  snapshot: (fs: FileSystem) => scanSnapshot(fs, () => undefined).fs,
}
for (const [name, wrap] of Object.entries(wrappers)) {
  it(`forwards every optional filesystem port with receiver and arguments (${name})`, async () => {
    const host = {} as FileSystem,
      calls: PropertyKey[] = [],
      marker = { marker: true }
    const keys = Reflect.ownKeys(ports)
    for (const key of keys) {
      const kind = Reflect.get(ports, key)
      const value =
        kind === 'value'
          ? marker
          : function (this: unknown, ...args: unknown[]) {
              expect(this).toBe(host)
              expect(args).toEqual(
                key === 'listStages' || key === 'listRecoveryFiles' || key === 'listDirectories'
                  ? []
                  : key === 'watch'
                    ? ['path']
                    : ['path', marker]
              )
              calls.push(key)
              if (['listStages', 'listRecoveryFiles', 'listDirectories'].includes(String(key)))
                return (async function* () {
                  yield marker
                })()
              if (key === 'openRead')
                return Promise.resolve({
                  size: 0,
                  read: async () => new Uint8Array(),
                  close: async () => {},
                  assertUnchanged: async () => {},
                })
              if (key === 'beginAtomicWrite' || key === 'reopenStage') return Promise.resolve({})
              return undefined
            }
      Object.defineProperty(host, key, { value, configurable: true })
    }
    const fs = wrap(host)
    for (const key of keys) {
      const value = Reflect.get(fs, key)
      if (Reflect.get(ports, key) === 'value') expect(value, String(key)).toBe(marker)
      else {
        expect(value, String(key)).toBeTypeOf('function')
        const result = ['listStages', 'listRecoveryFiles', 'listDirectories'].includes(String(key))
          ? value()
          : key === 'watch'
            ? value('path')
            : value('path', marker)
        if (result?.[Symbol.asyncIterator])
          for await (const _ of result) {
            /* drain guard */
          }
        else await result
      }
    }
    expect(calls.length).toBe(keys.filter((key) => Reflect.get(ports, key) === 'function').length)
    const absent = wrap({} as FileSystem)
    for (const key of keys) expect(Reflect.get(absent, key), String(key)).toBeUndefined()
  })
}

it('keeps speculative CodeDraft ports inside its recorded view instead of forwarding real-vault capabilities', () => {
  for (const key of Reflect.ownKeys(ports))
    expect(Reflect.get(CodeDraft.prototype, key), String(key)).toBe(
      key === 'conditionalFile' ? CodeDraft.prototype.conditionalFile : undefined
    )
})
