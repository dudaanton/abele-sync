import { expect, it } from 'vitest'
import { encodeAccessToken } from '@abele/sync-protocol'
import { MemoryFileSystem, type FileSystem } from '../../src/fs.js'
import { MemoryStateStore } from '../../src/state.js'
import { V2EngineClient } from '../../src/v2Client.js'

it.each([
  ['10', [11]],
  ['11', []],
  [null, []],
  ['', []],
  ['-1', []],
  ['11.5', []],
  ['12', []],
  ['1e1', []],
] as const)(
  'records only the proved directory transaction range (base=%s)',
  async (base, expected) => {
    const fs: FileSystem = new MemoryFileSystem()
    const state = new MemoryStateStore()
    await state.setCursor(10)
    fs.listDirectories = async function* () {
      yield { path: 'new', identity: 'new-inode', mtime: 11 }
    }
    const scope = { kind: 'folder' as const, id: 'root', path: '/' }
    const token = encodeAccessToken({
      v: 1,
      address: 'https://local.test',
      key: 'k'.repeat(43),
      scope,
    })
    let commits = 0
    const fetch = async (input: RequestInfo | URL, init?: RequestInit): Promise<Response> => {
      const url = new URL(String(input))
      if (url.pathname === '/v2/connection')
        return Response.json({
          protocol: 2,
          token_id: 'local',
          space_id: 'space',
          scope,
          status: 'active',
          limits: { max_file_bytes: 10000000, quota_bytes: null },
        })
      if (url.pathname === '/v2/commit' && init?.method === 'POST') {
        commits++
        return Response.json(
          {
            cursor: 11,
            results: [
              {
                status: 'applied',
                file_id: 'dir',
                version_id: 'version',
                seq: 11,
                path: 'new',
                sha: null,
                size: 0,
                mtime: 11,
              },
            ],
          },
          { headers: base === null ? {} : { 'abele-commit-base': base } }
        )
      }
      throw new Error(`unexpected ${init?.method} ${url.pathname}`)
    }
    const client = new V2EngineClient(token, { fetch })
    expect([...client.locallyPublishedDirectorySeqs()]).toEqual([])
    await client.prepare(fs, state, undefined, undefined, true)
    await client.syncDirectories()
    expect(commits).toBe(1)
    expect([...client.locallyPublishedDirectorySeqs()]).toEqual(expected)
    expect([...new V2EngineClient(token, { fetch }).locallyPublishedDirectorySeqs()]).toEqual([])
  }
)
