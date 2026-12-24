import { AbeleError } from '@abele/sync-protocol'
import { expect, it, vi } from 'vitest'
import { downloadSource } from '../../src/downloadSource.js'
import { Http } from '../../src/http.js'
import {
  downloadToStage,
  fingerprintSource,
  MAX_CHUNK_BYTES,
  TransferBudget,
} from '../../src/streaming.js'

it('downloads many bounded chunks through one suffix request from the durable offset', async () => {
  const size = 4 * MAX_CHUNK_BYTES + 17
  const requests: string[] = []
  const http = new Http({
    baseUrl: 'https://test',
    token: '',
    fetch: async (_url, init) => {
      const range = new Headers(init?.headers).get('range')!
      requests.push(range)
      const start = Number(range.slice(6).split('-')[0])
      return new Response(
        new ReadableStream({
          pull(controller) {
            if (position === size) {
              controller.close()
              return
            }
            const length = Math.min(16384, size - position)
            controller.enqueue(new Uint8Array(length).fill(7))
            position += length
          },
          start() {
            position = start
          },
        }),
        { status: 206, headers: { 'content-range': `bytes ${start}-${size - 1}/${size}` } }
      )
    },
  })
  let position = 0
  const source = http.openDownload('/content', { size, sha: '' })
  let received = 0
  for (let offset = MAX_CHUNK_BYTES; offset < size;) {
    const length = Math.min(MAX_CHUNK_BYTES, size - offset)
    const bytes = await source.read(offset, length)
    expect(bytes.length).toBe(length)
    expect(bytes.buffer.byteLength).toBeLessThanOrEqual(MAX_CHUNK_BYTES)
    expect(bytes.every((value) => value === 7)).toBe(true)
    received += length
    offset += length
  }
  await source.assertUnchanged()
  await source.close()
  expect(received).toBe(size - MAX_CHUNK_BYTES)
  expect(requests).toEqual([`bytes=${MAX_CHUNK_BYTES}-${size - 1}`])
})

it('reconnects a broken response at the uncommitted chunk, not at its partial bytes', async () => {
  const ranges: string[] = []
  const http = new Http({
    baseUrl: 'https://test',
    token: '',
    fetch: async (_url, init) => {
      const range = new Headers(init?.headers).get('range')!
      ranges.push(range)
      if (ranges.length === 1) {
        let calls = 0
        return new Response(
          new ReadableStream({
            pull(controller) {
              if (calls++ === 0) controller.enqueue(new Uint8Array([1, 2, 3]))
              else controller.error(new Error('connection lost'))
            },
          }),
          { status: 206, headers: { 'content-range': 'bytes 0-5/6' } }
        )
      }
      return new Response(new Uint8Array([3, 4, 5, 6]), {
        status: 206,
        headers: { 'content-range': 'bytes 2-5/6' },
      })
    },
  })
  const source = http.openDownload('/content', { size: 6, sha: '' })
  expect(await source.read(0, 2)).toEqual(new Uint8Array([1, 2]))
  expect(await source.read(2, 2)).toEqual(new Uint8Array([3, 4]))
  expect(await source.read(4, 2)).toEqual(new Uint8Array([5, 6]))
  await source.close()
  expect(ranges).toEqual(['bytes=0-5', 'bytes=2-5'])
})

it('cancels an idle response on pause, before another chunk is requested', async () => {
  let cancelled = false
  const controller = new AbortController()
  const http = new Http({
    baseUrl: 'https://test',
    token: '',
    fetch: async () =>
      new Response(
        new ReadableStream({
          start(stream) {
            stream.enqueue(new Uint8Array([1, 2]))
          },
          cancel() {
            cancelled = true
          },
        }),
        { status: 206, headers: { 'content-range': 'bytes 0-3/4' } }
      ),
  })
  const source = http.openDownload('/content', { size: 4, sha: '' }, { signal: controller.signal })
  await source.read(0, 2)
  controller.abort()
  await source.close()
  expect(cancelled).toBe(true)
  await expect(source.read(2, 2)).rejects.toThrow()
})

it.each(['ignored', 'truncated', 'oversized', 'wrong-range'])(
  'refuses %s streamed content',
  async (kind) => {
    const http = new Http({
      baseUrl: 'https://test',
      token: '',
      fetch: async () =>
        new Response(new Uint8Array(kind === 'truncated' ? 2 : kind === 'oversized' ? 4 : 3), {
          status: kind === 'ignored' ? 200 : 206,
          headers: { 'content-range': kind === 'wrong-range' ? 'bytes 1-3/3' : 'bytes 0-2/3' },
        }),
    })
    await expect(
      fingerprintSource(http.openDownload('/content', { size: 3, sha: '' }), 2)
    ).rejects.toThrow()
  }
)

it('resumes after interruption from the last appended chunk and seals only complete bytes', async () => {
  const ranges: string[] = [],
    durable: number[] = []
  const controller = new AbortController()
  const http = new Http({
    baseUrl: 'https://test',
    token: '',
    fetch: async (_url, init) => {
      const range = new Headers(init?.headers).get('range')!
      ranges.push(range)
      const start = Number(range.slice(6).split('-')[0])
      return new Response(new Uint8Array([1, 2, 3, 4, 5, 6]).slice(start), {
        status: 206,
        headers: { 'content-range': `bytes ${start}-5/6` },
      })
    },
  })
  let sealed = 0,
    committed = 0
  const expected = { size: 6, sha: 'checked-at-seal' }
  const stage = {
    id: 'durable-stage',
    get offset() {
      return durable.length
    },
    async append(offset: number, bytes: Uint8Array) {
      expect(offset).toBe(durable.length)
      durable.push(...bytes)
      if (durable.length === 2) controller.abort(new Error('pause'))
    },
    async seal(identity: typeof expected) {
      expect(identity).toEqual(expected)
      expect(durable).toEqual([1, 2, 3, 4, 5, 6])
      sealed++
    },
    async commit() {
      committed++
    },
    async discard() {},
  }
  await expect(
    downloadToStage(
      http.openDownload('/content', expected),
      stage,
      expected,
      new TransferBudget({ maxChunkBytes: 2 }),
      controller.signal
    )
  ).rejects.toThrow('pause')
  expect(durable).toEqual([1, 2])
  expect(sealed).toBe(0)
  expect(committed).toBe(0)
  await downloadToStage(
    http.openDownload('/content', expected),
    stage,
    expected,
    new TransferBudget({ maxChunkBytes: 2 })
  )
  expect(ranges).toEqual(['bytes=0-5', 'bytes=2-5'])
  expect(sealed).toBe(1)
  expect(committed).toBe(1)
})

it('does not charge durability waits against the network inactivity deadline', async () => {
  vi.useFakeTimers()
  try {
    const http = new Http({
      baseUrl: 'https://test',
      token: '',
      transferStallMs: 10,
      fetch: async () =>
        new Response(new Uint8Array([1, 2, 3, 4]), {
          status: 206,
          headers: { 'content-range': 'bytes 0-3/4' },
        }),
    })
    const source = http.openDownload('/content', { size: 4, sha: '' })
    expect(await source.read(0, 2)).toEqual(new Uint8Array([1, 2]))
    await vi.advanceTimersByTimeAsync(100)
    expect(await source.read(2, 2)).toEqual(new Uint8Array([3, 4]))
    await source.close()
    expect(vi.getTimerCount()).toBe(0)
  } finally {
    vi.useRealTimers()
  }
})

it('cancels stalled bodies and bounds reconnect attempts', async () => {
  vi.useFakeTimers()
  let requests = 0,
    cancelled = 0
  try {
    const http = new Http({
      baseUrl: 'https://test',
      token: '',
      transferStallMs: 10,
      fetch: async () => {
        requests++
        return new Response(
          new ReadableStream({
            cancel() {
              cancelled++
            },
          }),
          {
            status: 206,
            headers: { 'content-range': 'bytes 0-0/1' },
          }
        )
      },
    })
    const source = http.openDownload('/content', { size: 1, sha: '' })
    const failure = expect(source.read(0, 1)).rejects.toMatchObject({ code: 'offline' })
    await vi.runAllTimersAsync()
    await failure
    await source.close()
    expect(requests).toBe(3)
    expect(cancelled).toBe(3)
    expect(vi.getTimerCount()).toBe(0)
  } finally {
    vi.useRealTimers()
  }
})

it('reports what the server answered instead of a broken connection', async () => {
  let asked = 0
  const refused = downloadSource(3, async () => {
    asked++
    throw new AbeleError('not_found', 'no version in this scope')
  })
  await expect(refused.read(0, 3)).rejects.toMatchObject({ code: 'not_found' })
  expect(asked).toBe(1)
  await refused.close()
  const busy = downloadSource(3, async () => {
    asked++
    throw new AbeleError('rate_limited', 'later')
  })
  await expect(busy.read(0, 3)).rejects.toMatchObject({ code: 'offline' })
  expect(asked).toBe(4)
  await busy.close()
})
