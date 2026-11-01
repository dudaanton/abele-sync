import { expect, it } from 'vitest'
import Fastify from 'fastify'
import { createHash } from 'node:crypto'
import { AsyncLocalStorage } from 'node:async_hooks'
import { mkdir, mkdtemp, open, rm, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { performance } from 'node:perf_hooks'
import { encodeAccessToken } from '@abele/sync-protocol'
import { BlobStore } from '../packages/server/src/blobs/store.js'
import { sendBlob } from '../packages/server/src/api/blobResponse.js'
import { NodeFileSystem } from '../packages/node/src/nodeFs.js'
import { V2EngineClient } from '../packages/core/src/v2Client.js'
import { downloadToStage, TransferBudget, MAX_CHUNK_BYTES } from '../packages/core/src/streaming.js'

// Explicit benchmark only. Uses real encrypted serving and durable Node staging,
// but excludes authorization/database lookup to isolate the transfer itself.
it('measures a 256 MiB encrypted loopback pull, per durable chunk', async () => {
  const out = '.scratch/pull-ctime-studio'
  await mkdir(out, { recursive: true })
  const root = await mkdtemp(join(out, 'bigfile-'))
  const block = Buffer.alloc(MAX_CHUNK_BYTES, 73)
  const chunkCount = Number(process.env.BIGFILE_BENCH_MIB ?? 256)
  if (!Number.isSafeInteger(chunkCount) || chunkCount < 1) throw new Error('invalid benchmark size')
  const size = chunkCount * block.length
  const hash = createHash('sha256')
  for (let i = 0; i < chunkCount; i++) hash.update(block)
  const expected = { size, sha: hash.digest('hex') }
  const store = new BlobStore(join(root, 'blobs'), Buffer.alloc(32, 17))
  await store.putChunks(expected.sha, async function* () {
    for (let i = 0; i < chunkCount; i++) yield block
  })
  const authenticationMs: number[] = [],
    headersMs: number[] = [],
    hashMs: number[] = []
  const originalRange = store.openRange.bind(store)
  store.openRange = async (...args) => {
    const start = performance.now()
    try {
      return await originalRange(...args)
    } finally {
      authenticationMs.push(performance.now() - start)
    }
  }
  const server = Fastify()
  server.get('/v2/files/:id/content', (request, reply) =>
    sendBlob(reply, store, expected.sha, request.headers.range)
  )
  const address = await server.listen({ host: '127.0.0.1', port: 0 })
  const vault = join(root, 'vault')
  await mkdir(vault)
  const fs = new NodeFileSystem(vault)
  const fingerprint = fs.fingerprint.bind(fs)
  fs.fingerprint = async (...args) => {
    const start = performance.now()
    try {
      return await fingerprint(...args)
    } finally {
      hashMs.push(performance.now() - start)
    }
  }
  type Row = {
    offset: number
    readMs: number
    appendMs: number
    syncMs: number
    syncs: number
    writeMs: number
    writes: number
  }
  const rows: Row[] = []
  const context = new AsyncLocalStorage<Row>()
  const probe = await open(join(root, 'probe'), 'w')
  const prototype = Object.getPrototypeOf(probe)
  await probe.close()
  const originals = new Map<string, (...args: unknown[]) => Promise<unknown>>()
  for (const method of ['sync', 'write', 'writeFile']) {
    const original = prototype[method]
    originals.set(method, original)
    prototype[method] = async function (...args: unknown[]) {
      const row = context.getStore(),
        start = performance.now()
      try {
        return await original.apply(this, args)
      } finally {
        if (row) {
          if (method === 'sync') {
            row.syncMs += performance.now() - start
            row.syncs++
          } else {
            row.writeMs += performance.now() - start
            row.writes++
          }
        }
      }
    }
  }
  try {
    const client = new V2EngineClient(
      encodeAccessToken({
        v: 1,
        address,
        key: 'k'.repeat(43),
        scope: { kind: 'folder', id: 'root', path: '/' },
      }),
      {
        fetch: async (url, init) => {
          const start = performance.now()
          try {
            return await fetch(url, init)
          } finally {
            headersMs.push(performance.now() - start)
          }
        },
      }
    )
    const source = await client.openVersion('file', 'version', expected)
    const read = source.read.bind(source)
    source.read = async (offset, length, signal) => {
      const row: Row = {
        offset,
        readMs: 0,
        appendMs: 0,
        syncMs: 0,
        syncs: 0,
        writeMs: 0,
        writes: 0,
      }
      rows.push(row)
      const start = performance.now()
      try {
        return await read(offset, length, signal)
      } finally {
        row.readMs = performance.now() - start
      }
    }
    const stage = await fs.beginAtomicWrite('large.bin', 1700000000000, null)
    const append = stage.append.bind(stage)
    stage.append = async (...args) => {
      const row = rows[rows.length - 1]!,
        start = performance.now()
      try {
        await context.run(row, () => append(...args))
      } finally {
        row.appendMs = performance.now() - start
      }
    }
    const start = performance.now()
    await downloadToStage(source, stage, expected, new TransferBudget())
    const elapsedMs = performance.now() - start
    expect(rows).toHaveLength(chunkCount)
    expect((await fs.stat('large.bin'))?.size).toBe(size)
    const report = {
      size,
      elapsedMs,
      mibPerSecond: (chunkCount * 1000) / elapsedMs,
      requestCount: headersMs.length,
      headersMs,
      authenticationMs,
      hashMs,
      totals: rows.reduce(
        (sum, row) => ({
          readMs: sum.readMs + row.readMs,
          appendMs: sum.appendMs + row.appendMs,
          syncMs: sum.syncMs + row.syncMs,
          syncs: sum.syncs + row.syncs,
          writeMs: sum.writeMs + row.writeMs,
          writes: sum.writes + row.writes,
        }),
        { readMs: 0, appendMs: 0, syncMs: 0, syncs: 0, writeMs: 0, writes: 0 }
      ),
      rows,
    }
    await writeFile(join(out, 'bigfile-benchmark.json'), JSON.stringify(report, null, 2))
    console.log(
      'BIGFILE',
      JSON.stringify({
        ...report,
        rows: undefined,
        headersMs: undefined,
        authenticationMs: undefined,
      })
    )
  } finally {
    for (const [method, original] of originals) prototype[method] = original
    await server.close()
    await rm(root, { recursive: true, force: true })
  }
})
