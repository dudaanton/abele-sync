import { mkdtemp, open, rm, readFile, writeFile, rename } from 'node:fs/promises'
import { join } from 'node:path'
import { expect, it } from 'vitest'
import { BlobStore } from '../../src/blobs/store.js'

it('authenticates an unchanged envelope once and seeks directly to subsequent unaligned ranges', async () => {
  const root = await mkdtemp(join(process.cwd(), '.blob-cost-'))
  const probe = await open(join(root, 'probe'), 'w')
  const prototype = Object.getPrototypeOf(probe)
  await probe.close()
  const original = prototype.read
  let readBytes = 0
  try {
    const store = new BlobStore(root, Buffer.alloc(32, 7))
    const bytes = Buffer.alloc(2 * 1024 * 1024 + 31)
    for (let i = 0; i < bytes.length; i++) bytes[i] = i % 251
    const { sha } = await store.put(bytes)
    prototype.read = async function (...args: unknown[]) {
      const result = await original.apply(this, args)
      readBytes += result.bytesRead
      return result
    }
    async function range(start: number, end: number) {
      const parts: Buffer[] = []
      for await (const part of store.streamRange(sha, start, end)) parts.push(part)
      expect(Buffer.concat(parts)).toEqual(bytes.subarray(start, end + 1))
    }
    await range(19, 32773)
    const coldBytes = readBytes
    expect(coldBytes).toBeLessThanOrEqual(bytes.length + 65536)
    readBytes = 0
    for (let i = 0; i < 50; i++) await range(bytes.length - 1003, bytes.length - 4)
    expect(readBytes).toBeLessThanOrEqual(50 * 2048)
    // An in-place corruption must invalidate the proof before exposing plaintext.
    const corrupt = await readFile(store.pathFor(sha))
    corrupt[corrupt.length - 1]! ^= 1
    await writeFile(store.pathFor(sha), corrupt)
    await expect(store.openRange(sha, 0, 2)).rejects.toThrow()
  } finally {
    prototype.read = original
    await rm(root, { recursive: true, force: true })
  }
})

it('does not reuse a proof for a replacement envelope or a file changed during streaming', async () => {
  const root = await mkdtemp(join(process.cwd(), '.blob-proof-'))
  try {
    const store = new BlobStore(root, Buffer.alloc(32, 9))
    const bytes = Buffer.alloc(65539, 23)
    const { sha } = await store.put(bytes)
    for await (const _part of store.streamRange(sha, 0, 3)) {
      /* Warm the proof. */
    }
    const stream = await store.openRange(sha, 0, bytes.length - 1)
    const changed = await readFile(store.pathFor(sha))
    changed[32]! ^= 1
    await writeFile(store.pathFor(sha), changed)
    await expect(
      (async () => {
        for await (const _part of stream) {
        }
      })()
    ).rejects.toThrow('changed')
    // Replace the path with a different inode containing a corrupt envelope.
    const replacement = join(root, 'replacement')
    await writeFile(replacement, changed)
    await rename(replacement, store.pathFor(sha))
    await expect(store.openRange(sha, 0, 3)).rejects.toThrow('decrypted')
  } finally {
    await rm(root, { recursive: true, force: true })
  }
})
