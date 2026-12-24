import { AbeleError } from '@abele/sync-protocol'
import { EngineError } from './errors.js'
import { MAX_CHUNK_BYTES, type ChunkSource } from './streaming.js'

/** One backpressured suffix response, exposed as bounded, retryable chunks. The
 * caller advances its durable offset only after append; a partial read is never
 * returned and reconnects from that read's beginning. No durability is batched.
 */
export function downloadSource(
  size: number,
  open: (offset: number, signal: AbortSignal) => Promise<Response>,
  parent?: AbortSignal,
  stallMs = 30_000
): ChunkSource {
  const controller = new AbortController()
  let connection: AbortController | undefined
  let reader: ReadableStreamDefaultReader<Uint8Array> | undefined
  let pending: Uint8Array = new Uint8Array(0)
  let position = -1
  let timer: ReturnType<typeof setTimeout> | undefined
  let tail: Promise<unknown> = Promise.resolve()
  const abort = () => {
    controller.abort(parent?.reason)
    connection?.abort(controller.signal.reason)
    void reader?.cancel().catch(() => {})
  }
  parent?.addEventListener('abort', abort, { once: true })
  if (parent?.aborted) abort()
  const stopTimer = () => {
    if (timer !== undefined) clearTimeout(timer)
    timer = undefined
  }
  const progress = () => {
    stopTimer()
    timer = setTimeout(() => {
      connection?.abort(new EngineError('offline', 'chunk transfer stalled'))
      void reader?.cancel().catch(() => {})
    }, stallMs)
  }
  const dispose = async () => {
    stopTimer()
    connection?.abort()
    const old = reader
    reader = undefined
    pending = new Uint8Array(0)
    position = -1
    if (old) {
      try {
        await old.cancel()
      } catch {
        /* The failed connection is already closed. */
      }
      old.releaseLock()
    }
  }
  const read = async (offset: number, length: number, signal?: AbortSignal) => {
    if (
      !Number.isSafeInteger(offset) ||
      offset < 0 ||
      !Number.isSafeInteger(length) ||
      length < 1 ||
      length > MAX_CHUNK_BYTES ||
      offset + length > size
    )
      throw new EngineError('protocol', 'invalid range length')
    const cancel = () => {
      controller.abort(signal?.reason)
      abort()
    }
    signal?.addEventListener('abort', cancel, { once: true })
    if (signal?.aborted) cancel()
    try {
      for (let attempt = 0; ; attempt++) {
        controller.signal.throwIfAborted()
        try {
          if (!reader || position !== offset) {
            await dispose()
            connection = new AbortController()
            controller.signal.throwIfAborted()
            progress()
            const response = await open(offset, connection.signal)
            if (
              response.status !== 206 ||
              response.headers.get('content-range') !== `bytes ${offset}-${size - 1}/${size}` ||
              (response.headers.has('content-length') &&
                Number(response.headers.get('content-length')) !== size - offset)
            ) {
              await response.body?.cancel()
              throw new EngineError('protocol', 'server did not honor the exact range')
            }
            if (!response.body)
              throw new EngineError('protocol', 'range response has no streaming body')
            reader = response.body.getReader()
            position = offset
          }
          progress()
          const bytes = new Uint8Array(length)
          let filled = 0
          while (filled < length) {
            controller.signal.throwIfAborted()
            connection!.signal.throwIfAborted()
            if (pending.length === 0) {
              const result = await reader.read()
              connection!.signal.throwIfAborted()
              if (result.done) throw new EngineError('offline', 'truncated range body')
              // A host stream supplies network buffers; retain at most one of
              // them between reads, never a list of queued file chunks.
              pending = result.value
              if (pending.length > 0) progress()
            }
            const count = Math.min(length - filled, pending.length)
            bytes.set(pending.subarray(0, count), filled)
            pending = pending.subarray(count)
            filled += count
          }
          if (offset + length === size) {
            if (pending.length > 0) throw new EngineError('protocol', 'oversized range body')
            for (;;) {
              const end = await reader.read()
              connection!.signal.throwIfAborted()
              if (end.done) break
              if (end.value.length > 0) throw new EngineError('protocol', 'oversized range body')
            }
            await dispose()
          } else position += length
          return bytes
        } catch (cause) {
          controller.signal.throwIfAborted()
          await dispose()
          if (cause instanceof EngineError && cause.code !== 'offline') throw cause
          // An answer, not a broken connection: asked again, the server says the same.
          if (cause instanceof AbeleError && cause.status < 500 && cause.code !== 'rate_limited')
            throw cause
          if (attempt >= 2) throw new EngineError('offline', 'download response interrupted', cause)
        } finally {
          stopTimer()
        }
      }
    } finally {
      signal?.removeEventListener('abort', cancel)
    }
  }
  return {
    size,
    signal: controller.signal,
    read(offset, length, signal) {
      const next = tail.then(() => read(offset, length, signal))
      tail = next.catch(() => {})
      return next
    },
    async assertUnchanged() {
      controller.signal.throwIfAborted()
    },
    async close() {
      abort()
      await tail
      await dispose()
      parent?.removeEventListener('abort', abort)
    },
  }
}
