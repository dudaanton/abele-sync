import type { PeerEffectTurn } from './peerPublications.js'

/** Create one queue per server and vault. Share it across the host's peer ports. */
export function peerEffectQueue(): PeerEffectTurn & { recover: PeerEffectTurn } {
  let tail = Promise.resolve()
  const pending = new Set<Promise<void>>()
  const turn: PeerEffectTurn = <T>(work: () => Promise<T>, signal?: AbortSignal): Promise<T> =>
    new Promise<T>((resolve, reject) => {
      if (signal?.aborted) {
        reject(signal.reason)
        return
      }
      const abort = () => reject(signal?.reason)
      signal?.addEventListener('abort', abort, { once: true })
      tail = tail.then(async () => {
        signal?.removeEventListener('abort', abort)
        if (signal?.aborted) {
          reject(signal.reason)
          return
        }
        try {
          resolve(await work())
        } catch (error) {
          reject(error)
        }
      })
    })
  const recover = async <T>(work: () => Promise<T>, signal?: AbortSignal): Promise<T> => {
    const result = turn(work, signal)
    const finished = result.then(
      () => {},
      () => {}
    )
    pending.add(finished)
    void finished.then(() => pending.delete(finished))
    try {
      return await result
    } finally {
      while (pending.size) await Promise.all(pending)
    }
  }
  return Object.assign(turn, { recover })
}
