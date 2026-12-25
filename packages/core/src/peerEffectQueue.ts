import type { PeerPublications } from './peerPublications.js'

/** Create one queue per server and vault. Share it across the host's peer ports. */
export function peerEffectQueue(): NonNullable<PeerPublications['withEffectTurn']> {
  let tail = Promise.resolve()
  return <T>(work: () => Promise<T>, signal?: AbortSignal): Promise<T> =>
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
}
