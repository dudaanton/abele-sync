import type { PeerEffectTurn, PeerPublicationAccess } from './peerPublications.js'

const recoveryBatches = new WeakMap<PeerEffectTurn, Set<Promise<void>>>()
const startupBatches = new WeakMap<PeerEffectTurn, Set<Promise<void>>>()

async function awaitRecoveries<T>(
  turn: PeerEffectTurn,
  result: Promise<T>,
  batches = recoveryBatches
): Promise<T> {
  const pending = batches.get(turn) ?? new Set<Promise<void>>()
  batches.set(turn, pending)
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

export function runPeerStartup<T>(
  peers: PeerPublicationAccess | undefined,
  work: () => Promise<T>
): Promise<T> {
  const turn = peers?.withEffectTurn
  if (!turn) return work()
  return awaitRecoveries(turn, Promise.resolve().then(work), startupBatches)
}

/** Custom host turns can share a barrier by supplying the same callable. */
export function runPeerRecovery<T>(
  peers: PeerPublicationAccess | undefined,
  work: () => Promise<T>,
  signal?: AbortSignal
): Promise<T> {
  if (!peers?.withEffectTurn) return work()
  const turn = peers.withEffectTurn
  if (turn.recover) return turn.recover(work, signal)
  return awaitRecoveries(turn, peers.withEffectTurn(work, signal))
}

/** Create one queue per server and vault. Share it across the host's peer ports. */
export function peerEffectQueue(): PeerEffectTurn & { recover: PeerEffectTurn } {
  let tail = Promise.resolve()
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
  const recover = <T>(work: () => Promise<T>, signal?: AbortSignal): Promise<T> =>
    awaitRecoveries(turn, turn(work, signal))
  return Object.assign(turn, { recover })
}
