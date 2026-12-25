import { expect, it, vi } from 'vitest'
import { peerEffectQueue, runPeerRecovery, runPeerStartup } from '../../src/peerEffectQueue.js'
import type { PeerEffectTurn, PeerPublicationAccess } from '../../src/peerPublications.js'

it('waits for a peer preparing its connection without holding the effect turn', async () => {
  const withEffectTurn = peerEffectQueue()
  const peers: PeerPublicationAccess = {
    withEffectTurn,
    lookup: async () => ({ status: 'none' }),
  }
  let release!: () => void
  const connection = new Promise<void>((resolve) => {
    release = resolve
  })
  const slowRecovery = vi.fn(async () => {})
  const scan = vi.fn()
  const slow = runPeerStartup(peers, async () => {
    await connection
    await runPeerRecovery(peers, slowRecovery)
  })
  const fast = runPeerStartup(peers, () => runPeerRecovery(peers, async () => {})).then(scan)
  try {
    await withEffectTurn(async () => {})
    await new Promise<void>((resolve) => setImmediate(resolve))
    expect(slowRecovery).not.toHaveBeenCalled()
    expect(scan).not.toHaveBeenCalled()
  } finally {
    release()
    await Promise.all([slow, fast])
  }
  expect(slowRecovery).toHaveBeenCalledOnce()
  expect(scan).toHaveBeenCalledOnce()
})

it.each([false, true])(
  'waits for overlapping startup recovery (custom turn: %s)',
  async (custom) => {
    const queue = peerEffectQueue()
    const withEffectTurn: PeerEffectTurn = custom ? (work, signal) => queue(work, signal) : queue
    const run = <T>(work: () => Promise<T>) =>
      runPeerRecovery({ withEffectTurn, lookup: async () => ({ status: 'none' }) }, work)
    const events: string[] = []
    let release!: () => void
    const pause = new Promise<void>((resolve) => {
      release = resolve
    })
    const first = run(async () => {
      events.push('first recovery')
    }).then(() => events.push('first ordinary work'))
    const second = run(async () => {
      events.push('second recovery')
      await pause
      events.push('second recovery finished')
    }).then(() => events.push('second ordinary work'))
    await Promise.resolve()
    await Promise.resolve()
    release()
    await Promise.all([first, second])
    expect(events.slice(0, 3)).toEqual([
      'first recovery',
      'second recovery',
      'second recovery finished',
    ])
    expect(events.slice(3).sort()).toEqual(['first ordinary work', 'second ordinary work'])
  }
)

it('cancels a queued turn without releasing the active turn and continues after errors', async () => {
  const turn = peerEffectQueue()
  const controller = new AbortController()
  let release!: () => void
  const pause = new Promise<void>((resolve) => {
    release = resolve
  })
  const error = new Error('failed effect')
  const first = turn(async () => {
    await pause
    throw error
  })
  const cancelledEffect = vi.fn(async () => {})
  const cancelled = turn(cancelledEffect, controller.signal)
  const next = vi.fn(async () => 3)
  const third = turn(next)
  controller.abort()
  await expect(cancelled).rejects.toBe(controller.signal.reason)
  expect(next).not.toHaveBeenCalled()
  release()
  await expect(first).rejects.toBe(error)
  await expect(third).resolves.toBe(3)
  expect(cancelledEffect).not.toHaveBeenCalled()
})

it.each(['startup', 'recovery'] as const)(
  'lets a stopped connection leave the %s barrier while its peer is still pending',
  async (phase) => {
    const peers: PeerPublicationAccess = {
      withEffectTurn: peerEffectQueue(),
      lookup: async () => ({ status: 'none' }),
    }
    const run = phase === 'startup' ? runPeerStartup : runPeerRecovery
    const controller = new AbortController()
    let release!: () => void
    const pause = new Promise<void>((resolve) => {
      release = resolve
    })
    let stopped = false
    const fast = run(peers, async () => {}, controller.signal).catch(() => {
      stopped = true
    })
    const slow = run(peers, () => pause)
    try {
      await new Promise<void>((resolve) => setImmediate(resolve))
      expect(stopped).toBe(false)
      controller.abort()
      await new Promise<void>((resolve) => setImmediate(resolve))
      expect(stopped).toBe(true)
    } finally {
      release()
      await Promise.all([fast, slow])
    }
  }
)
