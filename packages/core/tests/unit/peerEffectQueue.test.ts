import { expect, it, vi } from 'vitest'
import { peerEffectQueue, runPeerRecovery } from '../../src/peerEffectQueue.js'
import type { PeerEffectTurn } from '../../src/peerPublications.js'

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
