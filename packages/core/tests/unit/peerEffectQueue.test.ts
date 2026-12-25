import { expect, it, vi } from 'vitest'
import { peerEffectQueue } from '../../src/peerEffectQueue.js'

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
