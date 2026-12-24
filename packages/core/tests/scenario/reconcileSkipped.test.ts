import { afterAll, beforeAll, expect, it } from 'vitest'
import { Device } from '../helpers/device.js'
import { serverHarness, type Harness } from '../helpers/harness.js'

/** A full content check over names that are passed over: reported, and no reason to stop. */

let h: Harness
beforeAll(async () => {
  h = await serverHarness()
}, 60_000)
afterAll(() => h.close())

async function device(): Promise<Device> {
  const { accountToken } = await h.account()
  const { vaultId } = await h.vault(accountToken)
  const { deviceToken } = await h.device(accountToken, vaultId, 'a')
  return new Device(h, vaultId, deviceToken, 'a')
}

it.each([
  ['a hidden file', '.DS_Store'],
  ['a name the wire refuses', ' note.md'],
  ['the second of two spellings of one name', 'cafe\u0301.md'],
])('finishes with %s on the disk', async (_what, name) => {
  const a = await device()
  await a.write('caf\u00e9.md', 'one\n')
  await a.write('other.md', 'other\n')
  await a.sync()
  await a.write(name, 'passed over\n')
  await a.engine.reconcile()
  expect(a.engine.status.reconciliation?.phase).toBe('complete')
  await a.write('later.md', 'later\n')
  expect((await a.sync()).push.applied).toBe(1)
  expect(await a.text(name)).toBe('passed over\n')
  expect(await a.text('caf\u00e9.md')).toBe('one\n')
})
