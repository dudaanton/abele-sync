import type { FileSystem } from './fs.js'
import type { StateStore } from './state.js'
import { ScanWork } from './scanWork.js'
import { checkCancellation } from './cancellation.js'
import { discardPullStage } from './pullStages.js'

/** Run only at the serial cycle boundary, before a new push transaction can allocate stages. */
export async function recoverOrphanStages(
  fs: FileSystem,
  state: StateStore,
  log?: (line: string) => void,
  signal?: AbortSignal,
  shared = false
): Promise<void> {
  // These IDs belong to this ledger. Once a stage acquires an intent, the
  // installation transaction removes its private marker.
  for (const key of (await state.metadataKeys?.('pull-private:')) ?? []) {
    checkCancellation(signal)
    if ((await state.getMeta?.(key)) !== '1') continue
    await discardPullStage(fs, key.slice('pull-private:'.length))
    await state.setMeta?.(key, null)
  }
  if (!fs.listStages) return
  const work = new ScanWork({ signal })
  // Without a complete owner index, a stage might hold the only unpublished bytes.
  if (shared || !state.metadataKeys || !state.getMeta) {
    for await (const stage of fs.listStages()) {
      await work.step()
      log?.(`sync: stage ${stage.id} has unclear ownership; retained for recovery`)
    }
    return
  }
  const live = new Set<string>()
  const readOwners = async () => {
    let ownersValid = true
    for (const prefix of ['pull-write:', 'pull-cleanup:']) {
      for (const key of await state.metadataKeys!(prefix)) {
        await work.step()
        const raw = await state.getMeta!(key)
        if (!raw) continue
        try {
          const value = JSON.parse(raw) as { stageId?: unknown; pending?: { stageId?: unknown } }
          const id = prefix === 'pull-write:' ? value.stageId : value.pending?.stageId
          if (id !== undefined) {
            if (typeof id !== 'string' || !id) throw new Error('invalid stage owner')
            live.add(id)
          }
        } catch {
          ownersValid = false
        }
      }
    }
    return ownersValid
  }
  let ownersValid: boolean | undefined
  for await (const stage of fs.listStages()) {
    await work.step()
    checkCancellation(signal)
    ownersValid ??= await readOwners()
    if (stage.purpose !== 'push-cache' || live.has(stage.id) || !ownersValid) {
      if (!live.has(stage.id))
        log?.(`sync: stage ${stage.id} has unclear ownership; retained for recovery`)
      continue
    }
    await discardPullStage(fs, stage.id)
  }
}
