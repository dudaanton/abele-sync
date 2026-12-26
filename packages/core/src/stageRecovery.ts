import type { FileSystem } from './fs.js'
import type { StateStore } from './state.js'
import { ScanWork } from './scanWork.js'
import { checkCancellation } from './cancellation.js'
import { discardPullStage } from './pullStages.js'
import { generationOf } from './pullHistory.js'
import {
  currentHeadOwners,
  journalRecoveryRestrictions,
  reconciliationById,
  reconciliationByPath,
  saveCurrentHeadOwners,
  writeReconciliation,
} from './pullReconciliation.js'
import { transact } from './stateTransaction.js'

async function retainRecreatedStageBase(fs: FileSystem, state: StateStore, raw: string) {
  let observed: {
    fileId: string
    path: string
    versionId: string
    sourceIdentity: string
  }
  try {
    observed = JSON.parse(raw)
    if (
      !observed ||
      typeof observed.fileId !== 'string' ||
      typeof observed.path !== 'string' ||
      typeof observed.versionId !== 'string' ||
      typeof observed.sourceIdentity !== 'string' ||
      !observed.sourceIdentity
    )
      return false
  } catch {
    return false
  }
  const { fileId, path, versionId, sourceIdentity } = observed
  return transact(state, async (tx) => {
    const base = await tx.byFileId(fileId)
    // Generation recovery clears the active baseline before this pass.
    if (base?.path !== path || base.versionId !== versionId) return true
    const identity = await fs.fileIdentity?.(path)
    if (identity == null || identity === sourceIdentity) return true
    const generation = await generationOf(tx)
    const owners = await currentHeadOwners(tx)
    const existing = await reconciliationById(tx, fileId)
    if (existing)
      return (
        owners.get(fileId) === existing.revision &&
        existing.generation === generation &&
        existing.baseline?.versionId === versionId &&
        existing.baselineIdentity === sourceIdentity
      )
    if (
      (await journalRecoveryRestrictions(tx))(fileId, [path]) ||
      (await reconciliationByPath(tx, path)).length > 0
    )
      return false
    const revision = crypto.randomUUID()
    await writeReconciliation(tx, fileId, {
      schema: 1,
      connection: 'local',
      generation,
      revision,
      fileId,
      paths: [path],
      baseline: base,
      baselineIdentity: sourceIdentity,
      incoming: null,
      artifacts: [],
    })
    owners.set(fileId, revision)
    await saveCurrentHeadOwners(tx, owners)
    return true
  })
}

/** Run only at the serial cycle boundary, before a new push transaction can allocate stages. */
export async function recoverOrphanStages(
  fs: FileSystem,
  state: StateStore,
  log?: (line: string) => void,
  signal?: AbortSignal,
  shared = false,
  privateKeys?: readonly string[]
): Promise<void> {
  // These IDs belong to this ledger. Once a stage acquires an intent, the
  // installation transaction removes its private marker.
  for (const key of privateKeys ?? (await state.metadataKeys?.('pull-private:')) ?? []) {
    checkCancellation(signal)
    const raw = await state.getMeta?.(key)
    if (raw !== '1' && (!raw || !(await retainRecreatedStageBase(fs, state, raw)))) continue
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
