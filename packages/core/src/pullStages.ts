import type { FileSystem } from './fs.js'
import { EngineError } from './errors.js'
export const stageMissing = (error: unknown) =>
  (error as { code?: string } | null)?.code === 'ENOENT'

export async function provenUninstalled(
  fs: FileSystem | undefined,
  pending: { receiptId?: string; stageId?: string; target: string; sha: string | null }
): Promise<boolean> {
  if (pending.receiptId && !pending.stageId)
    return (
      !!pending.sha &&
      (await fs?.installedFile?.(pending.receiptId, pending.target, pending.sha)) === false
    )
  if (!pending.stageId || pending.receiptId || !fs?.reopenStage) return false
  try {
    return (await (await fs.reopenStage(pending.stageId)).installed?.()) === false
  } catch (error) {
    if (stageMissing(error)) return false
    throw error
  }
}
export async function discardPullStage(fs: FileSystem, id: string): Promise<void> {
  try {
    if (fs.discardStage) await fs.discardStage(id)
    else if (fs.reopenStage) await (await fs.reopenStage(id)).discard()
    else throw new EngineError('io', 'host cannot discard a pending pull stage')
  } catch (error) {
    if (!stageMissing(error)) throw error
  }
}
