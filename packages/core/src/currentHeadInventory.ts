import type { ManifestItem } from '@abele/sync-protocol'
import { checkCancellation } from './cancellation.js'
import type { EngineClient } from './engineClient.js'

export type CurrentHeadClient = Pick<EngineClient, 'manifest'> & {
  state(): Promise<{ head_seq: number }>
}

export const MANIFEST_PAGE = 1000

export async function readCurrentHeads(
  client: CurrentHeadClient,
  ids: ReadonlySet<string>,
  head: number,
  signal?: AbortSignal,
  assertClaim?: () => void,
  options?: { skipDirectoryEffects?: boolean }
): Promise<Map<string, ManifestItem> | null> {
  const selected = new Map<string, ManifestItem>()
  const visited = new Set<string>()
  let cursor: string | null = null
  do {
    checkCancellation(signal)
    const page = await client.manifest(cursor, MANIFEST_PAGE, signal, assertClaim, options)
    if (page.head_seq !== head || (page.next !== null && visited.has(page.next))) return null
    for (const item of page.items) if (ids.has(item.file_id)) selected.set(item.file_id, item)
    cursor = page.next
    if (cursor !== null) visited.add(cursor)
  } while (cursor !== null)
  return (await client.state()).head_seq === head ? selected : null
}
