import {
  AbeleError,
  V2_CAPABILITIES_HEADER,
  V2_CONFLICT_OUTCOME_CAPABILITY,
  type CommitOpResult,
} from '@abele/sync-protocol'
import type { FastifyRequest } from 'fastify'
import { OUTCOME_UNAVAILABLE } from '../oplog/conflictDedup.js'
import { RECORDED_OUTCOME_UNAVAILABLE } from '../oplog/keyed.js'

const CODE = 'conflict_outcome_unavailable'

/**
 * Give a lost conflict outcome its own code for a client that announces it knows the code.
 *
 * The engine and its receipts keep saying `not_found`, and the code is put on here, on the way
 * out. A client refuses a whole answer over a code it was not built with, and a receipt outlives
 * both the client that asked for it and the server that wrote it: whichever version replays it
 * reads it, and one written before the code existed is named like any other.
 */
export async function namingConflictOutcome<T extends { results: CommitOpResult[] }>(
  request: FastifyRequest,
  commit: Promise<T>
): Promise<T> {
  const announced = request.headers[V2_CAPABILITIES_HEADER]
  if (
    typeof announced !== 'string' ||
    !announced.split(',').some((name) => name.trim() === V2_CONFLICT_OUTCOME_CAPABILITY)
  )
    return commit
  try {
    const response = await commit
    return {
      ...response,
      results: response.results.map((result) =>
        result.status === 'rejected' &&
        result.code === 'not_found' &&
        result.message === OUTCOME_UNAVAILABLE
          ? { ...result, code: CODE }
          : result
      ),
    }
  } catch (error) {
    if (
      error instanceof AbeleError &&
      error.code === 'not_found' &&
      error.message === RECORDED_OUTCOME_UNAVAILABLE
    )
      throw new AbeleError(CODE, error.message, error.details)
    throw error
  }
}
