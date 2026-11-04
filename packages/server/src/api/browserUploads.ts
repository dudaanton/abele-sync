import { AbeleError, RESTORE_GENERATION_HEADER } from '@abele/sync-protocol'
import type { FastifyInstance } from 'fastify'

const origins = new Set(['capacitor://localhost', 'http://localhost', 'app://obsidian.md'])
const allowedHeaders = [
  'authorization',
  'content-type',
  'abele-scope-item',
  'abele-client-capabilities',
  RESTORE_GENERATION_HEADER,
]
const partPath = /^\/v2\/uploads\/[a-f0-9]{64}\/[A-Za-z0-9_-]{1,200}\/(?:0|[1-9][0-9]*)$/

/** Browser access is confined to binary part PUTs; preflight grants no authority. */
export function registerBrowserUploads(app: FastifyInstance): void {
  // Register before generation/token hooks: OPTIONS carries no token or generation.
  app.addHook('onRequest', async (request, reply) => {
    if (!partPath.test(request.url.split('?')[0]!)) return
    if (request.method !== 'OPTIONS' && request.method !== 'PUT') return
    const origin = request.headers.origin
    if (request.method === 'PUT' && origin === undefined) return // native transport
    reply.header('Vary', 'Origin, Access-Control-Request-Method, Access-Control-Request-Headers')
    if (typeof origin !== 'string' || !origins.has(origin))
      throw new AbeleError('forbidden', 'browser upload origin is not allowed')
    if (request.method === 'OPTIONS') {
      const requested = request.headers['access-control-request-headers']
      if (
        request.headers['access-control-request-method'] !== 'PUT' ||
        (requested !== undefined &&
          (typeof requested !== 'string' ||
            requested
              .split(',')
              .some((header) => !allowedHeaders.includes(header.trim().toLowerCase()))))
      )
        throw new AbeleError('forbidden', 'browser upload preflight is not allowed')
      return reply
        .header('Access-Control-Allow-Origin', origin)
        .header('Access-Control-Allow-Methods', 'PUT')
        .header('Access-Control-Allow-Headers', allowedHeaders.join(', '))
        .code(204)
        .send()
    }
    reply.header('Access-Control-Allow-Origin', origin)
    reply.header(
      'Access-Control-Expose-Headers',
      `${RESTORE_GENERATION_HEADER}, x-abele-error-code`
    )
  })
  app.options('/v2/uploads/:sha/:id/:part', async () => {
    throw new AbeleError('forbidden', 'browser upload preflight is not allowed')
  })
}
