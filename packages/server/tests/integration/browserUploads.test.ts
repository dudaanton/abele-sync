import { afterAll, beforeAll, expect, it } from 'vitest'
import { createHash } from 'node:crypto'
import { V2ConnectionSchema } from '@abele/sync-protocol'
import { tokenFixture } from '../helpers/tokenFixture.js'

let f: Awaited<ReturnType<typeof tokenFixture>>
const path = `/v2/uploads/${'a'.repeat(64)}/session/0`
const origins = ['capacitor://localhost', 'http://localhost', 'app://obsidian.md']
const headers =
  'authorization, content-type, abele-scope-item, abele-client-capabilities, abele-restore-generation'
beforeAll(async () => {
  f = await tokenFixture()
})
afterAll(async () => {
  await f?.close()
})

for (const origin of origins)
  it(`admits unauthenticated part preflight from ${origin}`, async () => {
    const r = await fetch(f.t.address + path, {
      method: 'OPTIONS',
      headers: {
        origin,
        'access-control-request-method': 'PUT',
        'access-control-request-headers': headers.toUpperCase(),
      },
    })
    expect(r.status).toBe(204)
    expect(r.headers.get('access-control-allow-origin')).toBe(origin)
    expect(r.headers.get('access-control-allow-methods')).toBe('PUT')
    expect(
      r.headers
        .get('access-control-allow-headers')
        ?.split(',')
        .map((s) => s.trim())
        .sort()
    ).toEqual(headers.split(', ').sort())
    expect(r.headers.get('access-control-allow-credentials')).toBeNull()
    expect(r.headers.get('vary')).toContain('Origin')
  })

const disallowed: Record<string, string>[] = [
  { origin: 'null' },
  { origin: 'https://evil.invalid' },
  { origin: 'http://localhost:1234' },
  { origin: 'capacitor://localhost.evil.invalid' },
  { 'access-control-request-method': 'POST' },
  { 'access-control-request-method': 'DELETE' },
  { 'access-control-request-headers': 'authorization,x-unapproved' },
  { 'access-control-request-headers': 'cookie' },
]
for (const over of disallowed)
  it(`refuses unapproved preflight ${JSON.stringify(over)}`, async () => {
    const r = await fetch(f.t.address + path, {
      method: 'OPTIONS',
      headers: {
        origin: origins[0]!,
        'access-control-request-method': 'PUT',
        ...over,
      },
    })
    expect(r.status).toBe(403)
    expect(r.headers.get('access-control-allow-origin')).toBeNull()
  })

it('does not enable browser access for other routes or methods', async () => {
  for (const target of [
    '/v2/connection',
    `/v2/uploads/${'a'.repeat(64)}/begin`,
    path + '/complete',
  ]) {
    const r = await fetch(f.t.address + target, {
      method: 'OPTIONS',
      headers: { origin: origins[0]!, 'access-control-request-method': 'PUT' },
    })
    expect(r.status).toBeGreaterThanOrEqual(400)
    expect(r.headers.get('access-control-allow-origin')).toBeNull()
  }
})

it('keeps actual PUT authorization, session ownership and integrity checks', async () => {
  const bytes = Buffer.from('verified upload bytes')
  const sha = createHash('sha256').update(bytes).digest('hex')
  const session = await f.root.json(`/uploads/${sha}/begin`, 'POST', {
    size: bytes.length,
    max_part_bytes: 1024,
  })
  const target = `/uploads/${sha}/${session.upload_id}/0`
  const extra = { origin: origins[0]! }
  const denied = await fetch(f.t.address + '/v2' + target, {
    method: 'PUT',
    headers: { ...extra, 'content-type': 'application/octet-stream' },
    body: bytes,
  })
  expect(denied.status).toBe(401)
  expect(denied.headers.get('access-control-allow-origin')).toBe(origins[0])
  expect(
    denied.headers
      .get('access-control-expose-headers')
      ?.split(',')
      .map((s) => s.trim())
      .sort()
  ).toEqual(['abele-restore-generation', 'x-abele-error-code'])
  expect(denied.headers.get('x-abele-error-code')).toBe('unauthorized')
  // Other principals must not learn whether the session exists.
  expect((await f.guest.request(target, 'PUT', bytes, extra)).status).toBe(404)
  expect(
    (await f.root.request(target, 'PUT', bytes, { origin: 'https://evil.invalid' })).status
  ).toBe(403)
  const generation = await f.root.request(target, 'PUT', bytes, {
    ...extra,
    'abele-restore-generation': 'stale-generation',
  })
  expect(generation.status).toBe(409)
  expect(generation.headers.get('access-control-allow-origin')).toBe(origins[0])
  expect(generation.headers.get('abele-restore-generation')).toBeTruthy()
  expect((await f.root.request(target, 'PUT', bytes, extra)).status).toBe(204)
  expect((await f.root.request(target, 'PUT', bytes)).status).toBe(204)
  expect((await f.root.json(`/uploads/${sha}/${session.upload_id}/complete`, 'POST', {})).sha).toBe(
    sha
  )
})

it('negotiates browserUploads without changing legacy connection responses', async () => {
  const unauthenticated = await fetch(f.t.address + '/v2/connection', {
    headers: { 'abele-client-capabilities': 'browserUploads' },
  })
  expect(unauthenticated.status).toBe(401)
  const legacy = await f.root.json('/connection')
  expect(legacy).not.toHaveProperty('browserUploads')
  expect(V2ConnectionSchema.parse(legacy)).toEqual(legacy)
  const current = await f.root.json('/connection', 'GET', undefined, {
    'abele-client-capabilities': 'read-only, browserUploads',
  })
  expect(current.browserUploads).toBe(true)
  expect(V2ConnectionSchema.parse(current)).toEqual(current)
  const unknown = await f.root.json('/connection', 'GET', undefined, {
    'abele-client-capabilities': 'browserUploads-future',
  })
  expect(unknown).not.toHaveProperty('browserUploads')
})
