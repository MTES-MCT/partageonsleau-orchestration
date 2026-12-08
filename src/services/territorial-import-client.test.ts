import assert from 'node:assert/strict'
import test from 'node:test'
import {TerritorialImportClient} from './territorial-import-client.js'

void test('contrat territorial : authentification, ticket de site, mode, accusé de réception associé au lot', async (t) => {
  const keys = ['PLE_BASE_URL', 'CLIENT_ID', 'CLIENT_SECRET'] as const
  const previous = {...process.env}
  Object.assign(process.env, {
    PLE_BASE_URL: 'https://ple.example.test',
    CLIENT_ID: 'test-client',
    CLIENT_SECRET: 'test-secret',
  })
  t.after(() => {
    for (const key of keys) {
      if (previous[key] === undefined) delete process.env[key]
      else process.env[key] = previous[key]
    }
  })
  const code = '0000000001'
  const zone = 'test'
  const year = 2026
  const status = 'no-analysis'
  const dryRun = true
  const counts = {
    establishments: {created: 1},
    points: {},
    exploitations: {},
    measures: {},
  }
  const volumeImpact = {incoming: 0, replaced: 0, difference: 0}
  let badReceipt = false
  let volumeImpactByFlow: unknown
  let authCalls = 0
  let expireToken = true
  t.mock.method(globalThis, 'fetch', (input: string, init: RequestInit) => {
    const url = new URL(input)
    const headers = new Headers(init.headers)
    if (url.pathname === '/service-accounts/token') {
      authCalls++
      assert.equal(init.redirect, 'error')
      assert.ok(typeof init.body === 'string')
      assert.deepEqual(JSON.parse(init.body), {
        clientId: 'test-client',
        clientSecret: 'test-secret',
      })
      return Promise.resolve(
        Response.json({accessToken: `test-token-${authCalls}`}),
      )
    }
    assert.equal(headers.get('authorization'), `Bearer test-token-${authCalls}`)
    if (url.pathname === '/service-accounts/territorial-imports/sites') {
      assert.equal(url.searchParams.get('zone'), zone)
      assert.equal(url.searchParams.get('provider'), 'gidaf-pdo')
      return Promise.resolve(
        Response.json({
          zone: {id: 'some-id', code: zone},
          sites: [{code, ticket: 'ticket'}],
          issues: [
            {reason: 'missing-siret'},
            {reason: 'missing-siret'},
            {reason: 'missing-name'},
          ],
        }),
      )
    }
    assert.equal(
      url.pathname,
      '/service-accounts/territorial-imports/ingestions',
    )
    if (expireToken) {
      expireToken = false
      return Promise.resolve(new Response(null, {status: 401}))
    }
    assert.equal(headers.get('X-Gidaf-Site-Ticket'), 'ticket')
    assert.ok(typeof init.body === 'string')
    assert.deepEqual(JSON.parse(init.body), {
      provider: 'gidaf-pdo',
      zone,
      year,
      status,
      dryRun,
    })
    return Promise.resolve(
      Response.json({
        code,
        year,
        status,
        dryRun: badReceipt ? false : true,
        counts,
        volumeImpact,
        volumeImpactByFlow,
        issues: [],
      }),
    )
  })
  const api = new TerritorialImportClient()
  const {sites, issues, issueReasons} = await api.listSites(zone)
  assert.equal(issues, 3)
  assert.deepEqual(issueReasons, {'missing-siret': 2, 'missing-name': 1})
  const batch = {zone, year, status, dryRun, site: sites[0]} as const
  const receipt = await api.ingest(batch)
  assert.equal(authCalls, 2)
  assert.deepEqual(receipt, {counts, volumeImpact, issues: []})
  volumeImpactByFlow = {PRELEVEMENT: volumeImpact, REJET: volumeImpact}
  assert.deepEqual(
    (await api.ingest(batch)).volumeImpactByFlow,
    volumeImpactByFlow,
  )
  volumeImpactByFlow = {PRELEVEMENT: volumeImpact}
  await assert.rejects(api.ingest(batch), /non confirmée/u)
  volumeImpactByFlow = undefined
  badReceipt = true
  await assert.rejects(api.ingest(batch), /non confirmée/u)
})
