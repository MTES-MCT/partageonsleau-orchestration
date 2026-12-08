import assert from 'node:assert/strict'
import test from 'node:test'
import {
  GidafPdoHttpError,
  type GidafPdoDownload,
} from '../connectors/gidaf-pdo.js'
import {
  type GidafBatch,
  type GidafReceipt,
} from '../services/territorial-import-client.js'
import {
  BLV_ZONE,
  GidafPdoPause,
  gidafRetryDelay,
  runGidafPdo,
  scheduledGidafTargets,
  type GidafRun,
} from './pull-gidaf-pdo.js'

const codes = Array.from({length: 7}, (_, index) =>
  String(index + 1).padStart(10, '0'),
)
const pending = [{zone: BLV_ZONE, year: 2026}]
const context = {
  sites: codes.map((code) => ({code, ticket: 'ticket'})),
  issues: 1,
  issueReasons: {'missing-or-invalid-coordinates': 1},
}
const receipt: GidafReceipt = {
  counts: {
    establishments: {unchanged: 1},
    points: {},
    exploitations: {},
    measures: {created: 1},
  },
  volumeImpact: {incoming: 30, replaced: 10, difference: 20},
  volumeImpactByFlow: {
    PRELEVEMENT: {incoming: 20, replaced: 10, difference: 10},
    REJET: {incoming: 10, replaced: 0, difference: 10},
  },
  issues: [],
}

void test('millésimes selon la date de Paris, dimanche et changement d’année', () => {
  assert.deepEqual(
    scheduledGidafTargets(new Date('2027-01-02T23:30:00Z'), ' A, B,A '),
    [
      {zone: 'A', year: 2027},
      {zone: 'A', year: 2026},
      {zone: 'B', year: 2027},
      {zone: 'B', year: 2026},
    ],
  )
  assert.deepEqual(
    scheduledGidafTargets(new Date('2026-12-31T23:30:00Z'), BLV_ZONE),
    [{zone: BLV_ZONE, year: 2027}],
  )
})

void test('classeurs et absences transmis, ingestion séquentielle, reprise des seules ICPE manquantes', async () => {
  const calls: GidafBatch[] = []
  const active = new Set<string>()
  let maxParallel = 0
  let fail = true
  const dl = async (code: string): Promise<GidafPdoDownload> => {
    active.add(code)
    maxParallel = Math.max(maxParallel, active.size)
    await new Promise<void>((resolve) => setImmediate(resolve))
    active.delete(code)
    if (fail && code === codes[1]) throw new GidafPdoHttpError(503, 4_000)
    return code === codes[0]
      ? {status: 'ok', buffer: Buffer.from('fake'), filename: 'fixture.xlsx'}
      : {status: code === codes[2] ? 'unknown-site' : 'no-analysis'}
  }
  const parse = (_buffer: Buffer, code: string) => ({
    code,
    siret: null,
    name: 'S',
    points: [],
    issues: [],
  })
  const client = {
    listSites: () => Promise.resolve(context),
    ingest(batch: GidafBatch) {
      calls.push(batch)
      if (fail && batch.site.code === codes[4])
        return Promise.reject(new Error('PE indisponible'))
      return Promise.resolve(receipt)
    },
  }
  const result = await runGidafPdo(
    {pending, summaries: []},
    {dryRun: true, client, download: dl, parse},
  )
  assert.equal(result.mode, 'dry-run')
  assert.deepEqual(
    result.summaries[0].discoveryIssueReasons,
    context.issueReasons,
  )
  assert.equal(maxParallel, 3)
  assert.deepEqual(result.pending, [
    {...pending[0], codes: [codes[1], codes[4]]},
  ])
  assert.equal(calls[0].status, 'ok')
  assert.equal(
    calls.every((call) => call.dryRun),
    true,
  )
  assert.equal(calls[1].workbook, undefined)
  assert.deepEqual(result.summaries[0].status, {
    ok: 1,
    'unknown-site': 1,
    'no-analysis': 3,
  })
  calls.length = 0
  fail = false
  const done = await runGidafPdo(result, {
    dryRun: true,
    client,
    download: dl,
    parse,
  })
  assert.deepEqual(
    calls.map((call) => call.site.code),
    [codes[1], codes[4]],
  )
  assert.deepEqual(done.pending, [])
  assert.equal(done.summaries[0].counts.measures.created, 7)
  assert.equal(done.summaries[0].volumeImpact.difference, 140)
  assert.deepEqual(done.summaries[0].volumeImpactByFlow, {
    PRELEVEMENT: {incoming: 140, replaced: 70, difference: 70},
    REJET: {incoming: 70, replaced: 0, difference: 70},
  })
})

void test('toutes les ICPE doivent refuser le millésime avant de le déclarer indisponible', async () => {
  let downloads = 0
  const result = await runGidafPdo(
    {pending, summaries: []},
    {
      dryRun: true,
      client: {
        listSites: () => Promise.resolve(context),
        ingest: () => Promise.reject(new Error('Unexpected ingestion')),
      },
      download: () => {
        downloads++
        return Promise.resolve({status: 'year-unavailable'})
      },
    },
  )
  assert.equal(downloads, codes.length)
  assert.deepEqual(result.pending, [])
  assert.equal(result.summaries[0].yearUnavailable, true)
  assert.deepEqual(result.summaries[0].status, {
    'year-unavailable': codes.length,
  })
})

void test('GIDAF refuse l’IP : garder tous les établissements pour la reprise et arrêter les appels', async () => {
  let downloads = 0
  const checkpoints: GidafRun[] = []
  await assert.rejects(
    runGidafPdo(
      {pending, summaries: []},
      {
        dryRun: false,
        client: {
          listSites: () => Promise.resolve(context),
          ingest: () => Promise.reject(new Error('Unexpected ingestion')),
        },
        download: () => {
          downloads++
          return Promise.reject(new GidafPdoHttpError(403))
        },
        checkpoint: (state) => {
          checkpoints.push(structuredClone(state))
          return Promise.resolve()
        },
      },
    ),
    /adresse IP/u,
  )
  assert.equal(downloads, 3)
  assert.deepEqual(checkpoints.at(-1)?.pending, [{...pending[0], codes}])
})

void test('année refusée par certaines ICPE, valide pour un classeur ultérieur : contrôle de tous les candidats et reprise ciblée', async () => {
  const calls: string[] = []
  const client = {
    listSites: () => Promise.resolve(context),
    ingest: () => Promise.resolve(receipt),
  }
  const parse = (_buffer: Buffer, code: string) => ({
    code,
    siret: null,
    name: 'S',
    points: [],
    issues: [],
  })
  let first = true
  const download = (code: string): Promise<GidafPdoDownload> => {
    calls.push(code)
    if (code === codes[1] && first)
      return Promise.reject(new Error('Échec temporaire'))
    return Promise.resolve(
      code === codes.at(-1)
        ? {status: 'ok', buffer: Buffer.alloc(1), filename: 'test.xlsx'}
        : {status: 'year-unavailable'},
    )
  }
  const partial = await runGidafPdo(
    {pending, summaries: []},
    {dryRun: true, client, parse, download},
  )
  assert.deepEqual(calls, codes)
  assert.deepEqual(partial.pending, [{...pending[0], codes: [codes[1]]}])
  assert.equal(partial.summaries[0].yearUnavailable, false)
  assert.deepEqual(partial.summaries[0].status, {'year-unavailable': 5, ok: 1})
  first = false
  calls.length = 0
  const done = await runGidafPdo(partial, {
    dryRun: true,
    client,
    parse,
    download,
  })
  assert.deepEqual(calls, [codes[1]])
  assert.deepEqual(done.pending, [])
  assert.equal(done.summaries[0].yearUnavailable, false)
  assert.deepEqual(done.summaries[0].status, {'year-unavailable': 6, ok: 1})
})

void test('quota fournisseur : conserver les autres années et zones et respecter Retry-After dans BullMQ', async () => {
  const other = [
    {zone: BLV_ZONE, year: 2025},
    {zone: 'autre', year: 2026},
  ]
  const calls: string[] = []
  const resume = [
    {...pending[0], codes: [codes[1], ...codes.slice(3)]},
    ...other,
  ]
  await assert.rejects(
    runGidafPdo(
      {pending: [...pending, ...other], summaries: []},
      {
        dryRun: true,
        client: {
          listSites: () => Promise.resolve(context),
          ingest: () => Promise.resolve(receipt),
        },
        download: (code) => {
          calls.push(code)
          if (code === codes[1])
            return Promise.reject(new GidafPdoHttpError(429, 300_000))
          return Promise.resolve({status: 'unknown-site'})
        },
      },
    ),
    (error: unknown) => {
      assert.ok(error instanceof GidafPdoPause)
      assert.deepEqual(error.state.pending, resume)
      assert.equal(gidafRetryDelay(1, 'gidaf-pdo', error), 300_000)
      return true
    },
  )
  assert.deepEqual(calls, codes.slice(0, 3))
  assert.equal(gidafRetryDelay(2, 'gidaf-pdo', new Error()), 10_000)
})
