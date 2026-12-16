import assert from 'node:assert/strict'
import process from 'node:process'
import test from 'node:test'
import {
  buildPointsForDetectedSourceIds,
  metricToLegacySeries,
  processDeclaration,
  resolveConnectorName,
  resolveSourcePointId,
  type DeclarationPoint,
} from './process-declaration.js'
import {
  ConflictPolicy,
  Granularity,
  MetricType,
  MetricUnit,
  SourceType,
} from '../connectors/types.js'

void test('le type smnpr utilise le connecteur SMNPR', () => {
  assert.equal(resolveConnectorName('smnpr'), 'smnpr')
})

void test('un BSS SMNPR retrouve le point et conserve son nom interne', () => {
  const declarationPoint: DeclarationPoint = {
    pointId: 'point-1',
    name: 'Forage communal',
    codeBSS: 'BSS002MUNP',
  }
  const [matchedPoint] = buildPointsForDetectedSourceIds({
    connectorName: 'smnpr',
    declarationPoints: [declarationPoint],
    detectedSourcePointIds: ['bss002munp'],
  })

  assert.equal(matchedPoint?.pointId, 'point-1')
  assert.equal(matchedPoint?.name, 'Forage communal')
  assert.equal(matchedPoint?.sourcePointId, 'bss002munp')
  assert.equal(
    resolveSourcePointId({connectorName: 'smnpr', point: matchedPoint}),
    'BSS002MUNP',
  )
})

void test('un BSS inconnu reste disponible pour le rapprochement', () => {
  const [detectedPoint] = buildPointsForDetectedSourceIds({
    connectorName: 'smnpr',
    declarationPoints: [],
    detectedSourcePointIds: ['BSS002MVMB'],
  })

  assert.deepEqual(detectedPoint, {
    pointId: 'detected:BSS002MVMB',
    name: 'BSS002MVMB',
    sourcePointId: 'BSS002MVMB',
  })
})

void test('plusieurs exploitations du même PP ne choisissent jamais le premier comptage', () => {
  const points = buildPointsForDetectedSourceIds({
    connectorName: 'template_file',
    declarationPoints: ['001', '002'].map((countingCode) => ({
      pointId: 'point-1',
      name: 'Forage communal',
      exploitationId: `exploitation-${countingCode}`,
      countingCode,
    })),
    detectedSourcePointIds: ['Forage communal', ' forage communal '],
  })
  assert.equal(points.length, 1)
  assert.equal(points[0].pointId, 'point-1')
  assert.equal(points[0].exploitationId, undefined)
  assert.equal(points[0].countingCode, undefined)
})

void test('un identifiant partagé par deux PP reste non rapproché', () => {
  const [point] = buildPointsForDetectedSourceIds({
    connectorName: 'smnpr',
    declarationPoints: [1, 2].map((id) => ({
      pointId: `point-${id}`,
      name: `Forage ${id}`,
      codeBSS: 'BSS-PARTAGE',
    })),
    detectedSourcePointIds: ['BSS-PARTAGE'],
  })
  assert.equal(point.pointId, 'detected:BSS-PARTAGE')
  assert.equal(point.name, 'BSS-PARTAGE')
})

void test('la conversion des séries transmet le code sans déduire une exploitation du contexte', () => {
  const series = metricToLegacySeries({
    point: {
      pointId: 'point-1',
      name: 'Forage communal',
      exploitationId: 'ancienne-exploitation',
      countingCode: 'ancien-code',
    },
    metric: {
      type: MetricType.VOLUME,
      countingCode: '001',
      granularity: Granularity.DAY,
      conflictPolicy: ConflictPolicy.REPLACE_EXISTING,
      unit: MetricUnit.M3,
      values: [{date: new Date('2026-07-01'), value: 10}],
    },
    payload: {
      id_point_de_prelevement: 'Forage communal',
      source_type: SourceType.DECLARATION,
      source_metadata: undefined,
      min_date: undefined,
      max_date: undefined,
      metrics: [],
    },
  })
  assert.equal(series?.countingCode, '001')
  assert.equal(series?.exploitationId, undefined)
  assert.equal(series?.data[0].value, 10)
})

void test('seul le retrait confirmé par le service de traitement termine le job', async (t) => {
  const values: Record<string, string> = {
    PLE_BASE_URL: 'https://api.example.test',
    CLIENT_ID: 'test',
    CLIENT_SECRET: 'test',
  }
  for (const [key, value] of Object.entries(values)) {
    const original = process.env[key]
    process.env[key] = value
    t.after(() => {
      if (original === undefined) delete process.env[key]
      else process.env[key] = original
    })
  }
  const apiError = (code: string, status = 410) =>
    Response.json({data: {code}}, {status})
  const withdrawn = () => apiError('DECLARATION_WITHDRAWN')
  const token = () => Response.json({accessToken: 'test-token'})
  const ctx = (type: string, files: unknown[] = []) =>
    Response.json({
      success: true,
      data: {
        id: 'declaration-test',
        declarantUserId: 'owner',
        type,
        files,
        points: [],
      },
    })
  const responses: Response[] = []
  t.mock.method(globalThis, 'fetch', () => {
    const response = responses.shift()
    assert.ok(response, 'Appel réseau inattendu')
    return Promise.resolve(response)
  })
  responses.push(token(), withdrawn())
  assert.equal((await processDeclaration('declaration-test')).withdrawn, true)
  for (const type of ['template_file', 'reunion_multi_param']) {
    responses.push(token(), ctx(type), withdrawn())
    assert.equal((await processDeclaration('declaration-test')).withdrawn, true)
  }
  for (const reply of [
    apiError('OTHER'),
    new Response('Gone', {status: 410}),
    apiError('DECLARATION_WITHDRAWN', 403),
  ]) {
    responses.push(token(), reply)
    await assert.rejects(
      processDeclaration('declaration-test'),
      /context failed with status/,
    )
  }
  responses.push(token(), ctx('template_file'), apiError('OTHER'))
  await assert.rejects(
    processDeclaration('declaration-test'),
    /ingest failed with status 410/,
  )
  responses.push(withdrawn())
  await assert.rejects(
    processDeclaration('declaration-test'),
    /auth failed with status 410/,
  )
  const file = {
    id: 'file',
    type: 'file',
    filename: 'test.csv',
    url: 'https://files.example.test/test',
  }
  responses.push(
    token(),
    ctx('template_file', [file]),
    withdrawn(),
    new Response(null, {status: 204}),
  )
  await assert.rejects(
    processDeclaration('declaration-test'),
    /Download failed/,
  )
  responses.push(
    token(),
    ctx('template_file', [file]),
    new Response(null, {status: 404}),
    withdrawn(),
  )
  assert.equal((await processDeclaration('declaration-test')).withdrawn, true)
  assert.equal(responses.length, 0)
})
