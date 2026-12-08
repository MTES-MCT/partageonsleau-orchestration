import assert from 'node:assert/strict'
import {test} from 'node:test'
import {fetchGidafPdoWorkbook, GidafPdoHttpError} from './gidaf-pdo.js'
import {parseGidafPdoWorkbook} from './gidaf-pdo-workbook.js'
import xlsx from './xlsx.js'
import {unzipSync, zipSync, strFromU8, strToU8} from 'fflate'

const code = '0000000123'
const year = 2026
const filename = code + '_Consommation en eau_2026.xlsx'
const download = (response: () => Response) =>
  fetchGidafPdoWorkbook(code, year, async () => response())
const header = [
  'Point de surveillance',
  'Période de mesure',
  'Nom du paramètre',
  'Code SANDRE du paramètre',
  'Résultat',
  'Unité',
  'Numéro de série du compteur',
]
const summary = [
  ['Code établissement :', 123],
  ['Nom de l’établissement :', 'Site fictif'],
  ['Année de déclaration :', year],
  ['SIRET :', '12345678901234'],
  ['Thématique :', 'Consommation en eau'],
  ['Nom', 'Type de point', 'Longitude / Latitude (WGS84)', 'Milieu'],
  [
    'Puits',
    "Point d'alimentation (amont)",
    '4 / 45',
    'Eau potable (réseau AEP)',
  ],
  [
    'Sortie',
    'Point de rejet en milieu naturel direct (aval)',
    '4,1 / 45',
    'Eaux superficielles',
  ],
]
type SheetRow = (string | number | null)[]
function workbook(results: SheetRow[], site: SheetRow[] = summary): Buffer {
  const wb = xlsx.utils.book_new()
  const sheets: [string, SheetRow[]][] = [
    ['Synthèse établissement', site],
    ['Résultats', [header, ...results]],
  ]
  for (const [name, rows] of sheets) {
    xlsx.utils.book_append_sheet(wb, xlsx.utils.aoa_to_sheet(rows), name)
  }
  return xlsx.write(wb, {type: 'buffer', bookType: 'xlsx'}) as Buffer
}

void test('PDO : conserve le mois, les zéros et les index avec compteur ; distingue les moyennes des volumes de rejet', () => {
  const b = workbook([
    ['Puits', '01/01/2026 au 31/01/2026', 'Volume prélevé', 8266, 25, 'm³'],
    ['Puits', '03/01/2026', 'Volume prélevé', 8266, 2, 'm³'],
    ['Puits', '01/02/2026', 'Volume prélevé', 8266, 0, 'm³'],
    ['Sortie', '01/02/2026', "Volume d'eau rejeté", '', 12, 'm³'],
    ['Sortie', '01/02/2026', 'Volume moyen journalier', 1552, 3, 'm³/j'],
    ['Sortie', '02/02/2026', 'Index compteur', '', 100, 'm³', 'C1'],
    ['Sortie', '03/02/2026', 'Index compteur', '', 105, 'm³'],
  ])
  const entries = unzipSync(b)
  const sheet = 'xl/worksheets/sheet2.xml'
  entries[sheet] = strToU8(
    strFromU8(entries[sheet]).replace(
      /<dimension ref="[^"]+"/,
      '<dimension ref="A1:H1"',
    ),
  )
  const {points, issues} = parseGidafPdoWorkbook(
    Buffer.from(zipSync(entries)),
    code,
    year,
  )
  assert.deepEqual(issues, [])
  const [p, r] = points
  assert.equal(p.nature, 'AEP')
  assert.deepEqual(
    p.measures.map((m) => [m.start, m.end, m.value]),
    [
      ['2026-01-01', '2026-01-31', 25],
      ['2026-02-01', '2026-02-01', 0],
    ],
  )
  assert.equal(p.detail[0].reason, 'COVERED_BY_MONTH')
  assert.equal(r.flowType, 'REJET')
  assert.deepEqual(
    r.measures.map((m) => [m.type, m.value, m.meter]),
    [
      ['volume', 12, undefined],
      ['index', 100, 'C1'],
    ],
  )
  assert.deepEqual(
    r.detail.map((row) => row.reason),
    ['DAILY_AVERAGE', 'MISSING_METER'],
  )
})

void test('PDO : bloque les périodes incompatibles et vérifie l’identité avant toute mesure', () => {
  const b = workbook([
    ['Puits', '01/02/2026', 'Volume prélevé', 8266, 1, 'm³'],
    ['Puits', '01/02/2026', 'Volume prélevé', 8266, 3, 'm³'],
    ['Sortie', '31/02/2026', 'Volume rejeté', '', 12, 'm³'],
  ])
  const {issues, points} = parseGidafPdoWorkbook(b, code, year)
  assert.deepEqual(issues.map((x) => x.code).sort(), [
    'CONFLICTING_VALUES',
    'INVALID_PERIOD',
  ])
  assert.ok(points.every((p) => !p.reliable))
  assert.throws(
    () => parseGidafPdoWorkbook(b, '0000000999', year),
    /code établissement/,
  )
  assert.throws(() => parseGidafPdoWorkbook(workbook([]), code, 2025), /année/)
  assert.throws(
    () =>
      parseGidafPdoWorkbook(
        workbook([], [...summary, summary.at(-1)!]),
        code,
        year,
      ),
    /double/,
  )
})

void test('PDO : exige le nom du classeur, le code, la thématique, le millésime et la signature XLSX', async () => {
  const b = workbook([])
  const response = (
    name: string,
    body: Uint8Array<ArrayBuffer> = Uint8Array.from(b),
  ) =>
    new Response(body, {
      headers: {'content-disposition': 'attachment; filename="' + name + '"'},
    })
  const got = await download(() => response(filename))
  assert.equal(got.status, 'ok')
  if (got.status === 'ok') assert.deepEqual(got.buffer, b)
  await assert.rejects(
    download(() => response(filename.replace('2026', '2025'))),
    /nom du classeur/,
  )
  await assert.rejects(
    download(() => response(filename, new Uint8Array([0, 1, 2, 3]))),
    /signature XLSX/,
  )
  await assert.rejects(
    download(
      () =>
        new Response(null, {
          headers: {'content-length': String(33 * 1024 * 1024)},
        }),
    ),
    /trop volumineuse/,
  )
})

void test('PDO : distingue les absences métier, un millésime refusé et une panne HTTP', async () => {
  const problem = (status: number, errorCode: string, parameters?: unknown) =>
    Response.json({errorCode, parameters}, {status})
  assert.deepEqual(
    await download(() => problem(404, 'error.etablissement.notFound')),
    {status: 'unknown-site'},
  )
  assert.deepEqual(
    await download(() =>
      problem(404, 'error.diffusion.export.analyseValideeNotFound'),
    ),
    {status: 'no-analysis'},
  )
  assert.deepEqual(
    await download(() =>
      problem(400, 'error.badRequest', {
        'export.annee': ["L'année choisie est invalide"],
      }),
    ),
    {status: 'year-unavailable'},
  )
  for (const [status, error] of [
    [403, 'denied'],
    [404, 'routing error'],
    [400, 'error.badRequest'],
  ] as const) {
    await assert.rejects(
      download(() => problem(status, error)),
      (e: unknown) => e instanceof GidafPdoHttpError && e.status === status,
    )
  }
  let calls = 0
  const result = await download(() =>
    ++calls === 1
      ? new Response(null, {status: 503})
      : problem(404, 'error.etablissement.notFound'),
  )
  assert.deepEqual(result, {status: 'unknown-site'})
  assert.equal(calls, 2)
})
