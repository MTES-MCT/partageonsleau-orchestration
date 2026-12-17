import assert from 'node:assert/strict'
import test from 'node:test'
import {mkdtemp, writeFile, rm} from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import type {BookType, WorkBook} from 'xlsx'
import XLSX from './xlsx.js'
import {
  parseReunionFile,
  readHistoricalReunionColumns,
  reunionAssociatedPoints,
  reunionConnectorName,
  getReunionDiagnostics,
} from './reunion.js'
import {reunionParameters} from './reunion-parameters.js'
import {
  reunionDate,
  reunionDecimal,
  reunionFrequency,
  reunionTime,
} from './reunion-values.js'
import {connectorRegistry} from './index.js'
import {
  runConnectorForDeclaration,
  resolveConnectorName,
} from '../jobs/process-declaration.js'

type Column = {
  parameter: string
  unit: string
  frequency?: string
  nature?: string
  values: unknown[]
}
function multi(
  columns: Column[],
  dates: string[] = ['01/02/2024'],
  times: unknown[] = ['00:00:00'],
): WorkBook {
  const workbook = XLSX.utils.book_new()
  const metadata = XLSX.utils.aoa_to_sheet([
    [],
    [],
    ['Point', '412 | Point synthétique'],
  ])
  XLSX.utils.book_append_sheet(workbook, metadata, 'A LIRE')
  const rows: unknown[][] = Array.from({length: 12}, () => [])
  rows[11] = [
    'Date',
    'Heure',
    ...columns.map((_, index) => `valeur_parametre_${index + 1}`),
    'Remarque',
  ]
  for (const [index, column] of columns.entries()) {
    rows[1][index + 2] = column.parameter
    rows[2][index + 2] = column.nature ?? 'valeur brute'
    rows[3][index + 2] = column.frequency ?? '1 mois'
    rows[4][index + 2] = column.unit
  }
  for (const [index, date] of dates.entries())
    rows.push([
      date,
      times[index],
      ...columns.map((column) => column.values[index]),
      'Remarque synthétique',
    ])
  XLSX.utils.book_append_sheet(
    workbook,
    XLSX.utils.aoa_to_sheet(rows),
    'Data | T=autre',
  )
  return workbook
}
function parse(
  workbook: WorkBook,
  typeCode = 'aep-zre',
  bookType: BookType = 'xlsx',
  historical = false,
) {
  return parseReunionFile({
    buffer: XLSX.write(workbook, {type: 'buffer', bookType}) as Buffer,
    filename: `fixture.${bookType}`,
    fileId: 'fixture-id',
    historical,
    typeCode,
  })
}
void test('multicolumn headers retain notes even without measurements or rows', () => {
  const workbook = multi(
    [
      {parameter: 'volume prélevé', unit: 'm³', values: [0]},
      {parameter: 'température', unit: '°C', values: []},
    ],
    ['01/09/2026'],
  )
  const sheet = workbook.Sheets['Data | T=autre']
  XLSX.utils.sheet_add_aoa(
    sheet,
    [
      ['Compteur amont'],
      [0],
      [46266],
      ['30/09/2026'],
      ['Suivi A', 'Sans mesure'],
    ],
    {origin: 'C6'},
  )
  XLSX.utils.book_append_sheet(
    workbook,
    XLSX.utils.aoa_to_sheet([
      [],
      [],
      [],
      [],
      [],
      [],
      [],
      [],
      [],
      [null, null, 'Relève terrain mensuelle'],
    ]),
    'Data | T=jour',
  )
  for (const historical of [false, true]) {
    const result = parse(workbook, 'aep-zre', 'xlsx', historical)
    assert.equal(result.series.length, 1, JSON.stringify(result.errors))
    assert.equal(result.nativeColumns?.length, 3)
    assert.deepEqual(
      readHistoricalReunionColumns(
        XLSX.write(workbook, {type: 'buffer', bookType: 'xlsx'}) as Buffer,
      ),
      result.nativeColumns,
    )
    assert.deepEqual(result.nativeColumns?.[0], {
      sheet: 'Data | T=autre',
      column: 3,
      originalParameter: 'volume prélevé',
      originalValueType: 'valeur brute',
      frequency: '1 mois',
      unit: 'm³',
      detailPointSuivi: 'Compteur amont',
      profondeur: '0',
      dateDebut: '2026-09-01',
      dateFin: '2026-09-30',
      commentaire: 'Suivi A',
      hasValues: true,
    })
    assert.equal(result.nativeColumns?.[1].commentaire, 'Sans mesure')
    assert.equal(result.nativeColumns?.[1].hasValues, false)
    assert.equal(
      result.nativeColumns?.[2].commentaire,
      'Relève terrain mensuelle',
    )
    assert.equal(result.nativeColumns?.[2].hasValues, false)
    assert.ok(
      !JSON.stringify(getReunionDiagnostics(result)).includes('Suivi A'),
    )
  }
})

function camion(values: unknown[][]): WorkBook {
  const workbook = XLSX.utils.book_new()
  XLSX.utils.book_append_sheet(
    workbook,
    XLSX.utils.aoa_to_sheet([
      [],
      [],
      [
        'Date',
        '412 Riv. St Denis La Colline',
        '413 Rav. à Jacques (La Montagne)',
      ],
      ...values,
    ]),
    'Volumes',
  )
  return workbook
}

void test('reconnaît les formats Réunion et les inscrit au registre', () => {
  for (const code of [
    'camion-citerne',
    'reunion-camion-citerne',
    'reunion_camion_citerne',
    'aep-zre',
    'icpe-hors-zre',
    'reunion-multi-param',
    'reunion_multi_param',
  ]) {
    const connector = resolveConnectorName(code)
    assert.equal(connector, reunionConnectorName(code))
    assert.ok(connectorRegistry.has(connector!))
  }
})
void test('les apostrophes finales des heures ne changent pas les instants', () => {
  const result = parse(
    multi(
      [
        {
          parameter: 'débit prélevé',
          unit: 'm3/h',
          frequency: '15 minutes',
          values: ['12.5'],
        },
      ],
      ["01/02/2024'"],
      ['0:6:29.123’'],
    ),
  )
  assert.equal(result.errors.length, 0)
  assert.equal(result.series[0].data[0].periodStart, '2024-01-31T20:06:29.123Z')
  assert.equal(result.series[0].data[0].metadata.rawTime, '0:6:29.123’')
  assert.equal(reunionTime("24:00'"), undefined)
  assert.equal(reunionTime("12:00'junk"), undefined)
})
void test('jour et mois avec ou sans zéro initial restent strictement en ordre français', () => {
  for (const date of [
    "06/9/2026'",
    '6/09/2026’',
    '06/09/2026',
    '6/9/2026',
    '06/9/2026 07:21:29',
  ])
    assert.equal(reunionDate(date), '2026-09-06')
  assert.equal(reunionDate('29/2/2024'), '2024-02-29')
  for (const invalid of [
    '29/2/2026',
    '31/4/2026',
    '0/09/2026',
    '06/0/2026',
    '09/13/2026',
    '98/9/2024',
    '118/9/2024',
    '8,0/9/2024',
    '06/9/26',
    '06/9/2026 texte',
  ])
    assert.equal(reunionDate(invalid), undefined, invalid)
  const workbook = multi(
    [
      {
        parameter: 'température',
        unit: '°C',
        frequency: '15 minutes',
        values: [19, 20],
      },
    ],
    ["6/9/2026'", "06/9/2026'"],
    ['7:06:29', '7:21:29'],
  )
  for (const historical of [false, true]) {
    const result = parse(workbook, 'aep-zre', 'xlsx', historical)
    assert.deepEqual(result.errors, [])
    assert.deepEqual(
      result.series[0].data.map((v) => [v.date, v.value, v.metadata.rawDate]),
      [
        ['2026-09-06T03:06:29.000Z', '19', "6/9/2026'"],
        ['2026-09-06T03:21:29.000Z', '20', "06/9/2026'"],
      ],
    )
  }
})

void test('les noms d’onglets ODS avec underscores gardent le point et les contrôles d’unité', () => {
  const workbook = multi([
    {parameter: 'volume prélevé', unit: 'm3', values: ['12']},
    {parameter: 'débit prélevé', unit: 'm3', values: ['13']},
  ])
  workbook.SheetNames = workbook.SheetNames.map((name) => {
    const renamed = name.replaceAll(' ', '_')
    workbook.Sheets[renamed] = workbook.Sheets[name]
    delete workbook.Sheets[name]
    return renamed
  })
  const result = parse(workbook, 'aep-zre', 'ods')
  assert.equal(result.series[0].pointPrelevement, 'reunion:DEP-974:point:412')
  assert.equal(result.series[0].data[0].value, '12')
  assert.deepEqual(
    result.errors.map((issue) => issue.code),
    ['INVALID_UNIT'],
  )
})
void test('l’historique conserve les mesures instantanées horodatées à fréquence autre', () => {
  const result = parse(
    multi(
      [
        {
          parameter: 'débit prélevé',
          unit: 'm3/h',
          frequency: 'autre',
          values: ['12.5', '13'],
        },
        {
          parameter: 'volume prélevé',
          unit: 'm3',
          frequency: 'autre',
          values: ['8', '9'],
        },
        {
          parameter: 'débit prélevé',
          unit: 'm3/h',
          frequency: 'autre',
          nature: 'moyenne',
          values: ['1', '2'],
        },
      ],
      ['01/02/2024', '02/02/2024'],
      ['00:06:29', ''],
    ),
    'aep-zre',
    'xlsx',
    true,
  )
  assert.equal(result.series.length, 1)
  assert.equal(result.series[0].frequency, 'irregular')
  assert.equal(result.series[0].data.length, 1)
  assert.equal(
    result.series[0].data[0].periodStart,
    result.series[0].data[0].periodEnd,
  )
  assert.equal(
    result.errors.filter((issue) => issue.code === 'INVALID_FREQUENCY').length,
    3,
  )
  assert.equal(
    result.errors.filter((issue) => issue.code === 'INVALID_TIME').length,
    1,
  )
})
void test('des bornes inversées ne masquent pas les dates explicites mais les bornes valides restent contrôlées', () => {
  const workbook = multi([
    {parameter: 'volume prélevé', unit: 'm3', frequency: 'jour', values: ['8']},
  ])
  const sheet = workbook.Sheets['Data | T=autre']
  sheet.C8 = {t: 's', v: '01/02/2024'}
  sheet.C9 = {t: 's', v: '01/01/2024'}
  const invalid = parse(workbook)
  assert.equal(invalid.series[0].data[0].value, '8')
  assert.deepEqual(
    invalid.errors.map((issue) => [issue.code, issue.severity]),
    [['INVALID_METADATA_DATES', 'error']],
  )
  sheet.C8 = {t: 's', v: '01/03/2024'}
  sheet.C9 = {t: 's', v: '31/03/2024'}
  const valid = parse(workbook)
  assert.equal(valid.series.length, 0)
  assert.equal(valid.errors[0].code, 'DATE_OUTSIDE_METADATA')
})
void test('le volume mensuel reste une période native, même en février bissextile', () => {
  const result = parse(
    multi([
      {
        parameter: 'volume prélevé',
        unit: 'm3',
        values: ['1234,123456789012345'],
      },
    ]),
  )
  assert.equal(result.errors.length, 0)
  assert.equal(result.series.length, 1)
  const [series] = result.series
  assert.equal(series.pointPrelevement, 'reunion:DEP-974:point:412')
  assert.equal(series.autoCalculateVolumes, false)
  assert.equal(series.unit, 'm³')
  assert.equal(series.valueType, 'cumulative')
  assert.equal(series.data.length, 1)
  assert.deepEqual(series.data[0], {
    date: '2024-01-31T20:00:00.000Z',
    periodStart: '2024-01-31T20:00:00.000Z',
    periodEnd: '2024-02-29T20:00:00.000Z',
    value: '1234.123456789012345',
    remark: 'Remarque synthétique',
    metadata: {
      row: 13,
      cell: 'C13',
      rawValue: '1234,123456789012345',
      rawDate: '01/02/2024',
      rawTime: '00:00:00',
    },
  })
})
void test('les relevés conservent les secondes et millisecondes en UTC+4, sans durée artificielle', () => {
  const result = parse(
    multi(
      [
        {
          parameter: 'relevé d’index de compteur',
          unit: 'm³',
          frequency: '1 seconde',
          values: ['100.123456789012345', '101'],
        },
      ],
      ['25/10/2026', '25/10/2026'],
      ['02:03:04.567', '02:03:05.567'],
    ),
  )
  assert.equal(result.errors.length, 0)
  const [first, second] = result.series[0].data
  assert.equal(first.date, '2026-10-24T22:03:04.567Z')
  assert.equal(first.periodEnd, first.periodStart)
  assert.equal(second.date, '2026-10-24T22:03:05.567Z')
  assert.equal(first.value, '100.123456789012345')
})
void test('les 15 paramètres et leurs unités natives restent distincts', () => {
  for (const [parameter, config] of Object.entries(reunionParameters)) {
    for (const [unit, bounds] of Object.entries(config.units)) {
      const value = Math.max(bounds.min ?? 0, 4)
      const result = parse(multi([{parameter, unit, values: [String(value)]}]))
      assert.equal(result.errors.length, 0, parameter)
      assert.equal(result.series[0].parameter, parameter)
      assert.equal(result.series[0].unit, unit)
      assert.equal(result.series[0].data[0].value, String(value))
    }
  }
  assert.equal(Object.keys(reunionParameters).length, 15)
})
void test('le camion garde les cellules valides et signale précisément les erreurs', () => {
  const result = parse(
    camion([
      ['01/07/2026', '10,25', 'invalide'],
      ['02/07/2026', -1, 0],
      ['date invalide', 3, 4],
    ]),
    'camion-citerne',
  )
  assert.equal(result.series.length, 2)
  assert.deepEqual(
    result.series.map((series) => series.data.map((value) => value.value)),
    [['10.25'], ['0']],
  )
  assert.equal(
    result.errors.filter((error) => error.code === 'INVALID_VALUE').length,
    2,
  )
  assert.equal(
    result.errors.filter((error) => error.code === 'INVALID_DATE').length,
    1,
  )
  assert.equal(result.errors[0].filename, 'fixture.xlsx')
  assert.equal(result.errors[0].fileId, 'fixture-id')
  assert.equal(result.series[0].data[0].periodStart, '2026-06-30T20:00:00.000Z')
  assert.equal(result.series[0].data[0].periodEnd, '2026-07-01T20:00:00.000Z')
  assert.equal(result.series[0].frequency, '1 day')
})
void test('le camion conserve un cumul unique nul sur la période inclusive explicite', () => {
  for (const rawDate of [
    '01/12/2025 au 19/12/2025',
    ' 1/12/2025\u00a0AU\u202f19/12/2025 ',
    '01/12/2025au19/12/2025',
  ]) {
    const result = parse(camion([[rawDate, 0]]), 'camion-citerne')
    assert.deepEqual(result.errors, [])
    assert.equal(result.series.length, 1)
    const [series] = result.series
    assert.equal(series.frequency, 'irregular')
    assert.equal(series.valueType, 'cumulative')
    assert.equal(series.data.length, 1)
    assert.equal(series.minDate, '2025-11-30T20:00:00.000Z')
    assert.equal(series.maxDate, '2025-12-19T20:00:00.000Z')
    assert.deepEqual(series.data[0], {
      date: series.minDate,
      periodStart: series.minDate,
      periodEnd: series.maxDate,
      value: '0',
      metadata: {row: 4, cell: 'B4', rawValue: '0', rawDate: rawDate.trim()},
    })
  }
})
void test('les périodes camion invalides, inversées ou absentes ne remplacent pas les dates quotidiennes', () => {
  const invalidDates = [
    '31/02/2025 au 02/03/2025',
    '01/12/2025 au 32/12/2025',
    '19/12/2025 au 01/12/2025',
    '01/12/2025 au',
    undefined,
  ]
  const result = parse(
    camion([
      ...invalidDates.map((date) => [date, 8]),
      ['20/12/2025', '1,234567890123456789'],
    ]),
    'camion-citerne',
  )
  assert.deepEqual(
    result.errors.map((error) => error.code),
    invalidDates.filter(Boolean).map(() => 'INVALID_DATE'),
  )
  const [series] = result.series
  assert.equal(series.frequency, '1 day')
  assert.equal(series.data.length, 1)
  assert.equal(series.data[0].value, '1.234567890123456789')
  assert.equal(series.data[0].periodStart, '2025-12-19T20:00:00.000Z')
  assert.equal(series.data[0].periodEnd, '2025-12-20T20:00:00.000Z')
})
void test('les périodes camion incluent le dernier jour et ignorent les changements d’heure métropolitains', () => {
  for (const [rawDate, start, end, days] of [
    ['28/02/2024 au 01/03/2024', '2024-02-27', '2024-03-01', 3],
    ['28/03/2026 au 30/03/2026', '2026-03-27', '2026-03-30', 3],
    ['24/10/2026 au 26/10/2026', '2026-10-23', '2026-10-26', 3],
    ['29/02/2024 au 29/02/2024', '2024-02-28', '2024-02-29', 1],
  ] as const) {
    const result = parse(camion([[rawDate, 10]]), 'camion-citerne')
    assert.deepEqual(result.errors, [])
    assert.equal(result.series[0].frequency, 'irregular')
    assert.equal(result.series[0].data.length, 1)
    const [value] = result.series[0].data
    assert.equal(value.periodStart, `${start}T20:00:00.000Z`)
    assert.equal(value.periodEnd, `${end}T20:00:00.000Z`)
    assert.equal(
      Date.parse(value.periodEnd) - Date.parse(value.periodStart),
      days * 86_400_000,
    )
  }
})
void test('une série camion mixte garde chaque période native et sa borne maximale', () => {
  const result = parse(
    camion([
      ['01/12/2025 au 19/12/2025', 10],
      ['10/12/2025', 2],
    ]),
    'camion-citerne',
  )
  assert.deepEqual(result.errors, [])
  const [series] = result.series
  assert.equal(series.frequency, 'irregular')
  assert.equal(series.maxDate, '2025-12-19T20:00:00.000Z')
  assert.deepEqual(
    series.data.map(({periodStart, periodEnd, value}) => ({
      periodStart,
      periodEnd,
      value,
    })),
    [
      {
        periodStart: '2025-11-30T20:00:00.000Z',
        periodEnd: '2025-12-19T20:00:00.000Z',
        value: '10',
      },
      {
        periodStart: '2025-12-09T20:00:00.000Z',
        periodEnd: '2025-12-10T20:00:00.000Z',
        value: '2',
      },
    ],
  )
})
void test('les valeurs hors bornes et les heures manquantes ne bloquent pas les autres valeurs', () => {
  const result = parse(
    multi(
      [
        {
          parameter: 'pH',
          unit: 'autre',
          frequency: 'minute',
          values: [7, 3, 8, 9],
        },
      ],
      ['01/01/2026', '01/01/2026', '01/01/2026', '31/02/2026'],
      ['12:00:00', '12:01:00', undefined, '12:03:00'],
    ),
  )
  assert.deepEqual(
    result.series[0].data.map((value) => value.value),
    ['7'],
  )
  assert.deepEqual(
    result.errors.map((error) => error.code),
    ['INVALID_DATE', 'INVALID_VALUE', 'INVALID_TIME'],
  )
})
void test('le camion signale chaque date répétée et ne comptabilise que la première valeur', () => {
  const result = parse(
    camion([
      ['01/01/2026', 1],
      ['01/01/2026', '1.00'],
      ['02/01/2026', 2],
      ['02/01/2026', 3],
      ['03/01/2026', 4],
    ]),
    'camion-citerne',
  )
  assert.deepEqual(
    result.series[0].data.map((value) => value.value),
    ['1', '2', '4'],
  )
  assert.equal(
    result.errors.filter((error) => error.code === 'DUPLICATE_IDENTICAL')
      .length,
    1,
  )
  assert.equal(
    result.errors.filter((error) => error.code === 'DUPLICATE_CONFLICT').length,
    1,
  )
  assert.deepEqual(
    result.errors
      .filter((error) => error.code === 'DUPLICATE_CONFLICT')
      .map((error) => error.rawValue),
    ['3'],
  )
  assert.deepEqual(
    result.errors
      .filter((e) => e.code === 'DUPLICATE_DATE' && e.severity === 'error')
      .map((e) => e.cell),
    ['A5', 'A7'],
  )
})
void test('les colonnes de points répétées ne sont pas additionnées arbitrairement', () => {
  const workbook = camion([['01/01/2026', 1, 2]])
  workbook.Sheets.Volumes.C3 = {t: 's', v: '412 Riv. St Denis La Colline'}
  const result = parse(workbook, 'camion-citerne')
  assert.equal(result.series.length, 0)
  assert.equal(
    result.errors.filter((error) => error.code === 'DUPLICATE_POINT_COLUMN')
      .length,
    2,
  )
})
void test('le suivi commun en B4 reste informatif sur chaque série, sans nouvelle mesure', () => {
  const workbook = multi([
    {parameter: 'volume restitué', unit: 'm3', values: [20]},
    {parameter: 'volume prélevé', unit: 'm3', values: [0]},
  ])
  const before = parse(workbook)
  assert.equal(before.series.length, 2)
  const sheet = workbook.Sheets['A LIRE']
  sheet['!ref'] = 'A1:B4'
  sheet.B4 = {t: 's', v: '413 | Deuxième captage\n414 | Troisième captage'}
  for (const historical of [false, true]) {
    const result = parse(workbook, 'aep-zre', 'xlsx', historical)
    assert.equal(result.series.length, 2)
    for (const [i, series] of result.series.entries()) {
      assert.equal(series.pointPrelevement, 'reunion:DEP-974:point:412')
      assert.equal(series.seriesKey, before.series[i].seriesKey)
      assert.deepEqual(series.data, before.series[i].data)
      assert.deepEqual(series.metadata.associatedPoints, [
        '413 | Deuxième captage',
        '414 | Troisième captage',
      ])
    }
  }
  delete sheet.B3
  const missing = parse(workbook)
  assert.equal(missing.series[0].pointPrelevement, '')
  assert.ok(missing.errors.some((e) => e.code === 'UNRESOLVED_POINT'))
})
void test('B4 accepte les listes et élimine les doublons et le point principal', () => {
  assert.deepEqual(
    reunionAssociatedPoints(
      '412 | Captage',
      'Sans numéro, 413 | A, 414 | B      415 | C;0413 | Bis\n412 | Nom',
    ),
    ['Sans numéro', '413 | A', '414 | B', '415 | C'],
  )
  for (const value of [undefined, '', 0, '0', '412 | Captage']) {
    assert.deepEqual(reunionAssociatedPoints('412 | Captage', value), [])
  }
})
void test('B5 complète chaque série sans remplacer le commentaire de la colonne ni celui du relevé', () => {
  const workbook = multi([
    {parameter: 'volume restitué', unit: 'm3', values: [20]},
    {parameter: 'volume prélevé', unit: 'm3', values: [0]},
  ])
  workbook.Sheets['Data | T=autre'].C10 = {t: 's', v: 'Sonde aval'}
  const sheet = workbook.Sheets['A LIRE']
  sheet['!ref'] = 'A1:B5'
  const before = parse(workbook)
  const operatingRemark = 'Pompe en panne.\nIntervention le 12.'
  sheet.B5 = {t: 's', v: `  ${operatingRemark}  `}
  for (const historical of [false, true]) {
    const result = parse(workbook, 'aep-zre', 'xlsx', historical)
    assert.equal(result.series.length, 2)
    for (const [i, series] of result.series.entries()) {
      assert.equal(series.metadata.operatingRemark, operatingRemark)
      assert.equal(series.metadata.commentaire, i === 0 ? 'Sonde aval' : '')
      assert.equal(series.seriesKey, before.series[i].seriesKey)
      assert.deepEqual(series.data, before.series[i].data)
      assert.equal(series.data[0].remark, 'Remarque synthétique')
    }
  }
  for (const cell of [
    {t: 's', v: '   '},
    {t: 'e', v: 7},
  ]) {
    sheet.B5 = cell
    assert.equal(parse(workbook).series[0].metadata.operatingRemark, undefined)
  }
})
void test('un PP manquant garde les valeurs pour association explicite', () => {
  const workbook = multi([
    {parameter: 'volume restitué', unit: 'm3', values: [20]},
  ])
  delete workbook.Sheets['A LIRE'].B3
  const result = parse(workbook)
  assert.equal(result.series.length, 1)
  assert.equal(result.series[0].pointPrelevement, '')
  assert.equal(result.errors[0].code, 'UNRESOLVED_POINT')
})
void test('les formats XLS et ODS restent acceptés', () => {
  for (const bookType of ['xls', 'ods'] as const) {
    const result = parse(
      multi(
        [
          {
            parameter: 'débit réservé',
            unit: 'm³/h',
            nature: 'moyenne',
            frequency: 'minute',
            values: [3.6],
          },
        ],
        ['01/01/2026'],
        ['12:00:30'],
      ),
      'aep-zre',
      bookType,
    )
    assert.equal(result.errors.length, 0, bookType)
    assert.equal(result.series[0].data[0].value, '3.6')
    assert.equal(result.series[0].data[0].periodEnd, '2026-01-01T08:01:30.000Z')
  }
})
void test('la clé de série est stable au rejeu et distincte entre pièces jointes', () => {
  const workbook = multi([{parameter: 'nitrates', unit: 'mg/L', values: [2]}])
  const buffer = XLSX.write(workbook, {
    type: 'buffer',
    bookType: 'xlsx',
  }) as Buffer
  const first = parseReunionFile({
    buffer,
    filename: 'one.xlsx',
    fileId: 'one',
    typeCode: 'aep-zre',
  })
  const replay = parseReunionFile({
    buffer,
    filename: 'renamed.xlsx',
    fileId: 'one',
    typeCode: 'aep-zre',
  })
  const other = parseReunionFile({
    buffer,
    filename: 'one.xlsx',
    fileId: 'two',
    typeCode: 'aep-zre',
  })
  assert.equal(first.series[0].seriesKey, replay.series[0].seriesKey)
  assert.notEqual(first.series[0].seriesKey, other.series[0].seriesKey)
})
void test('le transport de déclaration conserve les décimales natives et les pièces non tabulaires', async () => {
  const directory = await mkdtemp(
    path.join(os.tmpdir(), 'reunion-parser-test-'),
  )
  try {
    const file = path.join(directory, 'synthetic.xlsx')
    await writeFile(
      file,
      XLSX.write(
        multi([
          {parameter: 'autre', unit: 'autre', values: ['0.123456789012345']},
        ]),
        {type: 'buffer', bookType: 'xlsx'},
      ) as Buffer,
    )
    const attachment = path.join(directory, 'synthetic.pdf')
    await writeFile(attachment, 'synthetic')
    const result = await runConnectorForDeclaration({
      declaration: {
        id: 'synthetic',
        type: 'aep-zre',
        declarantUserId: 'synthetic-user',
        files: [],
        points: [],
      },
      localFiles: [
        {
          id: 'data-file',
          type: 'aep-zre',
          filename: 'synthetic.xlsx',
          url: 'unused',
          localPath: file,
        },
        {
          id: 'attachment',
          type: 'aep-zre',
          filename: 'synthetic.pdf',
          url: 'unused',
          localPath: attachment,
        },
      ],
    })
    assert.equal(result.data?.nativeTemporal, true)
    assert.equal(result.data?.series[0].data[0].value, '0.123456789012345')
    assert.equal(result.errors.length, 1)
    assert.equal((result.errors[0] as {code: string}).code, 'ATTACHMENT_ONLY')
  } finally {
    await rm(directory, {recursive: true, force: true})
  }
})
void test('une déclaration avec seulement des erreurs conserve son enveloppe native', async () => {
  const result = await runConnectorForDeclaration({
    declaration: {
      id: 'synthetic',
      type: 'camion-citerne',
      declarantUserId: 'synthetic-user',
      files: [],
      points: [],
    },
    localFiles: [
      {
        id: 'missing',
        type: 'camion-citerne',
        filename: 'missing.xlsx',
        url: 'unused',
        localPath: '/nonexistent/synthetic-reunion-file.xlsx',
      },
    ],
  })
  assert.equal(result.data?.nativeTemporal, true)
  assert.deepEqual(result.data?.series, [])
  assert.equal(result.errors.length, 1)
})
void test('les utilitaires normalisent sans perte les décimales et acceptent les dates françaises', () => {
  assert.equal(reunionDecimal('1 234,000000000000001'), '1234.000000000000001')
  assert.equal(reunionDecimal('-1.25e-15'), '-0.00000000000000125')
  assert.equal(reunionDecimal('0'), '0')
  assert.equal(reunionDecimal('-0,00'), '0')
  assert.equal(reunionDecimal('1,2,3'), undefined)
  assert.equal(reunionDate('lundi 12 février 2024'), '2024-02-12')
  assert.equal(reunionDate('31/02/2024'), undefined)
  assert.equal(reunionDate(1, true), '1904-01-02')
  assert.equal(reunionTime(0), '00:00:00.000')
  assert.equal(reunionTime(45846.5), '12:00:00.000')
  assert.equal(reunionTime('24:00'), undefined)
  assert.equal(reunionFrequency('1 année'), '1 year')
  assert.equal(reunionFrequency('15 min'), '15 minutes')
})

void test('B3 vide ou nul bloque, un code illisible laisse le point à associer', () => {
  const workbook = multi([
    {parameter: 'volume prélevé', unit: 'm³', values: [1]},
  ])
  const meta = workbook.Sheets['A LIRE']
  for (const raw of ['', '0', '0 - inconnu', '000 | test']) {
    meta.B3 = {t: 's', v: raw}
    assert.deepEqual(
      parse(workbook).errors.map((e) => [e.code, e.severity, e.cell]),
      [['UNRESOLVED_POINT', 'error', 'B3']],
    )
  }
  meta.B3 = {t: 's', v: 'intitulé inconnu'}
  const result = parse(workbook)
  assert.deepEqual(
    result.errors.map((e) => [e.code, e.severity]),
    [['UNRESOLVED_POINT', 'warning']],
  )
  assert.equal(result.series[0].pointPrelevement, '')
  assert.equal(result.series[0].metadata.originalPoint, 'intitulé inconnu')
  workbook.SheetNames.shift()
  assert.equal(parse(workbook).errors[0].code, 'MISSING_METADATA')
})

void test('le détail du suivi et la profondeur distinguent les paramètres y compris entre onglets', () => {
  const column = {
    parameter: 'niveau piézométrique',
    unit: 'm NGR',
    values: [-2],
  }
  const workbook = multi([
    column,
    {...column, parameter: 'niveau d’eau', frequency: 'jour'},
  ])
  const sheet = workbook.Sheets['Data | T=autre']
  sheet.C7 = {t: 's', v: '10,0'}
  sheet.D7 = {t: 'n', v: 10}
  assert.deepEqual(
    parse(workbook).errors.map((e) => [e.code, e.severity, e.cell]),
    [['DUPLICATE_PARAMETER', 'error', 'D2']],
  )
  sheet.D7 = {t: 'n', v: 20}
  assert.deepEqual(parse(workbook).errors, [])
  sheet.D7 = {t: 'n', v: 10}
  sheet.D6 = {t: 's', v: 'Aval'}
  assert.deepEqual(parse(workbook).errors, [])
  const second = multi([{...column, frequency: 'jour'}]).Sheets[
    'Data | T=autre'
  ]
  second.C6 = {t: 's', v: ' AVAL '}
  second.C7 = {t: 's', v: '10'}
  XLSX.utils.book_append_sheet(workbook, second, 'Data | T= 1 jour')
  assert.deepEqual(
    parse(workbook).errors.map((e) => [e.code, e.sheet]),
    [['DUPLICATE_PARAMETER', 'Data | T= 1 jour']],
  )
})

void test('compare le volume total et le débit moyen du même suivi sur une couverture identique', () => {
  for (const [volume, flow, expected] of [
    [0, 0, false],
    [0, 2, true],
    [1, 0, true],
    [1, 2, false],
  ] as const) {
    const workbook = multi([
      {parameter: 'volume prélevé', unit: 'm3', values: [volume]},
      {parameter: 'débit prélevé', unit: 'L/s', values: [flow]},
    ])
    assert.deepEqual(
      parse(workbook).errors.map((e) => e.code),
      expected ? ['INCONSISTENT_FLOW_VOLUME'] : [],
    )
    const sheet = workbook.Sheets['Data | T=autre']
    sheet.D6 = {t: 's', v: 'aval'}
    assert.deepEqual(parse(workbook).errors, [])
    delete sheet.D6
    sheet.D4 = {t: 's', v: 'jour'}
    assert.deepEqual(parse(workbook).errors, [])
  }
})

void test('un volume journalier est comparable à 24 débits horaires complets uniquement', () => {
  const workbook = multi([
    {parameter: 'volume prélevé', unit: 'm³', frequency: 'jour', values: [0]},
  ])
  const series = multi(
    [
      {
        parameter: 'débit prélevé',
        unit: 'L/s',
        values: Array<number>(24).fill(3),
        frequency: 'heure',
      },
    ],
    Array<string>(24).fill('01/02/2024'),
    Array.from({length: 24}, (_, i) => i + ':00'),
  ).Sheets['Data | T=autre']
  XLSX.utils.book_append_sheet(workbook, series, 'Data | T=1 heure')
  assert.deepEqual(
    parse(workbook).errors.map((e) => e.code),
    ['INCONSISTENT_FLOW_VOLUME'],
  )
  delete series.C20
  assert.deepEqual(parse(workbook).errors, [])
})

void test('les doublons de minute gardent la première ligne et listent toutes les suivantes', () => {
  const workbook = multi(
    [
      {
        parameter: 'débit prélevé',
        unit: 'L/s',
        frequency: '15 minutes',
        values: [1, 2, 1, 7],
      },
    ],
    Array<string>(4).fill('01/01/2026'),
    ['00:00:10', '00:00:20', '00:00:59', '02:37:01'],
  )
  const result = parse(workbook)
  assert.deepEqual(
    result.series[0].data.map((v) => v.value),
    ['1', '7'],
  )
  assert.deepEqual(
    result.errors.map((e) => [e.code, e.severity, e.cell]),
    [
      ['DUPLICATE_CONFLICT', 'warning', 'C14'],
      ['DUPLICATE_IDENTICAL', 'warning', 'C15'],
    ],
  )
  assert.equal(
    parse(workbook, 'aep-zre', 'xlsx', true).series[0].data.length,
    4,
  )
})

void test('les anomalies de date et de valeur restent localisées sans masquer les mesures historiques', () => {
  const workbook = multi(
    [
      {
        parameter: 'débit prélevé',
        unit: 'm³/h',
        frequency: 'jour',
        values: ['-5', '60000', '60001', 'Infinity'],
      },
    ],
    ['01/01/2026', '02/01/2026', '04/01/2026', '05/01/2026'],
  )
  const sheet = workbook.Sheets['Data | T=autre']
  sheet.C8 = {t: 's', v: '02/01/2026'}
  const result = parse(workbook)
  assert.deepEqual(
    result.series[0].data.map((v) => v.value),
    ['60000'],
  )
  assert.deepEqual(
    result.errors.map((e) => [e.code, e.cell]),
    [
      ['INVALID_VALUE', 'C13'],
      ['DATE_OUTSIDE_METADATA', 'A13'],
      ['INVALID_STEP', 'A15'],
      ['INVALID_VALUE', 'C15'],
      ['INVALID_VALUE', 'C16'],
    ],
  )
  const historic = parse(workbook, 'aep-zre', 'xlsx', true)
  assert.deepEqual(
    historic.series[0].data.map((v) => v.value),
    ['-5', '60000', '60001'],
  )
  assert.equal(historic.series[0].seriesKey, result.series[0].seriesKey)
  assert.deepEqual(
    getReunionDiagnostics(historic),
    getReunionDiagnostics(result),
  )
})

void test('l’en-tête et chaque métadonnée manquante sont signalés séparément', () => {
  const workbook = multi([
    {
      parameter: 'paramètre inconnu',
      unit: '',
      nature: '',
      frequency: 'semaine',
      values: [1],
    },
  ])
  const sheet = workbook.Sheets['Data | T=autre']
  delete sheet.D12
  delete sheet.D13
  sheet.A12 = {t: 's', v: 'jour'}
  sheet.B12 = {t: 's', v: 'minute'}
  const result = parse(workbook)
  assert.equal(
    result.errors.every((e) => e.severity === 'error'),
    true,
  )
  assert.deepEqual(result.errors.map((e) => e.cell).sort(), [
    'A12',
    'B12',
    'C2',
    'C3',
    'C4',
    'C5',
    'D12',
  ])
  assert.match(
    result.errors.find((e) => e.code === 'UNKNOWN_PARAMETER')!.message,
    /nitrates/,
  )
})

void test('seules les valeurs absentes sans remarque déclenchent un avertissement à partir de deux lignes', () => {
  const workbook = multi(
    [
      {
        parameter: 'température',
        unit: '°C',
        frequency: 'jour',
        values: [1, undefined, undefined],
      },
    ],
    ['01/02/2024', '02/02/2024', '03/02/2024'],
  )
  delete workbook.Sheets['Data | T=autre'].D14
  assert.deepEqual(
    parse(workbook).errors.map((e) => [e.code, e.cell, e.severity]),
    [['MISSING_REMARK', 'C14', 'warning']],
  )
  delete workbook.Sheets['Data | T=autre'].C2
  assert.deepEqual(
    parse(workbook).errors.map((e) => [e.code, e.severity]),
    [
      ['MISSING_PARAMETER', 'warning'],
      ['NO_DATA', 'error'],
    ],
  )
})

void test('les onglets de fréquence illisible sont signalés sans retirer les mesures lisibles', () => {
  for (const title of ['Data | T=', 'Data | T=typo']) {
    const workbook = multi([
      {parameter: 'pH', unit: 'autre', frequency: 'jour', values: [7]},
    ])
    workbook.SheetNames[1] = title
    workbook.Sheets[title] = workbook.Sheets['Data | T=autre']
    const result = parse(workbook)
    assert.deepEqual(
      result.errors.map((e) => [e.code, e.sheet]),
      [['INVALID_SHEET_FREQUENCY', title]],
    )
    assert.equal(result.series[0].data[0].value, '7')
    const history = parse(workbook, 'aep-zre', 'xlsx', true)
    assert.deepEqual(history.errors, [])
    assert.deepEqual(history.series, result.series)
  }
})

void test('une remarque sans en-tête reste un texte et le contrôle indique la bonne cellule', () => {
  const workbook = multi([{parameter: 'pH', unit: 'autre', values: [7]}])
  const sheet = workbook.Sheets['Data | T=autre']
  delete sheet.D12
  const result = parse(workbook)
  assert.deepEqual(
    result.errors.map((e) => [e.code, e.cell]),
    [['MISSING_REMARK_COLUMN', 'D12']],
  )
  assert.equal(result.series[0].data[0].remark, 'Remarque synthétique')
  const historical = parse(workbook, 'aep-zre', 'xlsx', true)
  assert.deepEqual(
    historical.errors.map((e) => [e.code, e.cell]),
    [
      ['MISSING_REMARK_COLUMN', 'E12'],
      ['MISSING_PARAMETER', 'D2'],
    ],
  )
  assert.equal(historical.series[0].data[0].remark, undefined)
})

void test('une colonne déclarée sans mesure demande une explication sans fabriquer de valeurs', () => {
  const workbook = multi(
    [
      {parameter: 'température', unit: '°C', frequency: 'jour', values: []},
      {parameter: 'pH', unit: 'autre', frequency: 'jour', values: [7, 8, 7]},
    ],
    ['01/01/2026', '02/01/2026', '03/01/2026'],
  )
  const sheet = workbook.Sheets['Data | T=autre']
  delete sheet.E13
  delete sheet.E14
  const result = parse(workbook)
  assert.deepEqual(
    result.errors.map((e) => [e.code, e.severity, e.cell]),
    [
      ['MISSING_REMARK', 'warning', 'C13'],
      ['MISSING_REMARK', 'warning', 'C14'],
    ],
  )
  assert.deepEqual(
    result.series.map((s) => s.parameter),
    ['pH'],
  )
  assert.deepEqual(
    result.series[0].data.map((v) => v.value),
    ['7', '8', '7'],
  )
  const history = parse(workbook, 'aep-zre', 'xlsx', true)
  assert.deepEqual(history.errors, [])
  assert.deepEqual(history.series, result.series)
})

void test('les onglets et colonnes ignorés ne créent pas de doublon avec une série valide', () => {
  const column = {
    parameter: 'température',
    unit: '°C',
    frequency: 'autre',
    values: [21],
  }
  const workbook = multi([column])
  const add = (name: string, frequency: string, value: number) => {
    const sheet = multi([{...column, frequency, values: [value]}]).Sheets[
      'Data | T=autre'
    ]
    XLSX.utils.book_append_sheet(workbook, sheet, name)
  }
  add('Data | T=1 minute', 'minute', 22)
  const rejected = parse(workbook)
  assert.deepEqual(
    rejected.errors.map((e) => [e.code, e.severity]),
    [
      ['INVALID_FREQUENCY', 'warning'],
      ['UNSUPPORTED_TAB', 'warning'],
      ['NO_DATA', 'error'],
    ],
  )
  add('Data | T=jour', 'jour', 23)
  add('Data | T=1 jour', 'jour', 24)
  const result = parse(workbook)
  assert.deepEqual(
    result.series.map((s) => s.data[0].value),
    ['23'],
  )
  assert.deepEqual(
    result.errors.map((e) => e.code),
    ['INVALID_FREQUENCY', 'UNSUPPORTED_TAB', 'DUPLICATE_FREQUENCY'],
  )
  assert.ok(result.errors.every((e) => e.severity === 'warning'))
  const history = parse(workbook, 'aep-zre', 'xlsx', true)
  assert.deepEqual(
    history.series.map((s) => s.data[0].value),
    ['21', '22', '23', '24'],
  )
  assert.equal(
    history.errors.filter((e) => e.code === 'DUPLICATE_PARAMETER').length,
    3,
  )
})

void test('le signe moins du modèle garde son sens selon les bornes du paramètre', () => {
  const workbook = multi([
    {parameter: 'niveau d’eau', unit: 'm NGR', values: ['−200']},
    {parameter: 'volume prélevé', unit: 'm³', values: ['−5']},
  ])
  const result = parse(workbook)
  assert.deepEqual(
    result.errors.map((e) => [e.code, e.cell]),
    [['INVALID_VALUE', 'D13']],
  )
  assert.equal(result.series[0].data[0].value, '-200')
  assert.equal(result.series[0].data[0].metadata.rawValue, '−200')
  const history = parse(workbook, 'aep-zre', 'xlsx', true)
  assert.equal(history.series.length, 0)
  assert.deepEqual(
    history.errors.map((e) => e.cell),
    ['C13', 'D13'],
  )
})

void test('le camion signale un volume sans intitulé après L et ignore les colonnes vides', () => {
  const workbook = camion([['01/02/2026', 3]])
  const sheet = workbook.Sheets.Volumes
  sheet.M4 = {t: 'n', v: 0}
  sheet['!ref'] = 'A1:O4'
  const result = parse(workbook, 'camion-citerne')
  assert.deepEqual(
    result.errors.map((e) => [e.code, e.cell]),
    [['INVALID_POINT_HEADER', 'M3']],
  )
  assert.equal(result.series[0].data[0].value, '3')
  const history = parse(workbook, 'camion-citerne', 'xlsx', true)
  assert.deepEqual(history.errors, [])
  assert.deepEqual(history.series, result.series)
  sheet.M3 = {t: 's', v: '423 Source des Allemands'}
  const valid = parse(workbook, 'camion-citerne')
  assert.deepEqual(valid.errors, [])
  assert.equal(valid.series[1].data[0].value, '0')
})

void test('les onglets ignorés et la fréquence autre génèrent des avertissements', () => {
  const workbook = multi([
    {parameter: 'température', unit: '°C', frequency: 'autre', values: [3]},
  ])
  const add = (name: string, parameter: string, frequency: string) => {
    const sheet = multi([{parameter, unit: 'm³', frequency, values: [1]}])
      .Sheets['Data | T=autre']
    XLSX.utils.book_append_sheet(workbook, sheet, name)
  }
  add('Data | T=1 minute', 'relevé d’index de compteur', '1 minute')
  add('Data | T=jour', 'volume prélevé', 'jour')
  add('Data | T= 1 jour', 'volume restitué', 'jour')
  const result = parse(workbook)
  assert.deepEqual(
    result.series.map((s) => s.parameter),
    ['volume prélevé'],
  )
  assert.deepEqual(
    result.errors.map((e) => e.code),
    ['INVALID_FREQUENCY', 'UNSUPPORTED_TAB', 'DUPLICATE_FREQUENCY'],
  )
  assert.equal(
    result.errors.every((e) => e.severity === 'warning'),
    true,
  )
  assert.equal(parse(workbook, 'aep-zre', 'xlsx', true).series.length, 4)
})

void test('aucun plafond de 50 diagnostics, chaque erreur comporte la cellule concernée', () => {
  const workbook = multi(
    [
      {
        parameter: 'volume prélevé',
        unit: 'm³',
        frequency: 'heure',
        values: Array<number>(60).fill(-1),
      },
    ],
    Array<string>(60).fill('01/01/2026'),
    Array.from({length: 60}, (_, i) => '00:' + i),
  )
  const result = getReunionDiagnostics(parse(workbook))
  assert.equal(result.errors.length, 60)
  assert.equal(result.errors.at(-1)?.cell, 'C72')
})

void test('camion-citerne contrôle les dates entre points, les zéros et les mesures historiques', () => {
  const workbook = camion([
    ['01/01/2026', 1],
    ['01/01/2026', undefined, 2],
    ['02/01/2026'],
    ['03/01/2026', 0],
    ['04/01/2026', '-5'],
  ])
  const result = parse(workbook, 'reunion_camion_citerne')
  assert.deepEqual(
    result.errors.map((e) => [e.code, e.cell]),
    [
      ['DUPLICATE_DATE', 'A5'],
      ['MISSING_VOLUMES', 'A6'],
      ['INVALID_VALUE', 'B8'],
      ['MISSING_VOLUMES', 'A8'],
    ],
  )
  const historical = parse(workbook, 'reunion_camion_citerne', 'xlsx', true)
  assert.deepEqual(
    historical.series[0].data.map((v) => v.value),
    ['1', '0', '-5'],
  )
  assert.deepEqual(
    historical.series[1].data.map((v) => v.value),
    ['2'],
  )
  assert.equal(parse(camion([]), 'camion-citerne').errors[0].code, 'NO_DATA')
})

void test('refuse un texte renommé en classeur', () => {
  const result = parseReunionFile({
    buffer: Buffer.from('Date,Volume'),
    filename: 'fichier.xlsx',
    typeCode: 'aep-zre',
  })
  assert.equal(result.errors[0].code, 'UNREADABLE_WORKBOOK')
})
