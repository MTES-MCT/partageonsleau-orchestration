import assert from 'node:assert/strict'
import {Buffer} from 'node:buffer'
import test from 'node:test'
import {parseReunionFile} from './connectors/reunion.js'
import type {ReunionParseError} from './connectors/reunion-types.js'
import XLSX from './connectors/xlsx.js'
import {validationReport} from './declaration-validation-report.js'

const zero = {t: 'n', v: 0, f: 'IF(1,0,1)'}
function parse(rows: unknown[][], historical = false) {
  const wb = XLSX.utils.book_new()
  XLSX.utils.book_append_sheet(
    wb,
    XLSX.utils.aoa_to_sheet([[], [], ['Point', '412 | Point synthétique']]),
    'A LIRE',
  )
  const data: unknown[][] = Array.from({length: 12}, () => [])
  data[1][2] = 'débit prélevé'
  data[2][2] = 'valeur brute'
  data[3][2] = '15 minutes'
  data[4][2] = 'm3/h'
  data[11] = ['Date', 'Heure', 'valeur_parametre_1', 'Remarque']
  data.push(['01/02/2024', 0, 0], ...rows)
  XLSX.utils.book_append_sheet(
    wb,
    XLSX.utils.aoa_to_sheet(data),
    'Data | T=autre',
  )
  return parseReunionFile({
    buffer: XLSX.write(wb, {type: 'buffer', bookType: 'xlsx'}) as Buffer,
    filename: 'test.xlsx',
    typeCode: 'reunion_multi_param',
    historical,
  })
}

void test('seules les formules de fin à zéro sans mesure ni remarque sont ignorées', () => {
  const base = parse([])
  const padded = parse([
    [zero, zero],
    ...Array.from({length: 1000}, () => [zero]),
  ])
  assert.deepEqual(padded, base)
  assert.equal(padded.series[0].data[0].value, '0')
  assert.equal(padded.series[0].data[0].periodStart, '2024-01-31T20:00:00.000Z')
  assert.ok(parse([[zero]], true).errors.some((e) => e.code === 'INVALID_DATE'))
  for (const row of [
    [0],
    [zero, 0],
    [zero, zero, 0],
    [zero, zero, zero],
    [zero, zero, 1],
    [zero, zero, undefined, 'Observation'],
    [zero, 0.5],
  ]) {
    assert.ok(
      parse([row]).errors.some(
        (e) => e.code === 'INVALID_DATE' && e.cell === 'A14',
      ),
    )
  }
  const internal = parse([[zero, zero], ['01/02/2024', '00:15:00', 3], [zero]])
  assert.deepEqual(
    internal.errors.filter((e) => e.code === 'INVALID_DATE').map((e) => e.cell),
    ['A14'],
  )
})

const warning: ReunionParseError = {
  code: 'MISSING_REMARK',
  severity: 'warning',
  message: 'Remarque absente',
  sheet: 'T',
  column: 3,
  filename: 'privé.xlsx',
  rawValue: 'privé',
}
void test('les petits rapports conservent les cellules, les grands comptent les occurrences', () => {
  const errors = Array.from({length: 5000}, (_, i) => ({
    ...warning,
    cell: 'C' + (i + 13),
    row: i + 13,
  }))
  assert.equal(
    validationReport({series: [], errors: errors.slice(0, 60)}).errors.length,
    60,
  )
  const report = validationReport({series: [], errors})
  assert.ok('compact' in report && report.compact)
  assert.equal(report.errors.length, 1)
  assert.equal(report.errors[0].cell, 'C13')
  assert.equal(report.errors[0].count, 5000)
  assert.ok(!JSON.stringify(report).includes('privé'))
})
void test('aucune erreur bloquante perdue quand le rapport dépasse le plafond', () => {
  const errors = Array.from({length: 2000}, (_, i) => ({
    ...warning,
    message: String(i) + 'ô'.repeat(500),
  }))
  const report = validationReport({
    series: [],
    errors: [
      ...errors,
      {
        ...warning,
        severity: 'error',
        code: 'INVALID_DATE',
        message: 'e'.repeat(30000),
      },
    ],
  })
  assert.ok('compact' in report && report.compact)
  assert.ok(Buffer.byteLength(JSON.stringify(report)) <= 24 * 1024)
  assert.equal(
    report.errors
      .filter((e) => e.severity === 'error')
      .reduce((n, e) => n + e.count, 0),
    1,
  )
  assert.equal(
    report.errors
      .filter((e) => e.severity === 'warning')
      .reduce((n, e) => n + e.count, 0),
    2000,
  )
})
