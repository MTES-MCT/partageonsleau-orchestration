import {createHash} from 'node:crypto'
import {readFile} from 'node:fs/promises'
import path from 'node:path'
import type {WorkBook, WorkSheet} from 'xlsx'
import {BaseConnector} from './base-connector.js'
import {
  SourceType,
  type ConnectorDiscoveryContext,
  type ConnectorRunContext,
  type ParsedPointPayload,
} from './types.js'
import type {
  NativeColumn,
  NativeSeries,
  NativeSeriesValue,
  ReunionParseError,
  ReunionParseResult,
} from './reunion-types.js'
import {
  reunionParameter,
  reunionParameters,
  reunionUnit,
} from './reunion-parameters.js'
import {
  normalizeReunionText,
  reunionCamionPeriod,
  reunionDate,
  reunionDecimal,
  reunionFrequency,
  reunionPeriod,
  reunionTime,
} from './reunion-values.js'
import XLSX from './xlsx.js'

export type ReunionFileInput = {
  buffer: Buffer
  filename: string
  fileId?: string
  typeCode: string
  /** Restricted to the offline DN import. Keep readable values and all diagnostics. */
  historical?: boolean
}
export const REUNION_PARSER_VERSION = '2.0.0'
export const REUNION_MAX_BYTES = 50_000_000
const CAMION_TYPES = [
  'camion-citerne',
  'reunion-camion-citerne',
  'reunion_camion_citerne',
]
const MULTI_TYPES = [
  'aep-zre',
  'icpe-hors-zre',
  'reunion-multi-param',
  'reunion_multi_param',
]
export function reunionConnectorName(type: string): string | undefined {
  if (CAMION_TYPES.includes(type)) return 'reunion_camion_citerne'
  if (MULTI_TYPES.includes(type)) return 'reunion_multi_param'
  return undefined
}

const camionPoints: Record<string, string> = {
  '412': 'Riv. St Denis La Colline',
  '413': 'Rav. à Jacques (La Montagne)',
  '414': 'Rav. Charpentier',
  '416': 'Ruisseau Emmanuel',
  '417': 'Petite riv St Jean',
  '418': 'Riv. Bras Panon',
  '419': 'Riv. des Galets',
  '420': 'Rav. Bernica',
  '421': 'Bras de la Plaine',
  '422': 'Riv. Des Remparts',
  '423': 'Source des Allemands',
}

function cellValue(sheet: WorkSheet, row: number, column: number): unknown {
  const cell = sheet[XLSX.utils.encode_cell({r: row - 1, c: column - 1})] as
    {v?: unknown; t?: string} | undefined
  return cell?.t === 'e' ? 'Erreur Excel' : cell?.v
}
function optionalNote(sheet: WorkSheet | undefined, address: 'B4' | 'B5') {
  const cell = sheet?.[address] as {v?: unknown; t?: string} | undefined
  return cell?.t === 'e' ? '' : text(cell?.v)
}
function text(value: unknown): string {
  if (value instanceof Date) return value.toISOString()
  return typeof value === 'string' ||
    typeof value === 'number' ||
    typeof value === 'boolean'
    ? String(value).trim()
    : ''
}
function isBlank(value: unknown): boolean {
  return text(value) === ''
}
// The template also uses the mathematical minus (U+2212). Preserve the
// original cell in the evidence and leave archived DN diagnostics untouched.
function measurementDecimal(input: ReunionFileInput, raw: unknown) {
  return reunionDecimal(
    !input.historical && typeof raw === 'string'
      ? raw.replace(/^\s*−/, '-')
      : raw,
  )
}
function sourcePoint(value: unknown): string | undefined {
  const match = /^(\d+)(?:\s*(?:[|-]|\s)\s*.*)?$/.exec(text(value))
  return match && !/^0+$/.test(match[1])
    ? `reunion:DEP-974:point:${BigInt(match[1]).toString()}`
    : undefined
}
// B4 documents a shared reading. Only B3 determines the owner of the
// series, even if the primary reference is missing or cannot be resolved.
export function reunionAssociatedPoints(
  primary: unknown,
  associated: unknown,
): string[] {
  const raw = text(associated)
  if (!raw) return []
  const seen = new Set([
    sourcePoint(primary) ?? normalizeReunionText(text(primary)),
  ])
  const labels: string[] = []
  for (const part of raw.split(
    /(?:[;\n\r]+|,\s*(?=\d+\s*\|)|(?<!\s)\s{2,}(?=\d+\s*\|))/u,
  )) {
    const label = part.trim().replace(/\s+/gu, ' ')
    if (!label || /^0+(?:\s*[|-].*)?$/.test(label)) continue
    const key = sourcePoint(label) ?? normalizeReunionText(label)
    if (seen.has(key)) continue
    seen.add(key)
    labels.push(label)
  }
  return labels
}
function seriesKey(
  input: ReunionFileInput,
  sheet: string,
  column: number,
): string {
  return createHash('sha256')
    .update(JSON.stringify([input.fileId ?? input.filename, sheet, column]))
    .digest('hex')
}

function makeIssue(
  input: ReunionFileInput,
  context: Partial<ReunionParseError>,
  code: string,
  message: string,
): ReunionParseError {
  return {
    filename: input.filename,
    ...(input.fileId && {fileId: input.fileId}),
    severity: 'error',
    code,
    message,
    ...context,
  }
}
function atCell(
  row: number,
  column: number,
): {row: number; column: number; cell: string} {
  return {
    row,
    column,
    cell: XLSX.utils.encode_cell({r: row - 1, c: column - 1}),
  }
}

/** DN keeps the original instants. New files follow the precision of the template. */
function duplicateKey(
  series: NativeSeries,
  value: NativeSeriesValue,
  input: ReunionFileInput,
): string {
  if (
    input.historical ||
    CAMION_TYPES.includes(input.typeCode) ||
    ['1 second', 'irregular'].includes(series.frequency)
  )
    return value.periodStart + '/' + value.periodEnd
  if (subDaily.has(series.frequency)) return value.periodStart.slice(0, 16)
  return value.metadata.localDay as string
}

function finishSeries(
  input: ReunionFileInput,
  series: NativeSeries,
  errors: ReunionParseError[],
): void {
  const seen = new Map<string, NativeSeriesValue>()
  for (const value of series.data) {
    const key = duplicateKey(series, value, input)
    delete value.metadata.localDay
    const first = seen.get(key)
    if (!first) {
      seen.set(key, value)
      continue
    }
    const identical = first.value === value.value
    errors.push(
      makeIssue(
        input,
        {
          sheet: text(series.metadata.sheet),
          seriesKey: series.seriesKey,
          ...atCell(value.metadata.row, Number(series.metadata.column)),
          rawValue: value.value,
          severity: 'warning',
        },
        identical ? 'DUPLICATE_IDENTICAL' : 'DUPLICATE_CONFLICT',
        `Doublon ignoré. La première mesure en ${first.metadata.cell} est conservée.`,
      ),
    )
  }
  series.data = [...seen.values()].sort((a, b) =>
    a.periodStart.localeCompare(b.periodStart),
  )
  series.minDate = series.data[0]?.periodStart ?? ''
  series.maxDate = series.data.reduce(
    (latest, value) => (value.periodEnd > latest ? value.periodEnd : latest),
    '',
  )
}
function newSeries(
  input: ReunionFileInput,
  sheet: string,
  column: number,
  point: string,
  parameter: string,
  unit: string,
  frequency: string,
  valueType: string,
): NativeSeries {
  return {
    nativeTemporal: true,
    seriesKey: seriesKey(input, sheet, column),
    pointPrelevement: point,
    parameter,
    unit,
    frequency,
    valueType,
    autoCalculateVolumes: false,
    minDate: '',
    maxDate: '',
    data: [],
    metadata: {
      timezone: 'Indian/Reunion',
      parser: reunionConnectorName(input.typeCode),
      parserVersion: REUNION_PARSER_VERSION,
      sourceFile: input.filename,
      ...(input.fileId && {fileId: input.fileId}),
      sheet,
      column,
    },
  }
}

function parseCamion(
  input: ReunionFileInput,
  workbook: WorkBook,
): ReunionParseResult {
  const result: ReunionParseResult = {series: [], errors: []}
  const sheetName = workbook.SheetNames[0]
  const sheet = workbook.Sheets[sheetName]
  if (!sheet?.['!ref']) {
    result.errors.push(
      makeIssue(
        input,
        {},
        'EMPTY_FILE',
        'Le fichier ne contient pas de données.',
      ),
    )
    return result
  }
  const range = XLSX.utils.decode_range(sheet['!ref'])
  if (normalizeReunionText(text(cellValue(sheet, 3, 1))) !== 'date') {
    result.errors.push(
      makeIssue(
        input,
        {sheet: sheetName, ...atCell(3, 1)},
        'INVALID_DATE_HEADER',
        'La colonne A3 doit contenir « Date ».',
      ),
    )
  }
  const pointColumns = new Map<string, number[]>()
  // The standard sheet ends at L. Extra formatted columns can extend to
  // XFD, so inspect only populated cells there, never the full rectangle.
  const extraColumns = new Set<number>()
  if (!input.historical && range.e.c >= 12) {
    for (const address in sheet) {
      if (!/^[A-Z]+\d+$/.test(address)) continue
      const {r, c} = XLSX.utils.decode_cell(address)
      if (c >= 12 && r >= 3 && !isBlank(cellValue(sheet, r + 1, c + 1)))
        extraColumns.add(c + 1)
    }
  }
  for (let col = 2; col <= range.e.c + 1; col++) {
    const header = text(cellValue(sheet, 3, col)).replaceAll(/\s+/g, ' ')
    if (
      !header &&
      (col > 12
        ? !extraColumns.has(col)
        : !hasValues(sheet, col, 4, range.e.r + 1))
    )
      continue
    const match = /^(\d{3}) (.+)$/.exec(header)
    if (
      !match ||
      !camionPoints[match[1]] ||
      normalizeReunionText(match[2]) !==
        normalizeReunionText(camionPoints[match[1]])
    ) {
      result.errors.push(
        makeIssue(
          input,
          {sheet: sheetName, ...atCell(3, col), rawValue: header},
          'INVALID_POINT_HEADER',
          match
            ? 'Le code et le nom du point doivent correspondre à un des onze points du modèle camion-citerne.'
            : 'Indiquez le code à trois chiffres, un espace puis le nom du point.',
        ),
      )
      continue
    }
    pointColumns.set(match[1], [...(pointColumns.get(match[1]) ?? []), col])
  }
  const columns = new Map<number, NativeSeries>()
  for (const [point, indices] of pointColumns) {
    if (indices.length > 1) {
      for (const column of indices)
        result.errors.push(
          makeIssue(
            input,
            {sheet: sheetName, ...atCell(3, column)},
            'DUPLICATE_POINT_COLUMN',
            `Le point ${point} — ${camionPoints[point]} figure dans plusieurs colonnes.`,
          ),
        )
      // With conflicting point headers no safe association can be inferred.
      continue
    }
    const column = indices[0]
    columns.set(
      column,
      newSeries(
        input,
        sheetName,
        column,
        `reunion:DEP-974:point:${point}`,
        'volume prélevé',
        'm³',
        '1 day',
        'cumulative',
      ),
    )
  }
  const seen = new Map<string, number>()
  for (let row = 4; row <= range.e.r + 1; row++) {
    const date = cellValue(sheet, row, 1)
    if (isBlank(date)) continue
    const period = reunionCamionPeriod(
      date,
      workbook.Workbook?.WBProps?.date1904 === true,
    )
    const location = {sheet: sheetName, ...atCell(row, 1), rawValue: text(date)}
    if (!period) {
      result.errors.push(
        makeIssue(
          input,
          location,
          'INVALID_DATE',
          'Date ou période de prélèvement invalide.',
        ),
      )
      continue
    }
    const key = period.periodStart + '/' + period.periodEnd
    const firstRow = seen.get(key)
    if (firstRow) {
      result.errors.push(
        makeIssue(
          input,
          location,
          'DUPLICATE_DATE',
          `La date figure déjà à la ligne ${firstRow}. Additionnez les volumes d’un même jour sur une seule ligne.`,
        ),
      )
    } else seen.set(key, row)
    let count = 0
    for (const [column, series] of columns) {
      const rawValue = cellValue(sheet, row, column)
      if (isBlank(rawValue)) continue
      const context = {
        sheet: sheetName,
        seriesKey: series.seriesKey,
        ...atCell(row, column),
        rawValue: text(rawValue),
      }
      const value = measurementDecimal(input, rawValue)
      if (
        value === undefined ||
        !Number.isFinite(Number(value)) ||
        Number(value) < 0
      ) {
        result.errors.push(
          makeIssue(
            input,
            context,
            'INVALID_VALUE',
            'Le volume doit être un nombre positif ou nul.',
          ),
        )
        if (
          !input.historical ||
          value === undefined ||
          !Number.isFinite(Number(value))
        )
          continue
      }
      count++
      if (period.frequency === 'irregular') series.frequency = 'irregular'
      series.data.push({
        date: period.date,
        periodStart: period.periodStart,
        periodEnd: period.periodEnd,
        value,
        metadata: {
          row,
          cell: context.cell,
          rawValue: text(rawValue),
          rawDate: text(date),
        },
      })
    }
    if (columns.size && !count)
      result.errors.push(
        makeIssue(
          input,
          location,
          'MISSING_VOLUMES',
          'Aucun volume valide pour cette date. Indiquez 0 si aucun prélèvement n’a eu lieu.',
        ),
      )
  }
  for (const series of columns.values()) {
    finishSeries(input, series, result.errors)
    if (series.data.length) result.series.push(series)
  }
  if (!seen.size || !columns.size)
    result.errors.push(
      makeIssue(
        input,
        {sheet: sheetName},
        'NO_DATA',
        'Le fichier ne contient aucune donnée datée exploitable à partir de la ligne 4.',
      ),
    )
  return result
}

function hasValues(
  sheet: WorkSheet,
  column: number,
  first: number,
  last: number,
) {
  for (let row = first; row <= last; row++)
    if (!isBlank(cellValue(sheet, row, column))) return true
  return false
}

const valueTypes: Record<string, string> = {
  'valeur brute': 'instantaneous',
  moyenne: 'average',
  minimum: 'minimum',
  maximum: 'maximum',
  mediane: 'median',
  "difference d'index": 'delta-index',
  autre: 'raw',
}
const subDaily = new Set([
  'instant',
  '1 second',
  '1 minute',
  '15 minutes',
  '1 hour',
  '6 hours',
])

const dailySteps = new Set(['1 day', '1 month', '1 quarter', '1 year'])
const regularTabs = new Set([
  '15 minutes',
  '1 hour',
  '1 day',
  '1 month',
  '1 quarter',
])
const otherTabs = new Set(['1 second', '1 minute', '1 year'])
const acceptedFrequencies = new Set([...regularTabs, ...otherTabs])

function trackingKey(detail: string, depth: string) {
  return JSON.stringify([
    normalizeReunionText(detail),
    normalizeReunionText(depth),
  ])
}

function checkFlowAndVolume(
  input: ReunionFileInput,
  result: ReunionParseResult,
) {
  // Compare only complete covers of the same interval on the same measuring device.
  // Never create a consumption period for a punctual flow value in the output.
  const key = (item: NativeSeries) =>
    trackingKey(
      text(item.metadata.detailPointSuivi),
      text(item.metadata.profondeur),
    )
  const volumes = result.series.filter((s) => s.parameter === 'volume prélevé')
  for (const flow of result.series) {
    if (
      flow.parameter !== 'débit prélevé' ||
      !acceptedFrequencies.has(flow.frequency)
    )
      continue
    for (const volume of volumes) {
      if (key(flow) !== key(volume) || flow.minDate !== volume.minDate) continue
      let previousEnd = flow.minDate
      let comparable = true
      for (const value of flow.data) {
        if (value.periodStart !== previousEnd) {
          comparable = false
          break
        }
        if (value.periodStart !== value.periodEnd) previousEnd = value.periodEnd
        else {
          const local = new Date(
            Date.parse(value.periodStart) + 14400000,
          ).toISOString()
          previousEnd = reunionPeriod(
            local.slice(0, 10),
            local.slice(11, 23),
            flow.frequency,
            false,
          ).periodEnd
        }
      }
      if (
        !comparable ||
        previousEnd !== volume.maxDate ||
        volume.data.some(
          (v, i) => i > 0 && volume.data[i - 1].periodEnd !== v.periodStart,
        )
      )
        continue
      // Both parameters are nonnegative. Their sum/mean is zero iff all values are zero.
      if (
        flow.data.some((v) => v.value.startsWith('-')) ||
        volume.data.some((v) => v.value.startsWith('-'))
      )
        continue
      if (
        flow.data.some((v) => v.value !== '0') !==
        volume.data.some((v) => v.value !== '0')
      ) {
        result.errors.push(
          makeIssue(
            input,
            {
              sheet: text(volume.metadata.sheet),
              seriesKey: volume.seriesKey,
              ...atCell(2, Number(volume.metadata.column)),
            },
            'INCONSISTENT_FLOW_VOLUME',
            'Le volume total et le débit moyen du même suivi sont incohérents sur cette période. Un seul des deux indique un prélèvement.',
          ),
        )
      }
    }
  }
}

// Some templates copy date/time formulas far beyond the last reading. Excel
// caches them as numeric zeros. Never ignore a reading (including 0), a note,
// a literal date, or a gap inside the data.
function isUnusedTemplateRow(sheet: WorkSheet, row: number): boolean {
  const date = sheet['A' + row] as {f?: string; v?: unknown} | undefined
  if (!date?.f || date.v !== 0) return false
  const time = sheet['B' + row] as {f?: string; v?: unknown} | undefined
  if (!isBlank(cellValue(sheet, row, 2)) && !(time?.f && time.v === 0))
    return false
  for (let col = 3; col <= 10; col++)
    if (!isBlank(cellValue(sheet, row, col))) return false
  return true
}

function collectMeasurements(
  sheet: WorkSheet,
  remarkColumn: number | undefined,
  trimTemplate: boolean,
) {
  // Some templates have styles on a million empty rows. Only inspect actual cells.
  const rows = new Set<number>(),
    columns = new Set<number>()
  for (const name in sheet) {
    if (!/^[A-J]\d+$/.test(name)) continue
    const row = Number(name.slice(1))
    if (row < 13) continue
    const col = name.charCodeAt(0) - 64
    if (isBlank(cellValue(sheet, row, col))) continue
    rows.add(row)
    if (col >= 3 && col <= 9 && col !== remarkColumn) columns.add(col)
  }
  const sortedRows = [...rows].sort((a, b) => a - b)
  if (trimTemplate) {
    while (sortedRows.length && isUnusedTemplateRow(sheet, sortedRows.at(-1)!))
      sortedRows.pop()
  }
  return {
    rows: sortedRows,
    columns: [...columns].sort((a, b) => a - b),
  }
}

function describeSheet(
  sheet: WorkSheet,
  sheetName: string,
  date1904: boolean,
  remarkColumn: number | undefined,
  measured: number[],
): NativeColumn[] {
  const descriptions: NativeColumn[] = []
  for (let column = 3; column <= 9; column++) {
    if (column === remarkColumn) continue
    const read = (row: number) => text(cellValue(sheet, row, column))
    const date = (row: number) =>
      reunionDate(cellValue(sheet, row, column), date1904) ?? read(row)
    const description = {
      sheet: sheetName,
      column,
      originalParameter: read(2),
      originalValueType: read(3),
      frequency: read(4),
      unit: read(5),
      detailPointSuivi: read(6),
      profondeur: read(7),
      dateDebut: date(8),
      dateFin: date(9),
      commentaire: read(10),
      hasValues: measured.includes(column),
    }
    // The model can prefill the frequency alone on unused columns.
    if (
      description.hasValues ||
      description.originalParameter ||
      description.originalValueType ||
      description.unit ||
      description.detailPointSuivi ||
      description.profondeur ||
      description.dateDebut ||
      description.dateFin ||
      description.commentaire
    )
      descriptions.push(description)
  }
  return descriptions
}

function dataSheets(workbook: WorkBook) {
  return workbook.SheetNames.filter((name) =>
    /^data\s*\|\s*t\s*=/i.test(normalizeReunionText(name).replaceAll('_', ' ')),
  )
}

/** Offline DN backfill. Do not construct, validate or publish new readings. */
export function readHistoricalReunionColumns(buffer: Buffer): NativeColumn[] {
  const workbook = XLSX.read(buffer, {
    type: 'buffer',
    cellDates: false,
    cellFormula: false,
    cellText: false,
    cellHTML: false,
  })
  const date1904 = workbook.Workbook?.WBProps?.date1904 === true
  return dataSheets(workbook).flatMap((name) => {
    const sheet = workbook.Sheets[name]
    let remarkColumn: number | undefined
    for (let col = 3; col <= 10; col++) {
      if (normalizeReunionText(text(cellValue(sheet, 12, col))) === 'remarque')
        remarkColumn = col
    }
    const {columns} = collectMeasurements(sheet, remarkColumn, false)
    return describeSheet(sheet, name, date1904, remarkColumn, columns)
  })
}

function parseMulti(
  input: ReunionFileInput,
  workbook: WorkBook,
): ReunionParseResult {
  const result: ReunionParseResult = {series: [], errors: []}
  const metadataName = workbook.SheetNames.find(
    (name) => normalizeReunionText(name).replaceAll('_', ' ') === 'a lire',
  )
  const metadataSheet = metadataName ? workbook.Sheets[metadataName] : undefined
  const rawPoint = metadataSheet ? cellValue(metadataSheet, 3, 2) : undefined
  const point = sourcePoint(rawPoint)
  const associatedPoints = reunionAssociatedPoints(
    rawPoint,
    optionalNote(metadataSheet, 'B4'),
  )
  const operatingRemark = optionalNote(metadataSheet, 'B5')
  if (!metadataName)
    result.errors.push(
      makeIssue(
        input,
        {},
        'MISSING_METADATA',
        'L’onglet « A LIRE » est manquant.',
      ),
    )
  else if (!point) {
    const empty =
      isBlank(rawPoint) ||
      reunionDecimal(rawPoint) === '0' ||
      /^0+\s*[|-]/.test(text(rawPoint))
    result.errors.push(
      makeIssue(
        input,
        {
          sheet: metadataName,
          ...atCell(3, 2),
          rawValue: text(rawPoint),
          severity: empty ? 'error' : 'warning',
        },
        'UNRESOLVED_POINT',
        empty
          ? 'Renseignez le point de prélèvement en B3.'
          : 'Le code du point est illisible. Le point sera à associer manuellement.',
      ),
    )
  }
  const sheetNames = dataSheets(workbook)
  if (!sheetNames.length)
    result.errors.push(
      makeIssue(input, {}, 'NO_DATA_SHEET', 'Aucun onglet Data | T=… trouvé.'),
    )
  const date1904 = workbook.Workbook?.WBProps?.date1904 === true
  const seenFrequencies = new Map<string, string>()
  const seenParameters = new Map<string, string>()
  for (const sheetName of sheetNames) {
    const sheet = workbook.Sheets[sheetName]
    let remarkColumn: number | undefined
    let lastParameterColumn = 2
    const namedColumns: number[] = []
    for (let col = 3; col <= 10; col++) {
      const header = normalizeReunionText(text(cellValue(sheet, 12, col)))
      if (header === 'remarque') remarkColumn = col
      if (!input.historical && col <= 9) {
        const name = text(cellValue(sheet, 2, col))
        if (name) namedColumns.push(col)
        if (name || header.startsWith('valeur_parametre'))
          lastParameterColumn = col
      }
    }
    // A missing "Remarque" heading does not turn the comments below it
    // into an extra measurement column. Locate it from the model headings.
    const missingRemark = !remarkColumn || remarkColumn <= lastParameterColumn
    if (missingRemark && lastParameterColumn > 2)
      remarkColumn = lastParameterColumn + 1
    const {rows, columns} = collectMeasurements(
      sheet,
      remarkColumn,
      !input.historical && !date1904,
    )
    const descriptions = describeSheet(
      sheet,
      sheetName,
      date1904,
      remarkColumn,
      columns,
    )
    if (descriptions.length) (result.nativeColumns ??= []).push(...descriptions)
    if (!rows.length) continue
    const tabTitle = normalizeReunionText(
      sheetName.split('=').slice(1).join('=').replaceAll('_', ' '),
    )
    const declaredSheetFrequency = reunionFrequency(tabTitle)
    if (!input.historical && !declaredSheetFrequency && tabTitle !== 'autre')
      result.errors.push(
        makeIssue(
          input,
          {sheet: sheetName},
          'INVALID_SHEET_FREQUENCY',
          'Fréquence de l’onglet inconnue. Utilisez un onglet du modèle ou « Data | T=autre » et précisez la fréquence ligne 4.',
        ),
      )
    let ignored = false
    if (declaredSheetFrequency && otherTabs.has(declaredSheetFrequency)) {
      result.errors.push(
        makeIssue(
          input,
          {sheet: sheetName, severity: 'warning'},
          'UNSUPPORTED_TAB',
          'Utilisez l’onglet « Data | T=autre » et précisez la fréquence ligne 4. Cet onglet est ignoré lors des nouveaux dépôts.',
        ),
      )
      ignored = true
    }
    if (
      declaredSheetFrequency &&
      regularTabs.has(declaredSheetFrequency) &&
      columns.length
    ) {
      const first = seenFrequencies.get(declaredSheetFrequency)
      if (first) {
        result.errors.push(
          makeIssue(
            input,
            {sheet: sheetName, severity: 'warning'},
            'DUPLICATE_FREQUENCY',
            `Seul le premier onglet renseigné pour ce pas de temps (« ${first} ») est repris lors des nouveaux dépôts.`,
          ),
        )
        ignored = true
      } else seenFrequencies.set(declaredSheetFrequency, sheetName)
    }
    if (ignored && !input.historical) continue
    for (const [col, header] of [
      [1, 'date'],
      [2, 'heure'],
    ] as const)
      if (normalizeReunionText(text(cellValue(sheet, 12, col))) !== header)
        result.errors.push(
          makeIssue(
            input,
            {sheet: sheetName, ...atCell(12, col)},
            'INVALID_DATA_HEADER',
            `L’en-tête attendu est « ${header} ».`,
          ),
        )
    if (
      missingRemark ||
      !remarkColumn ||
      columns.some((col) => col > remarkColumn)
    )
      result.errors.push(
        makeIssue(
          input,
          {
            sheet: sheetName,
            ...atCell(
              12,
              Math.max(
                lastParameterColumn + 1,
                ...columns.map((col) => col + 1),
              ),
            ),
          },
          'MISSING_REMARK_COLUMN',
          'La ligne 12 doit comporter « Remarque » après les colonnes de mesures.',
        ),
      )
    const entries = rows.map((row) => {
      const rawDate = cellValue(sheet, row, 1),
        rawTime = cellValue(sheet, row, 2)
      const day = reunionDate(rawDate, date1904),
        time = reunionTime(rawTime)
      if (
        !day &&
        (!isBlank(rawDate) ||
          rows.length === 1 ||
          columns.some((col) => !isBlank(cellValue(sheet, row, col))))
      )
        result.errors.push(
          makeIssue(
            input,
            {sheet: sheetName, ...atCell(row, 1), rawValue: text(rawDate)},
            'INVALID_DATE',
            'Date de mesure absente ou invalide.',
          ),
        )
      if (!time && !isBlank(rawTime))
        result.errors.push(
          makeIssue(
            input,
            {sheet: sheetName, ...atCell(row, 2), rawValue: text(rawTime)},
            'INVALID_TIME',
            'Heure de mesure invalide.',
          ),
        )
      return {
        row,
        day,
        time,
        rawDate,
        rawTime,
        remark: remarkColumn ? text(cellValue(sheet, row, remarkColumn)) : '',
      }
    })
    // A declared parameter can have no values at all. It still needs an
    // explanation, but it does not reserve a series or a time interval.
    if (entries.length >= 2) {
      for (const column of namedColumns) {
        if (columns.includes(column)) continue
        for (const {row, remark} of entries)
          if (!remark)
            result.errors.push(
              makeIssue(
                input,
                {sheet: sheetName, ...atCell(row, column), severity: 'warning'},
                'MISSING_REMARK',
                'Ajoutez une remarque pour expliquer l’absence de valeur dans cette colonne.',
              ),
            )
      }
    }
    for (const column of columns) {
      const context = {
        sheet: sheetName,
        column,
        seriesKey: seriesKey(input, sheetName, column),
      }
      const originalParameter = text(cellValue(sheet, 2, column))
      const parameter = reunionParameter(originalParameter)
      const detail = text(cellValue(sheet, 6, column))
      const depthRaw = cellValue(sheet, 7, column)
      const depth = measurementDecimal(input, depthRaw)
      const tracking = trackingKey(detail, depth ?? text(depthRaw))
      const rawFrequency = text(cellValue(sheet, 4, column))
      const otherFrequency =
        tabTitle === 'autre' &&
        (!rawFrequency || normalizeReunionText(rawFrequency) === 'autre')
      if (parameter && (!otherFrequency || input.historical)) {
        const key = parameter + tracking,
          first = seenParameters.get(key)
        if (first)
          result.errors.push(
            makeIssue(
              input,
              {...context, ...atCell(2, column)},
              'DUPLICATE_PARAMETER',
              `Le paramètre « ${parameter} » figure déjà en ${first} pour ce même suivi et cette même profondeur.`,
            ),
          )
        else seenParameters.set(key, `${sheetName} (${atCell(2, column).cell})`)
      }
      if (!originalParameter) {
        result.errors.push(
          makeIssue(
            input,
            {...context, ...atCell(2, column), severity: 'warning'},
            'MISSING_PARAMETER',
            'Le paramètre n’est pas renseigné. Les mesures de cette colonne sont ignorées.',
          ),
        )
        continue
      }
      const header = normalizeReunionText(text(cellValue(sheet, 12, column)))
      if (!header.startsWith('valeur_parametre'))
        result.errors.push(
          makeIssue(
            input,
            {...context, ...atCell(12, column)},
            'INVALID_VALUE_HEADER',
            'En-tête de valeur modifié. Rétablissez le modèle d’origine.',
          ),
        )
      if (!parameter)
        result.errors.push(
          makeIssue(
            input,
            {...context, ...atCell(2, column), rawValue: originalParameter},
            'UNKNOWN_PARAMETER',
            `Paramètre inconnu. Valeurs autorisées — ${Object.keys(reunionParameters).join(', ')}.`,
          ),
        )
      const originalValueType = text(cellValue(sheet, 3, column))
      const originalType = Object.hasOwn(
        valueTypes,
        normalizeReunionText(originalValueType),
      )
        ? valueTypes[normalizeReunionText(originalValueType)]
        : undefined
      if (!originalType)
        result.errors.push(
          makeIssue(
            input,
            {...context, ...atCell(3, column), rawValue: originalValueType},
            'INVALID_VALUE_TYPE',
            'Précisez le type de mesure parmi valeur brute, minimum, maximum, moyenne, médiane, différence d’index et autre.',
          ),
        )
      const unitName = text(cellValue(sheet, 5, column)),
        unit = reunionUnit(unitName)
      const bounds =
        parameter && unit ? reunionParameters[parameter].units[unit] : undefined
      if (!unit || (parameter && !bounds))
        result.errors.push(
          makeIssue(
            input,
            {...context, ...atCell(5, column), rawValue: unitName},
            'INVALID_UNIT',
            parameter
              ? `Unité attendue pour « ${parameter} » — ${Object.keys(reunionParameters[parameter].units).join(' ou ')}.`
              : 'Unité absente ou non reconnue.',
          ),
        )
      const cumulative =
        parameter === 'volume prélevé' || parameter === 'volume restitué'
      let frequency = reunionFrequency(rawFrequency)
      if (!frequency || !acceptedFrequencies.has(frequency)) {
        result.errors.push(
          makeIssue(
            input,
            {
              ...context,
              ...atCell(4, column),
              rawValue: rawFrequency,
              severity: otherFrequency ? 'warning' : 'error',
            },
            'INVALID_FREQUENCY',
            otherFrequency
              ? 'Fréquence non précisée. La colonne sera ignorée lors des nouveaux dépôts.'
              : 'Précisez la fréquence parmi seconde, minute, quart d’heure, heure, jour, mois, trimestre et année.',
          ),
        )
        if (!input.historical) continue
        if (!frequency && originalType === 'instantaneous' && !cumulative)
          frequency = 'irregular'
      }
      if (
        declaredSheetFrequency &&
        frequency &&
        declaredSheetFrequency !== frequency
      )
        result.errors.push(
          makeIssue(
            input,
            {...context, ...atCell(4, column)},
            'FREQUENCY_MISMATCH',
            `La fréquence de la ligne 4 doit être celle de l’onglet (« ${tabTitle} »).`,
          ),
        )
      if (
        !parameter ||
        !unit ||
        !bounds ||
        !frequency ||
        (!originalType && !input.historical)
      )
        continue
      if (cumulative && frequency === 'instant') {
        result.errors.push(
          makeIssue(
            input,
            {...context, ...atCell(4, column)},
            'INVALID_VOLUME_PERIOD',
            'Le volume nécessite une période.',
          ),
        )
        continue
      }
      const series = newSeries(
        input,
        sheetName,
        column,
        point ?? '',
        parameter,
        unit,
        frequency,
        cumulative ? 'cumulative' : (originalType ?? 'raw'),
      )
      const startRaw = cellValue(sheet, 8, column),
        endRaw = cellValue(sheet, 9, column)
      const start = reunionDate(startRaw, date1904),
        end = reunionDate(endRaw, date1904)
      const reversed = Boolean(start && end && start > end)
      for (const [row, date, raw] of [
        [8, start, startRaw],
        [9, end, endRaw],
      ] as const) {
        if (!isBlank(raw) && !date)
          result.errors.push(
            makeIssue(
              input,
              {...context, ...atCell(row, column), rawValue: text(raw)},
              'INVALID_METADATA_DATES',
              `La date de ${row === 8 ? 'début' : 'fin'} du paramètre « ${parameter} » est invalide.`,
            ),
          )
      }
      if (reversed)
        result.errors.push(
          makeIssue(
            input,
            {...context, ...atCell(8, column)},
            'INVALID_METADATA_DATES',
            `La date de début du paramètre « ${parameter} » est postérieure à la date de fin.`,
          ),
        )
      if (!isBlank(depthRaw) && depth === undefined)
        result.errors.push(
          makeIssue(
            input,
            {
              ...context,
              ...atCell(7, column),
              rawValue: text(depthRaw),
              severity: 'warning',
            },
            'INVALID_DEPTH',
            'Profondeur invalide, conservée dans les métadonnées.',
          ),
        )
      series.metadata = {
        ...series.metadata,
        originalParameter,
        originalValueType,
        originalPoint: text(rawPoint),
        ...(associatedPoints.length > 0 && {associatedPoints}),
        ...(operatingRemark && {operatingRemark}),
        detailPointSuivi: detail,
        profondeur: depth ?? text(depthRaw),
        commentaire: text(cellValue(sheet, 10, column)),
        dateDebut: text(startRaw),
        dateFin: text(endRaw),
      }
      const punctual =
        !cumulative &&
        (originalType === 'instantaneous' ||
          parameter === 'relevé d’index de compteur' ||
          frequency === 'instant' ||
          !originalType)
      let previousDay: string | undefined
      const checkedDays = new Set<string>()
      for (const {row, day, time, rawDate, rawTime, remark} of entries) {
        const rawValue = cellValue(sheet, row, column)
        const cellContext = {
          ...context,
          ...atCell(row, column),
          rawValue: text(rawValue),
        }
        const value = measurementDecimal(input, rawValue)
        if (value === undefined && !remark && entries.length >= 2)
          result.errors.push(
            makeIssue(
              input,
              {...cellContext, severity: 'warning'},
              'MISSING_REMARK',
              `Ajoutez une remarque pour expliquer l’absence de valeur pour « ${parameter} ».`,
            ),
          )
        if (day && dailySteps.has(frequency) && !checkedDays.has(day)) {
          checkedDays.add(day)
          if (
            previousDay &&
            reunionPeriod(previousDay, '00:00:00.000', frequency, false)
              .periodEnd !== reunionMidnight(day)
          )
            result.errors.push(
              makeIssue(
                input,
                {...context, ...atCell(row, 1)},
                'INVALID_STEP',
                `L’écart entre les dates ne correspond pas à la fréquence « ${rawFrequency} » pour « ${parameter} ».`,
              ),
            )
          previousDay = day
        }
        if (isBlank(rawValue)) continue
        const hasNumber = value !== undefined && Number.isFinite(Number(value))
        const inRange =
          hasNumber &&
          (bounds.min === undefined || Number(value) >= bounds.min) &&
          (bounds.max === undefined || Number(value) <= bounds.max)
        if (!inRange) {
          const limits =
            bounds.min !== undefined && bounds.max !== undefined
              ? ` entre ${bounds.min} et ${bounds.max} ${unit}`
              : ''
          result.errors.push(
            makeIssue(
              input,
              cellContext,
              'INVALID_VALUE',
              `Valeur incorrecte pour « ${parameter} ». Indiquez un nombre fini${limits}.`,
            ),
          )
        }
        if (!day) continue
        if (!reversed && ((start && day < start) || (end && day > end))) {
          result.errors.push(
            makeIssue(
              input,
              {...context, ...atCell(row, 1)},
              'DATE_OUTSIDE_METADATA',
              `La date doit respecter la période du paramètre « ${parameter} » (${start ?? 'début non précisé'} au ${end ?? 'terme non précisé'}).`,
            ),
          )
          if (!input.historical) continue
        }
        if (
          !time &&
          (subDaily.has(frequency) ||
            frequency === 'irregular' ||
            !isBlank(rawTime))
        ) {
          if (isBlank(rawTime))
            result.errors.push(
              makeIssue(
                input,
                {...context, ...atCell(row, 2)},
                'INVALID_TIME',
                'Heure requise pour ce pas de temps.',
              ),
            )
          continue
        }
        if (!hasNumber || (!inRange && !input.historical)) continue
        series.data.push({
          ...reunionPeriod(day, time ?? '00:00:00.000', frequency, punctual),
          value,
          ...(remark && {remark}),
          metadata: {
            row,
            cell: cellContext.cell,
            rawValue: text(rawValue),
            rawDate: text(rawDate),
            rawTime: text(rawTime),
            localDay: day,
          },
        })
      }
      finishSeries(input, series, result.errors)
      if (series.data.length) result.series.push(series)
    }
  }
  checkFlowAndVolume(input, result)
  const needsDataError = input.historical
    ? result.errors.length === 0
    : result.errors.every((issue) => issue.severity === 'warning')
  if (!result.series.length && needsDataError)
    result.errors.push(
      makeIssue(input, {}, 'NO_DATA', 'Le fichier ne contient aucune valeur.'),
    )
  return result
}

function reunionMidnight(day: string) {
  return new Date(day + 'T00:00:00.000+04:00').toISOString()
}

/** Same public diagnostics for the signed HTTP check and DN migration. Never expose raw cell values. */
export function getReunionDiagnostics(result: ReunionParseResult) {
  return {
    version: REUNION_PARSER_VERSION,
    errors: result.errors.map(
      ({code, severity, message, sheet, row, column, cell}) => ({
        code,
        severity,
        message,
        sheet,
        row,
        column,
        cell,
      }),
    ),
  }
}

/** Pure parser, usable by the historical import without starting workers or network clients. */
export function parseReunionFile(input: ReunionFileInput): ReunionParseResult {
  if (!reunionConnectorName(input.typeCode))
    return {
      series: [],
      errors: [
        makeIssue(
          input,
          {},
          'UNSUPPORTED_FORMAT',
          'Format de déclaration Réunion non reconnu.',
        ),
      ],
    }
  if (!/\.(xlsx?|ods)$/i.test(input.filename))
    return {
      series: [],
      errors: [
        makeIssue(
          input,
          {severity: 'warning'},
          'ATTACHMENT_ONLY',
          'Pièce jointe conservée, sans analyse de données tabulaires.',
        ),
      ],
    }
  if (!input.historical && input.buffer.length > REUNION_MAX_BYTES)
    return {
      series: [],
      errors: [
        makeIssue(
          input,
          {},
          'FILE_TOO_LARGE',
          'Le fichier dépasse la limite de 50 Mo.',
        ),
      ],
    }
  let workbook: WorkBook
  try {
    workbook = XLSX.read(input.buffer, {
      type: 'buffer',
      cellDates: false,
      // Keep formula provenance for detecting unused rows. Nothing is evaluated.
      cellFormula: !input.historical && MULTI_TYPES.includes(input.typeCode),
      cellText: false,
      cellHTML: false,
    })
  } catch {
    return {
      series: [],
      errors: [
        makeIssue(
          input,
          {},
          'UNREADABLE_WORKBOOK',
          'Le classeur ne peut pas être lu.',
        ),
      ],
    }
  }
  // SheetJS also accepts plain text. A renamed CSV must not pass workbook checks.
  if (
    !input.historical &&
    workbook.bookType !== 'xlsx' &&
    workbook.bookType !== 'ods' &&
    input.buffer.subarray(0, 8).toString('hex') !== 'd0cf11e0a1b11ae1' &&
    input.buffer[0] !== 9
  )
    return {
      series: [],
      errors: [
        makeIssue(
          input,
          {},
          'UNREADABLE_WORKBOOK',
          'Fichier illisible ou incompatible. Utilisez un classeur XLS, XLSX ou ODS.',
        ),
      ],
    }
  if (!workbook.SheetNames.length)
    return {
      series: [],
      errors: [
        makeIssue(
          input,
          {},
          'EMPTY_FILE',
          'Le fichier ne contient aucune feuille.',
        ),
      ],
    }
  return CAMION_TYPES.includes(input.typeCode)
    ? parseCamion(input, workbook)
    : parseMulti(input, workbook)
}

/** Registry integration keeps native decimal series outside legacy numeric metrics. */
export class ReunionConnector extends BaseConnector<
  ReunionFileInput,
  ReunionParseResult
> {
  constructor(name: 'reunion_camion_citerne' | 'reunion_multi_param') {
    super(name)
  }
  protected async fetch(
    context: ConnectorRunContext,
  ): Promise<ReunionFileInput> {
    if (!context.sourceFile) throw new Error('Fichier Réunion manquant.')
    return {
      buffer: await readFile(context.sourceFile),
      filename:
        context.sourceFiles?.[0]?.filename ?? path.basename(context.sourceFile),
      typeCode: this.name,
    }
  }
  protected async parse(input: ReunionFileInput): Promise<ReunionParseResult> {
    return parseReunionFile(input)
  }
  protected async process(
    result: ReunionParseResult,
    context: ConnectorRunContext,
  ): Promise<ParsedPointPayload> {
    const nativeSeries = result.series.filter(
      (series) => series.pointPrelevement === context.sourcePointId,
    )
    return {
      id_point_de_prelevement: context.sourcePointId,
      source_type: SourceType.DECLARATION,
      source_metadata: {
        parser: this.name,
        parserVersion: REUNION_PARSER_VERSION,
      },
      min_date: undefined,
      max_date: undefined,
      metrics: [],
      nativeSeries,
      parsingErrors: result.errors,
    }
  }
  async discoverSourcePointIds(
    context: ConnectorDiscoveryContext,
  ): Promise<string[]> {
    if (!context.sourceFile) return []
    const result = parseReunionFile({
      buffer: await readFile(context.sourceFile),
      filename:
        context.sourceFiles?.[0]?.filename ?? path.basename(context.sourceFile),
      typeCode: this.name,
    })
    return [...new Set(result.series.map((series) => series.pointPrelevement))]
  }
}
