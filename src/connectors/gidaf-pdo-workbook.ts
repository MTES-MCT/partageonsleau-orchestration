import {unzipSync, zipSync} from 'fflate'
import type {WorkBook, CellObject} from 'xlsx'
import xlsx from './xlsx.js'

type Row = {number: number; values: unknown[]}
type GetColumn = (values: unknown[], key: string) => unknown
type Issue = {code: string; point: string; row: number}
type Period = {start: string; end: string}
type Flow = 'PRELEVEMENT' | 'REJET' | null
type Measure = Period & {
  type: 'index' | 'volume'
  value: number
  unit: 'm3'
  meter?: string
  dailyRatePeriod?: Period
}
type RawReading = {
  sourceRow: number
  parameter: string
  parameterCode: string
  unit: string
  value: string | number
  start?: string
  end?: string
  sourcePeriod?: string
  meter?: string
}
type Point = {
  name: string
  flowType: Flow
  nature: 'AEP' | 'NAPPE' | null
  waterBodyType: 'SOUTERRAIN' | 'SUPERFICIELLE' | 'TRANSITION' | null
  longitude: number | null
  latitude: number | null
  identifiers: Record<string, string>
  reliable: boolean
  detail: (RawReading & {reason: string})[]
  measures: (RawReading & Measure)[]
}

export type GidafPdoWorkbook = ReturnType<typeof parseGidafPdoWorkbook>

function text(value: unknown): string {
  if (value instanceof Date) return value.toISOString()
  return typeof value === 'string' || typeof value === 'number'
    ? String(value).trim()
    : ''
}

function label(value: unknown) {
  return text(value)
    .normalize('NFD')
    .replace(/\p{M}/gu, '')
    .toLowerCase()
    .replaceAll('’', "'")
    .replace(/\s+/gu, ' ')
    .replace(/:$/u, '')
    .trim()
}

const resultHeaders = [
  'Point de surveillance',
  'Période de mesure',
  'Nom du paramètre',
  'Code SANDRE du paramètre',
  'Résultat',
  'Unité',
]
const pointHeaders = [
  'Nom',
  'Type de point',
  'Longitude / Latitude (WGS84)',
  'Milieu',
]

function readRows(workbook: WorkBook, sheetName: string): Row[] {
  const sheet = workbook.Sheets[sheetName]
  if (!sheet) throw new Error(`Onglet GIDAF absent : ${sheetName}`)
  // Some PDO exports advertise A1:H1 although hundreds of rows actually follow.
  const rows = new Map<number, unknown[]>()
  for (const [address, entry] of Object.entries(sheet)) {
    if (address.startsWith('!')) continue
    const cell = entry as CellObject
    if (cell.t === 'z' || (cell.v == null && !cell.f)) continue
    const {r, c} = xlsx.utils.decode_cell(address)
    const values = rows.get(r) ?? []
    values[c] = cell.f || cell.t === 'e' ? null : cell.v
    rows.set(r, values)
  }
  return [...rows]
    .sort(([a], [b]) => a - b)
    .map(([number, values]) => ({number: number + 1, values}))
}

function columnIndexes(row: Row | undefined, required: string[]): GetColumn {
  if (!row) throw new Error(`En-tête GIDAF absent : ${required.join(', ')}`)
  const columns = new Map<string, number>()
  row.values.forEach((value, index) => {
    const name = label(value)
    if (!name) return
    if (columns.has(name)) throw new Error(`Colonne GIDAF en double : ${name}`)
    columns.set(name, index)
  })
  for (const name of required) {
    if (!columns.has(label(name)))
      throw new Error(`Colonne GIDAF absente : ${name}`)
  }
  return (values, name) => {
    const index = columns.get(label(name))
    return index === undefined ? undefined : values[index]
  }
}

function date(value: unknown) {
  if (value instanceof Date && Number.isFinite(value.getTime()))
    return value.toISOString().slice(0, 10)
  const input = text(value)
  const fr = /^(\d{2})\/(\d{2})\/(\d{4})$/u.exec(input)
  const iso = fr ? `${fr[3]}-${fr[2]}-${fr[1]}` : input
  if (!/^\d{4}-\d{2}-\d{2}$/u.test(iso)) return null
  const timestamp = Date.parse(iso)
  return Number.isFinite(timestamp) &&
    new Date(timestamp).toISOString().slice(0, 10) === iso
    ? iso
    : null
}

function dateRange(value: unknown) {
  const parts =
    typeof value === 'string'
      ? value
          .trim()
          .replace(/\s+/gu, ' ')
          .split(/ (?:à|au) /iu)
      : [value]
  const start = date(parts[0])
  const end = date(parts.at(-1))
  return parts.length <= 2 && start && end && start <= end ? {start, end} : null
}

function establishmentCode(value: unknown) {
  const digits = text(value)
  if (!/^\d{1,10}$/u.test(digits))
    throw new Error('Code établissement GIDAF invalide')
  return digits.padStart(10, '0')
}

function identity(rows: Row[], expected: {code: string; year: number}) {
  const metadata = new Map<string, unknown>()
  for (const {values} of rows) {
    const key = label(values[0])
    if (metadata.has(key))
      throw new Error(`Champ de synthèse GIDAF en double : ${key}`)
    metadata.set(key, values[1])
  }
  const code = establishmentCode(metadata.get('code etablissement'))
  if (code !== establishmentCode(expected.code))
    throw new Error(
      `Le code établissement du classeur GIDAF diffère du code demandé : ${code}`,
    )
  if (text(metadata.get('annee de declaration')) !== String(expected.year))
    throw new Error('L’année du classeur GIDAF diffère de l’année demandée')
  if (label(metadata.get('thematique')) !== 'consommation en eau')
    throw new Error('Thématique GIDAF inattendue')
  const siret = text(metadata.get('siret')) || null
  if (siret && !/^\d{14}$/u.test(siret))
    throw new Error('SIRET du classeur GIDAF invalide')
  const name = text(metadata.get("nom de l'etablissement"))
  if (!name) throw new Error('Nom de l’établissement GIDAF absent')
  return {code, siret, name}
}

function coordinates(value: unknown) {
  const parts = text(value)
    .split('/')
    .map((part) => part.trim().replace(',', '.'))
  if (
    parts.length !== 2 ||
    parts.some((part) => !/^-?\d+(?:\.\d+)?$/u.test(part))
  )
    return null
  const [longitude, latitude] = parts.map(Number)
  return Math.abs(longitude) <= 180 && Math.abs(latitude) <= 90
    ? {longitude, latitude}
    : null
}

function pointFromRow(values: unknown[], get: GetColumn, code: string) {
  const name = text(get(values, 'Nom'))
  const kind = label(get(values, 'Type de point'))
  const milieu = label(get(values, 'Milieu'))
  const flowType =
    kind === "point d'alimentation (amont)"
      ? 'PRELEVEMENT'
      : kind.startsWith('point de rejet ') && kind.endsWith('(aval)')
        ? 'REJET'
        : null
  const waterBodyType = milieu.startsWith('eaux souterraines')
    ? 'SOUTERRAIN'
    : milieu.startsWith('eaux superficielles')
      ? 'SUPERFICIELLE'
      : milieu.includes('transition')
        ? 'TRANSITION'
        : null
  const nature =
    milieu === 'eau potable (reseau aep)'
      ? 'AEP'
      : waterBodyType === 'SOUTERRAIN'
        ? 'NAPPE'
        : null
  const sandre = text(get(values, "Code SANDRE masse d'eau"))
  const bss = name.match(/\bBSS[0-9A-Z]{7}\b/giu)
  const identifiers: Point['identifiers'] = {codeAIOT: code}
  if (bss?.length === 1) identifiers.codeBSS = bss[0].toUpperCase()
  if (sandre) identifiers.codeSANDREMasseDEau = sandre
  const coordText = text(get(values, 'Longitude / Latitude (WGS84)'))
  const coord = coordinates(coordText)
  const point: Point = {
    name,
    flowType,
    nature,
    waterBodyType,
    longitude: coord?.longitude ?? null,
    latitude: coord?.latitude ?? null,
    identifiers,
    measures: [],
    detail: [],
    reliable: true,
  }
  return {point, invalidCoord: Boolean(coordText && !coord)}
}

const indexLabels = new Set([
  'index',
  "releve d'index",
  'index compteur',
  'index du compteur',
  "index du compteur d'eau",
  'index de compteur',
  "releve d'index du compteur",
  "releve d'index de compteur",
])
const withdrawalLabels = new Set(["volume d'eau preleve", 'volume preleve'])
const dischargeLabels = new Set(["volume d'eau rejete", 'volume rejete'])

function classify(
  name: string,
  code: string,
  flow: Flow,
  dailyAverage: boolean,
) {
  if (dailyAverage) {
    if (code !== '1552' || name !== 'volume moyen journalier')
      return 'PARAMETER_CONFLICT'
    return flow === 'REJET' ? 'DAILY_AVERAGE' : 'FLOW_CONFLICT'
  }
  if (code === '8266' && !withdrawalLabels.has(name))
    return 'PARAMETER_CONFLICT'
  if (withdrawalLabels.has(name))
    return flow === 'PRELEVEMENT' ? 'volume' : 'FLOW_CONFLICT'
  if (dischargeLabels.has(name))
    return flow === 'REJET' ? 'volume' : 'FLOW_CONFLICT'
  return indexLabels.has(name) ? 'index' : 'UNKNOWN_PARAMETER'
}

function numericResult(value: unknown) {
  if (typeof value === 'number') return Number.isFinite(value) ? value : null
  if (typeof value !== 'string') return null
  const numeric = value
    .trim()
    .replace(/[\u00a0\u202f ]/gu, '')
    .replace(',', '.')
  return /^\d+(?:\.\d+)?$/u.test(numeric) && Number.isFinite(Number(numeric))
    ? Number(numeric)
    : null
}

function block(point: Point, issues: Issue[], code: string, row: number) {
  point.reliable = false
  issues.push({code, point: point.name, row})
}

function addResult(
  {values, number}: Row,
  get: GetColumn,
  point: Point,
  year: number,
  issues: Issue[],
) {
  const parameter = text(get(values, 'Nom du paramètre'))
  const parameterCode = text(get(values, 'Code SANDRE du paramètre'))
  const cellValue = get(values, 'Résultat')
  const unit = text(get(values, 'Unité')).replaceAll('³', '3')
  const sourcePeriod = get(values, 'Période de mesure')
  const period = dateRange(sourcePeriod)
  const meter = text(get(values, 'Numéro de série du compteur')) || undefined
  const value = numericResult(cellValue)
  const raw = {
    sourceRow: number,
    parameter,
    parameterCode,
    unit,
    value: value ?? text(cellValue),
    ...(period ?? {sourcePeriod: text(sourcePeriod)}),
    ...(meter && {meter}),
  }
  const name = label(parameter)
  const dailyAverage =
    parameterCode === '1552' || name === 'volume moyen journalier'
  const type = classify(name, parameterCode, point.flowType, dailyAverage)
  if (type === 'index' && !meter) {
    point.detail.push({...raw, reason: 'MISSING_METER'})
    return
  }
  if (
    type === 'UNKNOWN_PARAMETER' ||
    (dailyAverage && point.flowType === 'PRELEVEMENT')
  ) {
    point.detail.push({...raw, reason: type})
    return
  }
  let reason
  if (type !== 'volume' && type !== 'index' && type !== 'DAILY_AVERAGE')
    reason = type
  else if (!period || (type === 'index' && period.start !== period.end))
    reason = 'INVALID_PERIOD'
  else if (
    !period.start.startsWith(`${year}-`) ||
    !period.end.startsWith(`${year}-`)
  )
    reason = 'OUTSIDE_YEAR'
  else if (unit !== (dailyAverage ? 'm3/j' : 'm3')) reason = 'UNSUPPORTED_UNIT'
  else if (value === null || value < 0) reason = 'INVALID_VALUE'
  else if (type === 'DAILY_AVERAGE') {
    point.detail.push({...raw, reason: 'DAILY_DISCHARGE_DISTRIBUTED'})
    const last = Date.parse(period.end)
    for (
      let timestamp = Date.parse(period.start);
      timestamp <= last;
      timestamp += 86_400_000
    ) {
      const day = new Date(timestamp).toISOString().slice(0, 10)
      point.measures.push({
        ...raw,
        type: 'volume',
        value,
        start: day,
        end: day,
        unit: 'm3',
        dailyRatePeriod: period,
      })
    }
    return
  } else {
    point.measures.push({...raw, type, value, ...period, unit: 'm3'})
    return
  }
  point.detail.push({...raw, reason})
  block(point, issues, reason, number)
}

function fullMonth({start, end}: Period) {
  if (!start.endsWith('-01') || start.slice(0, 7) !== end.slice(0, 7))
    return false
  const next = new Date(end)
  next.setUTCDate(next.getUTCDate() + 1)
  return next.getUTCDate() === 1
}

function compareSourcePeriods(a?: Period, b?: Period) {
  if (!a || !b) return Number(Boolean(a)) - Number(Boolean(b))
  const duration = (p: Period) => Date.parse(p.end) - Date.parse(p.start)
  return duration(a) - duration(b) || a.start.localeCompare(b.start)
}

function selectMeasures(point: Point, issues: Issue[]): Measure[] {
  const seen = new Map<string, number>()
  const last = new Map<string, Period>()
  const selected: Measure[] = []
  // Longer intervals sort first for an identical starting day, including month day 1.
  point.measures.sort(
    (a, b) =>
      a.start.localeCompare(b.start) ||
      b.end.localeCompare(a.end) ||
      compareSourcePeriods(a.dailyRatePeriod, b.dailyRatePeriod),
  )
  for (const measure of point.measures) {
    const {type, start, end, value, meter} = measure
    const series = JSON.stringify([type, meter])
    const key = JSON.stringify([series, start, end])
    const previous = last.get(series)
    if (seen.has(key)) {
      const same = seen.get(key) === value
      const reason = same ? 'DUPLICATE' : 'CONFLICTING_VALUES'
      point.detail.push({...measure, reason})
      if (!same) block(point, issues, reason, measure.sourceRow)
      continue
    }
    seen.set(key, value)
    if (previous && start <= previous.end) {
      const covered =
        type === 'volume' &&
        start === end &&
        fullMonth(previous) &&
        end <= previous.end
      const reason = covered ? 'COVERED_BY_MONTH' : 'OVERLAPPING_PERIODS'
      point.detail.push({...measure, reason})
      if (!covered) block(point, issues, reason, measure.sourceRow)
      continue
    }
    last.set(series, measure)
    selected.push({
      type,
      start,
      end,
      value,
      unit: 'm3',
      ...(meter && {meter}),
      ...(measure.dailyRatePeriod && {
        dailyRatePeriod: measure.dailyRatePeriod,
      }),
    })
  }
  return selected
}

export function parseGidafPdoWorkbook(
  buffer: Buffer,
  code: string,
  year: number,
) {
  // PDO writes ZIP data descriptors which SheetJS misreads as zero-length entries.
  // Read their true sizes from the central directory and pass a stored ZIP to SheetJS.
  let expandedBytes = 0
  const files = unzipSync(buffer, {
    filter: (entry) => {
      expandedBytes += entry.originalSize
      if (expandedBytes > 64 * 1024 * 1024)
        throw new Error('Classeur GIDAF décompressé trop volumineux.')
      return true
    },
  })
  const workbook = xlsx.read(zipSync(files, {level: 0}), {
    type: 'array',
    cellDates: true,
    UTC: true,
    nodim: true,
    sheets: ['Synthèse établissement', 'Résultats'],
    cellHTML: false,
    cellText: false,
  })
  const summary = readRows(workbook, 'Synthèse établissement')
  const header = summary.findIndex((row) =>
    row.values.some((value) => label(value) === 'type de point'),
  )
  const getPoint = columnIndexes(summary[header], pointHeaders)
  const site = identity(summary.slice(0, header), {code, year})
  const points = new Map<string, Point>()
  const referenceNames = new Set()
  const issues: Issue[] = []
  for (const {values, number} of summary.slice(header + 1)) {
    const {point, invalidCoord} = pointFromRow(values, getPoint, site.code)
    const referenceName = point.name.normalize('NFKC').toLowerCase()
    if (!point.name || referenceNames.has(referenceName))
      throw new Error(
        `Nom de point GIDAF absent ou en double à la ligne ${number}`,
      )
    if (!point.flowType) block(point, issues, 'UNKNOWN_POINT_TYPE', number)
    if (invalidCoord) block(point, issues, 'INVALID_COORDINATES', number)
    referenceNames.add(referenceName)
    points.set(point.name, point)
  }
  const [resultHeader, ...results] = readRows(workbook, 'Résultats')
  const getResult = columnIndexes(resultHeader, resultHeaders)
  for (const row of results) {
    const name = text(getResult(row.values, 'Point de surveillance'))
    const point = points.get(name)
    if (!point)
      throw new Error(
        `Point GIDAF absent de la synthèse à la ligne ${row.number} : ${name}`,
      )
    addResult(row, getResult, point, year, issues)
  }
  const normalized = [...points.values()].map((point) => {
    const measures = selectMeasures(point, issues)
    return {...point, measures}
  })
  return {...site, points: normalized, issues}
}
