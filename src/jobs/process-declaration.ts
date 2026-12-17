import {createHash} from 'node:crypto'
import {
  parseReunionFile,
  reunionConnectorName,
  REUNION_PARSER_VERSION,
} from '../connectors/reunion.js'
import type {
  NativeFileDescription,
  NativeSeries,
  ReunionParseResult,
} from '../connectors/reunion-types.js'
import {
  REUNION_BATCH_MAX_BYTES,
  REUNION_BATCH_TRANSPORT_VERSION,
  spoolNativeFileParts,
  type NativeSpoolPart,
  type NativeSpoolPayload,
} from './reunion-batch-spool.js'
import process from 'node:process'
import path from 'node:path'
import {tmpdir} from 'node:os'
import {Buffer} from 'node:buffer'
import {mkdtemp, readFile, rm, writeFile} from 'node:fs/promises'
import {connectorRegistry} from '../connectors/index.js'
import {parseAquasysSourcePointId} from '../connectors/aquasys.js'
import {
  ConflictPolicy,
  type ConnectorOutput,
  type ConnectorSourceFile,
  Granularity,
  MetricType,
  PointFlowType,
  type ParsedPointPayload,
  type Timeserie,
  type WaterUseCode,
} from '../connectors/types.js'

type DeclarationFile = {
  id: string
  sourceFileId?: string
  checksum?: string
  type: string
  filename: string
  url: string
}

export type DeclarationPoint = {
  pointId: string
  exploitationId?: string
  countingCode?: string | null
  name: string
  codeBSS?: string
  flowType?: PointFlowType
  sourceId?: string | undefined
  sourcePointId?: string
  mostRecentAvailableDate?: string | undefined
}

type DeclarationProcessingContext = {
  id: string
  code?: string
  type: string
  declarantUserId: string
  autoValidationEnabled?: boolean
  files: DeclarationFile[]
  points: DeclarationPoint[]
}

type ServiceAccountTokenResponse = {
  accessToken?: string
  access_token?: string
  token?: string
}

type LocalDeclarationFile = DeclarationFile & {
  localPath: string
}

type LegacySeriesValue = {
  date: string
  periodStart?: string
  periodEnd?: string
  value: number
}

type LegacySeries = {
  pointPrelevement: string
  exploitationId?: string
  countingCode?: string
  flowType?: PointFlowType
  usage?: WaterUseCode
  metadata?: Record<string, unknown>
  parameter: string
  unit: string | undefined
  frequency: string
  minDate: string
  maxDate: string
  data: LegacySeriesValue[]
}

type LegacyIngestionPayload = {
  conflictPolicy: ConflictPolicy
  nativeTemporal?: boolean
  nativeFiles?: NativeFileDescription[]
  batch?: {id: string; index: number; total: number}
  series: Array<LegacySeries | NativeSeries>
}

type IngestionResult = {
  errors: unknown[]
  data: LegacyIngestionPayload | undefined
}

function isObjectRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null
}

function isDeclarationFile(value: unknown): value is DeclarationFile {
  if (!isObjectRecord(value)) {
    return false
  }

  return (
    typeof value.id === 'string' &&
    (value.sourceFileId === undefined ||
      typeof value.sourceFileId === 'string') &&
    (value.checksum === undefined || typeof value.checksum === 'string') &&
    typeof value.type === 'string' &&
    typeof value.filename === 'string' &&
    typeof value.url === 'string'
  )
}

function isDeclarationPoint(value: unknown): value is DeclarationPoint {
  if (!isObjectRecord(value)) {
    return false
  }

  if (typeof value.pointId !== 'string' || typeof value.name !== 'string') {
    return false
  }

  if (
    (value.exploitationId !== undefined &&
      typeof value.exploitationId !== 'string') ||
    (value.countingCode !== undefined &&
      value.countingCode !== null &&
      typeof value.countingCode !== 'string')
  ) {
    return false
  }

  if (
    value.flowType !== undefined &&
    value.flowType !== PointFlowType.PRELEVEMENT &&
    value.flowType !== PointFlowType.REJET
  ) {
    return false
  }

  if (value.sourceId !== undefined && typeof value.sourceId !== 'string') {
    return false
  }

  if (value.codeBSS !== undefined && typeof value.codeBSS !== 'string') {
    return false
  }

  if (
    value.sourcePointId !== undefined &&
    typeof value.sourcePointId !== 'string'
  ) {
    return false
  }

  return (
    value.mostRecentAvailableDate === undefined ||
    typeof value.mostRecentAvailableDate === 'string'
  )
}

function isDeclarationProcessingContext(
  value: unknown,
): value is DeclarationProcessingContext {
  if (!isObjectRecord(value)) {
    return false
  }

  if (
    typeof value.id !== 'string' ||
    (value.code !== undefined && typeof value.code !== 'string') ||
    typeof value.type !== 'string' ||
    typeof value.declarantUserId !== 'string'
  ) {
    return false
  }

  if (
    value.autoValidationEnabled !== undefined &&
    typeof value.autoValidationEnabled !== 'boolean'
  ) {
    return false
  }

  return (
    Array.isArray(value.files) &&
    value.files.every((file) => isDeclarationFile(file)) &&
    Array.isArray(value.points) &&
    value.points.every((point) => isDeclarationPoint(point))
  )
}

function isServiceAccountTokenResponse(
  value: unknown,
): value is ServiceAccountTokenResponse {
  if (!isObjectRecord(value)) {
    return false
  }

  const {accessToken, access_token: accessTokenUnderscore, token} = value

  return (
    (accessToken === undefined || typeof accessToken === 'string') &&
    (accessTokenUnderscore === undefined ||
      typeof accessTokenUnderscore === 'string') &&
    (token === undefined || typeof token === 'string')
  )
}

function getRequiredEnv(name: string): string {
  const value = process.env[name]

  if (!value) {
    throw new Error(`[process-declaration] Missing ${name}`)
  }

  return value
}

function toIsoDate(date: Date): string {
  return date.toISOString().slice(0, 10)
}

function toLegacyValueDate(date: Date, granularity: Granularity): string {
  return granularity === Granularity.DAY ? toIsoDate(date) : date.toISOString()
}

function metricTypeToParameter(metricType: MetricType): string {
  switch (metricType) {
    case MetricType.VOLUME: {
      return 'volume'
    }

    case MetricType.DEBIT: {
      return 'débit'
    }

    case MetricType.INDEX: {
      return 'index'
    }
  }
}

function sanitizeFilename(filename: string): string {
  return path.basename(filename || 'file').replaceAll(/[^\w\-.]+/gv, '_')
}

export function resolveConnectorName(
  declarationType: string,
): string | undefined {
  const reunionName = reunionConnectorName(declarationType)
  if (reunionName) return reunionName

  switch (declarationType) {
    case 'template-file': {
      return 'template_file'
    }

    case 'smnpr': {
      return 'smnpr'
    }

    case 'aquasys':
    case 'extract-aquasys': {
      return 'aquasys'
    }

    case 'bv-tech': {
      return 'bv_tech'
    }

    case 'gidaf': {
      return 'gidaf'
    }

    default: {
      return undefined
    }
  }
}

export function resolveSourcePointId(parameters: {
  connectorName: string
  point: DeclarationPoint
}): string {
  const {connectorName, point} = parameters

  if (connectorName.startsWith('reunion_'))
    return point.sourceId ?? point.sourcePointId ?? point.pointId

  if (connectorName === 'smnpr') {
    return point.codeBSS ?? point.sourcePointId ?? point.name
  }

  if (point.sourcePointId) {
    return point.sourcePointId
  }

  if (connectorName === 'template_file') {
    return point.name
  }

  if (connectorName === 'aquasys') {
    return point.name
  }

  if (connectorName === 'bv_tech') {
    return point.name
  }

  if (connectorName === 'gidaf') {
    return point.sourceId ?? point.sourcePointId ?? point.name
  }

  return point.pointId
}

function selectFilesForConnector(parameters: {
  declarationType: string
  files: LocalDeclarationFile[]
}): LocalDeclarationFile[] {
  const {declarationType, files} = parameters

  if (reunionConnectorName(declarationType)) return files

  switch (declarationType) {
    case 'template-file': {
      const templateFiles = files.filter(
        (file) => file.type === 'template-file',
      )

      return templateFiles.length > 0 ? templateFiles : files
    }

    case 'smnpr': {
      const smnprFiles = files.filter((file) => file.type === 'smnpr')
      return smnprFiles.length > 0 ? smnprFiles : files
    }

    case 'bv-tech': {
      const bvTechFiles = files.filter((file) => file.type === 'bv-tech')
      return bvTechFiles.length > 0 ? bvTechFiles : files
    }

    case 'aquasys':
    case 'extract-aquasys': {
      const aquasysFiles = files.filter(
        (file) => file.type === 'aquasys' || file.type === 'extract-aquasys',
      )

      return aquasysFiles.length > 0 ? aquasysFiles : files
    }

    case 'gidaf': {
      const gidafFiles = files.filter((file) =>
        ['gidaf', 'gidaf-cadres', 'gidaf-prelevements'].includes(file.type),
      )

      return gidafFiles.length > 0 ? gidafFiles : files
    }

    default: {
      return []
    }
  }
}

function toConnectorSourceFiles(
  files: LocalDeclarationFile[],
): ConnectorSourceFile[] {
  return files.map((file) => ({
    type: file.type,
    filename: file.filename,
    path: file.localPath,
  }))
}

function buildConnectorFileBatches(parameters: {
  connectorName: string
  sourceFiles: LocalDeclarationFile[]
}): Array<{
  sourceFile: LocalDeclarationFile | undefined
  sourceFiles: LocalDeclarationFile[]
}> {
  const {connectorName, sourceFiles} = parameters

  if (connectorName === 'gidaf') {
    return [
      {
        sourceFile: undefined,
        sourceFiles,
      },
    ]
  }

  return sourceFiles.map((sourceFile) => ({
    sourceFile,
    sourceFiles: [sourceFile],
  }))
}

function normalizeSourcePointKey(value: string): string {
  return value
    .normalize('NFD')
    .replaceAll(/[\u{300}-\u{36F}]/gv, '')
    .trim()
    .replaceAll(/\s+/gv, ' ')
    .toLowerCase()
}

function dedupeSourcePointIds(sourcePointIds: string[]): string[] {
  const seen = new Set<string>()
  const uniqueSourcePointIds: string[] = []

  for (const sourcePointId of sourcePointIds) {
    const normalizedSourcePointId = sourcePointId
      .trim()
      .replaceAll(/\s+/gv, ' ')
    const key = normalizeSourcePointKey(normalizedSourcePointId)

    if (!key || seen.has(key)) {
      continue
    }

    seen.add(key)
    uniqueSourcePointIds.push(normalizedSourcePointId)
  }

  return uniqueSourcePointIds
}

function getPointLookupKeys(parameters: {
  connectorName: string
  point: DeclarationPoint
}): string[] {
  const {connectorName, point} = parameters
  const values = [
    resolveSourcePointId({connectorName, point}),
    point.name,
    point.codeBSS,
    point.sourceId,
    point.sourcePointId,
  ]

  return values
    .filter(
      (value): value is string =>
        typeof value === 'string' && value.trim().length > 0,
    )
    .map((value) => normalizeSourcePointKey(value))
}

function buildDeclarationPointForDetectedSourceId(parameters: {
  connectorName: string
  declarationPoints: DeclarationPoint[]
  sourcePointId: string
}): DeclarationPoint {
  const {connectorName, declarationPoints, sourcePointId} = parameters
  const pointName =
    connectorName === 'aquasys'
      ? parseAquasysSourcePointId(sourcePointId).sourcePointId
      : sourcePointId
  const sourcePointKey = normalizeSourcePointKey(pointName)

  const matches = declarationPoints.filter((point) =>
    getPointLookupKeys({connectorName, point}).includes(sourcePointKey),
  )

  if (matches.length === 1) {
    return {...matches[0], sourcePointId}
  }

  if (
    matches.length > 1 &&
    new Set(matches.map((point) => point.pointId)).size === 1
  ) {
    // Le PP est connu, mais ni le code comptage ni la période n'ont encore
    // été lus. Ne pas choisir une exploitation ni recopier ses dates.
    const point = matches[0]
    return {
      pointId: point.pointId,
      name: point.name,
      codeBSS: point.codeBSS,
      flowType: point.flowType,
      sourceId: point.sourceId,
      sourcePointId,
    }
  }

  return {
    pointId: `detected:${sourcePointId}`,
    name: pointName,
    sourcePointId,
  }
}

export function buildPointsForDetectedSourceIds(parameters: {
  connectorName: string
  declarationPoints: DeclarationPoint[]
  detectedSourcePointIds: string[]
}): DeclarationPoint[] {
  const {connectorName, declarationPoints, detectedSourcePointIds} = parameters
  const uniqueSourcePointIds = dedupeSourcePointIds(detectedSourcePointIds)
  const points: DeclarationPoint[] = []
  const seenRunKeys = new Set<string>()

  for (const sourcePointId of uniqueSourcePointIds) {
    const point = buildDeclarationPointForDetectedSourceId({
      connectorName,
      declarationPoints,
      sourcePointId,
    })
    const runKey = normalizeSourcePointKey(
      resolveSourcePointId({connectorName, point}),
    )

    if (seenRunKeys.has(runKey)) {
      continue
    }

    seenRunKeys.add(runKey)
    points.push(point)
  }

  return points
}

function hasValues(output: ConnectorOutput): boolean {
  return output.data.metrics.some((metric) => metric.values.length > 0)
}

export function metricToLegacySeries(parameters: {
  point: DeclarationPoint
  metric: Timeserie
  payload: ParsedPointPayload
}): LegacySeries | undefined {
  const {point, metric, payload} = parameters

  const values = metric.values
    .filter((value) => Number.isFinite(value.value))
    .map((value) => ({
      date: toLegacyValueDate(value.date, metric.granularity),
      ...(value.periodStart && {periodStart: value.periodStart.toISOString()}),
      ...(value.periodEnd && {periodEnd: value.periodEnd.toISOString()}),
      value: value.value,
    }))

  if (values.length === 0) {
    return undefined
  }

  const sortedValues = [...values].sort((left, right) =>
    (left.periodStart ?? left.date).localeCompare(
      right.periodStart ?? right.date,
    ),
  )
  const countingCode = metric.countingCode ?? payload.countingCode
  const exploitationId = metric.exploitationId ?? payload.exploitationId

  return {
    pointPrelevement: point.name,
    ...(exploitationId && {exploitationId}),
    ...(countingCode && {countingCode}),
    ...((payload.flow_type ?? point.flowType) && {
      flowType: payload.flow_type ?? point.flowType,
    }),
    ...(metric.usage && {usage: metric.usage}),
    ...(payload.source_metadata && {metadata: payload.source_metadata}),
    parameter: metricTypeToParameter(metric.type),
    unit: metric.unit,
    frequency: metric.granularity,
    minDate: payload.min_date
      ? toIsoDate(payload.min_date)
      : sortedValues[0].date,
    maxDate: payload.max_date
      ? toIsoDate(payload.max_date)
      : sortedValues.at(-1)!.date,
    data: sortedValues,
  }
}

function connectorOutputsToLegacyPayload(parameters: {
  connectorName: string
  outputs: Array<{
    point: DeclarationPoint
    output: ConnectorOutput
  }>
}): LegacyIngestionPayload {
  const series: LegacySeries[] = []
  let hasOnlyPunctualMetrics = parameters.outputs.length > 0
  const configuredConflictPolicies = new Set<ConflictPolicy>()

  for (const {point, output} of parameters.outputs) {
    if (
      output.data.metrics.length === 0 ||
      output.data.metrics.some(
        (metric) => metric.granularity !== Granularity.FIFTEEN_MINUTES,
      )
    ) {
      hasOnlyPunctualMetrics = false
    }

    for (const metric of output.data.metrics) {
      configuredConflictPolicies.add(metric.conflictPolicy)

      const legacySeries = metricToLegacySeries({
        point,
        metric,
        payload: output.data,
      })

      if (legacySeries) {
        series.push(legacySeries)
      }
    }
  }

  const hasVolumeSeries = series.some(
    (item) => item.parameter === metricTypeToParameter(MetricType.VOLUME),
  )

  if (configuredConflictPolicies.size === 1) {
    return {
      conflictPolicy: [...configuredConflictPolicies][0],
      series,
    }
  }

  return {
    conflictPolicy: hasOnlyPunctualMetrics
      ? ConflictPolicy.REPLACE_EXISTING
      : hasVolumeSeries
        ? ConflictPolicy.SKIP_NEW_CHUNK
        : ConflictPolicy.REPLACE_EXISTING,
    series,
  }
}

async function getServiceAccountToken(): Promise<string> {
  const pleBaseUrl = getRequiredEnv('PLE_BASE_URL')
  const clientId = getRequiredEnv('CLIENT_ID')
  const clientSecret = getRequiredEnv('CLIENT_SECRET')

  const response = await fetch(`${pleBaseUrl}/service-accounts/token`, {
    method: 'POST',
    headers: {
      Accept: 'application/json',
      'Content-Type': 'application/json',
    },
    body: JSON.stringify({
      clientId,
      clientSecret,
    }),
  })

  if (!response.ok) {
    throw new Error(
      `[process-declaration] PLE auth failed with status ${response.status}: ${await response.text()}`,
    )
  }

  const body: unknown = await response.json()

  if (!isServiceAccountTokenResponse(body)) {
    throw new Error('[process-declaration] Invalid token response')
  }

  const token = body.accessToken ?? body.access_token ?? body.token

  if (!token) {
    throw new Error(
      '[process-declaration] Missing access token in PLE response',
    )
  }

  return token
}

class DeclarationWithdrawnError extends Error {}

async function assertProcessingResponse(response: Response, operation: string) {
  if (response.ok) return
  if (response.status === 410) {
    const body: unknown = await response.json().catch(() => undefined)
    if (
      isObjectRecord(body) &&
      isObjectRecord(body.data) &&
      body.data.code === 'DECLARATION_WITHDRAWN'
    ) {
      throw new DeclarationWithdrawnError()
    }
  }
  throw new Error(
    `[process-declaration] ${operation} failed with status ${response.status}`,
  )
}

async function fetchProcessingContext(
  declarationId: string,
  token: string,
  statusOnly = false,
): Promise<Response> {
  const pleBaseUrl = getRequiredEnv('PLE_BASE_URL')

  const response = await fetch(
    `${pleBaseUrl}/service-accounts/declarations/${encodeURIComponent(
      declarationId,
    )}/processing-context${statusOnly ? '?statusOnly=true' : ''}`,
    {
      headers: {
        Accept: 'application/json',
        Authorization: `Bearer ${token}`,
      },
    },
  )

  await assertProcessingResponse(response, 'GET declaration processing context')
  return response
}

async function getDeclarationProcessingContext(
  declarationId: string,
  token: string,
): Promise<DeclarationProcessingContext> {
  const response = await fetchProcessingContext(declarationId, token)

  const body: unknown = await response.json()

  if (!isObjectRecord(body) || body.success !== true) {
    throw new Error(
      '[process-declaration] Invalid declaration context response',
    )
  }

  if (!isDeclarationProcessingContext(body.data)) {
    throw new TypeError(
      '[process-declaration] Invalid declaration context data',
    )
  }

  return body.data
}

class DeclarationFileUnavailableError extends Error {}

async function downloadFileToTemporary(parameters: {
  file: DeclarationFile
  directory: string
}): Promise<LocalDeclarationFile> {
  const {file, directory} = parameters

  const response = await fetch(file.url)

  if (!response.ok) {
    const DownloadError = [403, 404, 410].includes(response.status)
      ? DeclarationFileUnavailableError
      : Error
    throw new DownloadError(
      `[process-declaration] Download failed for ${file.filename} with status ${response.status}`,
    )
  }

  const buffer = Buffer.from(await response.arrayBuffer())
  const filename = sanitizeFilename(file.filename)
  const localPath = path.join(directory, `${file.id}-${filename}`)

  await writeFile(localPath, buffer)

  return {
    ...file,
    localPath,
  }
}

async function downloadDeclarationFilesToTemporary(parameters: {
  declaration: DeclarationProcessingContext
  directory: string
}): Promise<LocalDeclarationFile[]> {
  const {declaration, directory} = parameters

  return Promise.all(
    declaration.files.map(async (file) =>
      downloadFileToTemporary({
        file,
        directory,
      }),
    ),
  )
}

export async function runConnectorForDeclaration(parameters: {
  declaration: DeclarationProcessingContext
  localFiles: LocalDeclarationFile[]
}): Promise<IngestionResult> {
  const {declaration, localFiles} = parameters
  const errors: unknown[] = []

  const connectorName = resolveConnectorName(declaration.type)

  if (!connectorName) {
    return {
      errors: [
        `Type de déclaration non supporté par les connecteurs: ${declaration.type}`,
      ],
      data: undefined,
    }
  }

  // Réunion preserves exact native series and reports attachment/row errors even
  // when no point could be discovered. The API performs authorised association.
  if (connectorName.startsWith('reunion_')) {
    const series: NativeSeries[] = []
    const nativeFiles: NativeFileDescription[] = []
    for (const file of selectFilesForConnector({
      declarationType: declaration.type,
      files: localFiles,
    })) {
      try {
        const result = parseReunionFile({
          buffer: await readFile(file.localPath),
          filename: file.filename,
          fileId: file.sourceFileId ?? file.id,
          typeCode: declaration.type,
        })
        series.push(...result.series)
        if (result.nativeColumns?.length)
          nativeFiles.push({fileId: file.id, columns: result.nativeColumns})
        errors.push(...result.errors)
      } catch {
        errors.push({
          fileId: file.sourceFileId ?? file.id,
          filename: file.filename,
          code: 'UNREADABLE_FILE',
          severity: 'error',
          message: 'La pièce jointe ne peut pas être lue.',
        })
      }
    }
    return {
      errors,
      data: {
        nativeTemporal: true,
        ...(nativeFiles.length && {nativeFiles}),
        conflictPolicy: ConflictPolicy.SKIP_NEW_CHUNK,
        series,
      },
    }
  }

  const connector = connectorRegistry.get(connectorName)

  if (!connector) {
    return {
      errors: [`Connecteur introuvable: ${connectorName}`],
      data: undefined,
    }
  }

  const sourceFiles = selectFilesForConnector({
    declarationType: declaration.type,
    files: localFiles,
  })

  if (sourceFiles.length === 0) {
    return {
      errors: [
        `Aucun fichier exploitable pour la déclaration ${declaration.id}`,
      ],
      data: undefined,
    }
  }

  const outputs: Array<{
    point: DeclarationPoint
    output: ConnectorOutput
  }> = []

  const fileBatches = buildConnectorFileBatches({
    connectorName,
    sourceFiles,
  })

  for (const fileBatch of fileBatches) {
    let pointsToProcess = buildPointsForDetectedSourceIds({
      connectorName,
      declarationPoints: declaration.points,
      detectedSourcePointIds: declaration.points.map((point) =>
        resolveSourcePointId({connectorName, point}),
      ),
    })

    try {
      const detectedSourcePointIds = await connector.discoverSourcePointIds({
        sourceFile: fileBatch.sourceFile?.localPath,
        sourceFiles: toConnectorSourceFiles(fileBatch.sourceFiles),
      })

      if (detectedSourcePointIds.length > 0) {
        pointsToProcess = buildPointsForDetectedSourceIds({
          connectorName,
          declarationPoints: declaration.points,
          detectedSourcePointIds,
        })
      }

      console.log(
        `[process-declaration] ${connectorName} detected source points=${detectedSourcePointIds.length}, processed points=${pointsToProcess.length}`,
      )
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error)

      errors.push({
        fileId:
          fileBatch.sourceFile?.id ??
          fileBatch.sourceFiles.map((file) => file.id).join(','),
        filename:
          fileBatch.sourceFile?.filename ??
          fileBatch.sourceFiles.map((file) => file.filename).join(', '),
        connector: connectorName,
        error: message,
      })
    }

    for (const point of pointsToProcess) {
      const sourcePointId = resolveSourcePointId({
        connectorName,
        point,
      })

      try {
        const output = await connector.run({
          serviceAccount: 'declaration-upload',
          flowType: point.flowType,
          sourcePointId,
          rate: 100,
          sourceFile: fileBatch.sourceFile?.localPath,
          sourceFiles: toConnectorSourceFiles(fileBatch.sourceFiles),
          // Pour une déclaration, on veut relire tout le fichier.
          // On ne veut pas filtrer à partir de la date d'activation du connecteur.
          mostRecentAvailableDate: new Date('1900-01-01T00:00:00.000Z'),
        })

        if (!hasValues(output)) {
          continue
        }

        outputs.push({
          point,
          output,
        })
      } catch (error) {
        const message = error instanceof Error ? error.message : String(error)

        errors.push({
          pointId: point.pointId,
          pointName: point.name,
          fileId:
            fileBatch.sourceFile?.id ??
            fileBatch.sourceFiles.map((file) => file.id).join(','),
          filename:
            fileBatch.sourceFile?.filename ??
            fileBatch.sourceFiles.map((file) => file.filename).join(', '),
          connector: connectorName,
          error: message,
        })
      }
    }
  }

  const data = connectorOutputsToLegacyPayload({
    connectorName,
    outputs,
  })

  return {
    errors,
    data: data.series.length > 0 ? data : undefined,
  }
}

async function postIngestionResult(parameters: {
  declarationId: string
  token: string
  result: IngestionResult
}): Promise<void> {
  const pleBaseUrl = getRequiredEnv('PLE_BASE_URL')

  const response = await fetch(
    `${pleBaseUrl}/service-accounts/declarations/${encodeURIComponent(
      parameters.declarationId,
    )}/ingest`,
    {
      method: 'POST',
      headers: {
        Accept: 'application/json',
        Authorization: `Bearer ${parameters.token}`,
        'Content-Type': 'application/json',
      },
      body: JSON.stringify({
        errors: parameters.result.errors,
        data: parameters.result.data ?? {
          conflictPolicy: ConflictPolicy.REPLACE_EXISTING,
          series: [],
        },
      }),
    },
  )

  await assertProcessingResponse(response, 'POST declaration ingest')
}

export function buildReunionBatchPlan(
  declaration: Pick<DeclarationProcessingContext, 'id' | 'type' | 'files'>,
): Array<{
  file: DeclarationFile | undefined
  batch: {id: string; index: number; total: number}
}> {
  const files = [...declaration.files].sort((left, right) =>
    left.id.localeCompare(right.id),
  )
  const id = createHash('sha256')
    .update(
      JSON.stringify({
        declarationId: declaration.id,
        type: declaration.type,
        parserVersion: REUNION_PARSER_VERSION,
        files: files.map((file) => ({
          id: file.id,
          sourceFileId: file.sourceFileId ?? file.id,
          checksum: file.checksum,
          filename: file.filename,
          type: file.type,
        })),
      }),
    )
    .digest('hex')
  return (files.length ? files : [undefined]).map((file, index) => ({
    file,
    batch: {id, index, total: Math.max(files.length, 1)},
  }))
}

/** Parse one file at a time; spool bounded payloads before sending a known total. */
export async function processNativeDeclarationFiles(
  parameters: {
    declaration: DeclarationProcessingContext
    token: string
    directory: string
  },
  dependencies: {
    downloadFile?: typeof downloadFileToTemporary
    ingest?: typeof postIngestionResult
    parse?: typeof parseReunionFile
  } = {},
): Promise<{seriesCount: number; errorCount: number; batchCount: number}> {
  const {declaration, token, directory} = parameters
  const downloadFile = dependencies.downloadFile ?? downloadFileToTemporary
  const ingest = dependencies.ingest ?? postIngestionResult
  const parse = dependencies.parse ?? parseReunionFile
  const plan = buildReunionBatchPlan(declaration)
  const spoolDirectory = await mkdtemp(path.join(directory, 'native-parts-'))
  const parts: NativeSpoolPart[] = []
  let seriesCount = 0,
    errorCount = 0
  try {
    for (const [fileIndex, {file}] of plan.entries()) {
      let localFile: LocalDeclarationFile | undefined
      try {
        // A failed download or oversized single series aborts preparation before
        // any API write. Previously accepted data and archived originals remain.
        let parsed: Pick<ReunionParseResult, 'series' | 'nativeColumns'> & {
          errors: unknown[]
        }
        if (file) {
          localFile = await downloadFile({file, directory})
          parsed = parse({
            buffer: await readFile(localFile.localPath),
            filename: file.filename,
            fileId: file.sourceFileId ?? file.id,
            typeCode: declaration.type,
          })
        } else {
          parsed = {
            series: [],
            errors: [
              {
                code: 'NO_FILES',
                severity: 'error',
                message: 'Aucun fichier joint à la déclaration.',
              },
            ],
          }
        }
        parts.push(
          ...(await spoolNativeFileParts({
            ...parsed,
            description:
              file && parsed.nativeColumns?.length
                ? {fileId: file.id, columns: parsed.nativeColumns}
                : undefined,
            directory: spoolDirectory,
            fileIndex,
          })),
        )
        seriesCount += parsed.series.length
        errorCount += parsed.errors.length
      } finally {
        if (localFile) await rm(localFile.localPath, {force: true})
      }
    }
    if (parts.length > 10000)
      throw new Error(
        'Le dossier dépasse 10 000 parties natives ; aucun envoi effectué.',
      )
    const id = createHash('sha256')
      .update(
        JSON.stringify({
          transportVersion: REUNION_BATCH_TRANSPORT_VERSION,
          filePlanId: plan[0].batch.id,
          parts: parts.map((part) => part.checksum),
        }),
      )
      .digest('hex')
    for (const [index, part] of parts.entries()) {
      const bytes = await readFile(part.path)
      if (createHash('sha256').update(bytes).digest('hex') !== part.checksum)
        throw new Error('Une partie native temporaire a changé.')
      const result = JSON.parse(bytes.toString('utf8')) as NativeSpoolPayload
      result.data.batch = {id, index, total: parts.length}
      if (
        part.bytes +
          Buffer.byteLength(`,"batch":${JSON.stringify(result.data.batch)}`) >
        REUNION_BATCH_MAX_BYTES
      )
        throw new Error('Une partie native dépasse la limite sûre de 48 MiB.')
      await ingest({declarationId: declaration.id, token, result})
      await rm(part.path, {force: true})
    }
    return {seriesCount, errorCount, batchCount: parts.length}
  } finally {
    await rm(spoolDirectory, {recursive: true, force: true})
  }
}

type ProcessDeclarationResult = {
  withdrawn?: true
  declarationId: string
  declarationCode: string | undefined
  seriesCount: number
  errorCount: number
}

export async function processDeclaration(
  declarationIdentifier: string,
): Promise<ProcessDeclarationResult> {
  try {
    return await processActiveDeclaration(declarationIdentifier)
  } catch (error) {
    if (!(error instanceof DeclarationWithdrawnError)) throw error
    console.log(
      `[process-declaration] Declaration ${declarationIdentifier} withdrawn`,
    )
    return {
      withdrawn: true,
      declarationId: declarationIdentifier,
      declarationCode: undefined,
      seriesCount: 0,
      errorCount: 0,
    }
  }
}

async function processActiveDeclaration(
  declarationIdentifier: string,
): Promise<ProcessDeclarationResult> {
  console.log(
    `[process-declaration] Processing declaration ${declarationIdentifier}`,
  )

  const token = await getServiceAccountToken()
  const declaration = await getDeclarationProcessingContext(
    declarationIdentifier,
    token,
  )

  console.log(
    `[process-declaration] Declaration ${declaration.id}, code=${declaration.code ?? 'n/a'}, type=${declaration.type}, files=${declaration.files.length}, points=${declaration.points.length}`,
  )

  const temporaryDirectory = await mkdtemp(
    path.join(tmpdir(), `ple-declaration-${declaration.id}-`),
  )

  try {
    if (reunionConnectorName(declaration.type)) {
      const result = await processNativeDeclarationFiles({
        declaration,
        token,
        directory: temporaryDirectory,
      })
      console.log(
        `[process-declaration] Native declaration ingested: batches=${result.batchCount}, series=${result.seriesCount}, errors=${result.errorCount}`,
      )
      return {
        declarationId: declaration.id,
        declarationCode: declaration.code,
        seriesCount: result.seriesCount,
        errorCount: result.errorCount,
      }
    }

    const localFiles = await downloadDeclarationFilesToTemporary({
      declaration,
      directory: temporaryDirectory,
    })

    const result = await runConnectorForDeclaration({
      declaration,
      localFiles,
    })

    await postIngestionResult({
      declarationId: declaration.id,
      token,
      result,
    })

    console.log(
      `[process-declaration] Declaration ${declaration.id} ingested: series=${result.data?.series.length ?? 0}, errors=${result.errors.length}`,
    )

    return {
      declarationId: declaration.id,
      declarationCode: declaration.code,
      seriesCount: result.data?.series.length ?? 0,
      errorCount: result.errors.length,
    }
  } catch (error) {
    // Removed objects and expired links can have the same storage status. Only the API can confirm withdrawal.
    if (error instanceof DeclarationFileUnavailableError) {
      await fetchProcessingContext(declaration.id, token, true)
    }
    throw error
  } finally {
    await rm(temporaryDirectory, {
      recursive: true,
      force: true,
    })
  }
}
