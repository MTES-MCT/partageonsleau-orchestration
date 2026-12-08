import {
  Granularity,
  MetricType,
  PointFlowType,
  type DeclarantContext,
  type ConnectorOutput,
  type ParsedPointPayload,
  type Timeserie,
  type TimeserieValue,
} from '../connectors/types.js'
import {
  availableServiceAccounts,
  contextsByDeclarant,
  declarantsByServiceAccount,
  type MockDeclarant,
} from './mock_responses.js'

/**
 * Client HTTP vers l’API « service account » Partageons l’eau (PLE), utilisé par
 * l’orchestrateur pour savoir quoi synchroniser et pour pousser les données
 * normalisées après exécution des connecteurs (Willie, Orange Live Objects, etc.).
 *
 * ## Flux normal (orchestration → PLE)
 *
 * Le job `pull-updated-data` enchaîne les appels suivants lorsque l’API est
 * configurée (`PLE_BASE_URL`, `CLIENT_ID`, `CLIENT_SECRET` tous renseignés) :
 *
 * 1. **`getAvailableServiceAccounts`** — Retourne `[CLIENT_ID]` : un seul compte
 * service est piloté par les identifiants présents dans l’environnement.
 * 2. **`getServiceAccountToken`** — `POST /service-accounts/token` avec
 *    `clientId` / `clientSecret` → JWT compte service.
 * 3. **`getDeclarantsForServiceAccount`** — `GET /service-accounts/me/declarants`
 *    → liste des déclarants à traiter.
 * 4. Pour chaque déclarant :
 *    - **`getContextsForDeclarant`** — `GET .../declarants/:id/context`
 *      (Bearer = **JWT compte service** dans le job `pull_updated_data` actuel) →
 *      points d’exploitation, connecteur, paramètres (`sourcePointId`, `sourceFile`, …).
 *    - **`getDeclarantToken`** existe côté client si PLE ou un autre flux doit
 *      authentifier le contexte avec un JWT déclarant ; ce n’est pas utilisé
 *      aujourd’hui par `pull_updated_data`.
 * 5. Pour chaque point, l’orchestrateur exécute le connecteur puis appelle
 *    **`ingest`** — `POST /service-accounts/connectors/ingest` (Bearer = JWT
 *    compte service) avec le payload normalisé et des métadonnées (`point_id`,
 *    `declarant_id`, `context_id`, `last_run_at`).
 *
 * ## Mode hors API (développement)
 *
 * Si l’une des trois variables PLE manque, le client bascule sur des données
 * locales (`mock_responses.ts`) et des faux JWT ; `ingest` ne fait qu’un log.
 *
 * ## Réponses « contexte »
 *
 * `getContextsForDeclarant` accepte soit un corps avec `data[]` (format legacy),
 * soit `{ success, exploitations[] }` : dans ce cas un seul contexte synthétique
 * `declarant:<id>` regroupe tous les points qui ont un `connector.type` défini.
 */

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null
}

type DeclarantContextPayload = {
  contextId: string
  points: Array<{
    pointId: string
    exploitationId?: string
    countingCode?: string
    flowType?: PointFlowType
    sourcePointId: string
    connector: string
    connectorId?: string | undefined
    connectorRate?: number | undefined
    mostRecentAvailableDate: string | undefined
    sourceFile: string
    connectorParameters?: Record<string, unknown>
  }>
}

type ServiceAccountDeclarantsResponse = {
  data: Array<{
    declarantUserId: string
    declarantName?: string
  }>
}

type DeclarantContextApiResponse = {
  success: boolean
  exploitations: Array<{
    id?: string
    countingCode?: string | null
    point: {
      id: string
      name?: string
      flowType?: PointFlowType
    }
    mostRecentAvailableDate?: string | undefined
    connectors?:
      | Array<{
          id?: string | undefined
          type?: string | undefined
          rate?: number | undefined
          mostRecentAvailableDate?: string | null
          parameters?: Record<string, unknown> | undefined
        }>
      | undefined
    connector?:
      | {
          id?: string | undefined
          type?: string | undefined
          rate?: number | undefined
          mostRecentAvailableDate?: string | null
          parameters?: Record<string, unknown> | undefined
        }
      | undefined
  }>
}

function isDeclarantContextPayload(
  value: unknown,
): value is DeclarantContextPayload {
  if (!isRecord(value) || typeof value.contextId !== 'string') {
    return false
  }

  if (!Array.isArray(value.points)) {
    return false
  }

  return value.points.every(
    (point) =>
      isRecord(point) &&
      (point.pointId === undefined || typeof point.pointId === 'string') &&
      (point.exploitationId === undefined ||
        typeof point.exploitationId === 'string') &&
      (point.countingCode === undefined ||
        typeof point.countingCode === 'string') &&
      (point.flowType === undefined ||
        point.flowType === PointFlowType.PRELEVEMENT ||
        point.flowType === PointFlowType.REJET) &&
      typeof point.sourcePointId === 'string' &&
      typeof point.connector === 'string' &&
      (point.connectorId === undefined ||
        typeof point.connectorId === 'string') &&
      (point.connectorRate === undefined ||
        typeof point.connectorRate === 'number') &&
      (point.mostRecentAvailableDate === undefined ||
        typeof point.mostRecentAvailableDate === 'string') &&
      (point.sourceFile === undefined ||
        typeof point.sourceFile === 'string') &&
      (point.connectorParameters === undefined ||
        isRecord(point.connectorParameters)),
  )
}

function isServiceAccountDeclarantsResponse(
  value: unknown,
): value is ServiceAccountDeclarantsResponse {
  if (!isRecord(value) || !Array.isArray(value.data)) {
    return false
  }

  return value.data.every(
    (item) =>
      isRecord(item) &&
      typeof item.declarantUserId === 'string' &&
      (item.declarantName === undefined ||
        typeof item.declarantName === 'string'),
  )
}

function isDeclarantContextApiResponse(
  response: unknown,
): response is DeclarantContextApiResponse {
  if (
    !isRecord(response) ||
    typeof response.success !== 'boolean' ||
    !Array.isArray(response.exploitations)
  ) {
    return false
  }

  return response.exploitations.every((exploitation) => {
    if (!isRecord(exploitation) || !isRecord(exploitation.point)) {
      return false
    }

    const {connector, connectors} = exploitation

    const isValidConnector = (value: unknown): boolean =>
      value === undefined ||
      value === null ||
      (isRecord(value) &&
        (value.id === undefined ||
          value.id === null ||
          typeof value.id === 'string') &&
        (value.type === undefined ||
          value.type === null ||
          typeof value.type === 'string') &&
        (value.rate === undefined ||
          value.rate === null ||
          typeof value.rate === 'number') &&
        (value.mostRecentAvailableDate === undefined ||
          value.mostRecentAvailableDate === null ||
          typeof value.mostRecentAvailableDate === 'string') &&
        (value.parameters === undefined ||
          value.parameters === null ||
          isRecord(value.parameters)))

    const hasValidConnector = isValidConnector(connector)
    const hasValidConnectors =
      connectors === undefined ||
      connectors === null ||
      (Array.isArray(connectors) &&
        connectors.every((item) => isValidConnector(item)))

    return (
      (exploitation.id === undefined || typeof exploitation.id === 'string') &&
      (exploitation.countingCode === undefined ||
        exploitation.countingCode === null ||
        typeof exploitation.countingCode === 'string') &&
      typeof exploitation.point.id === 'string' &&
      (exploitation.point.flowType === undefined ||
        exploitation.point.flowType === PointFlowType.PRELEVEMENT ||
        exploitation.point.flowType === PointFlowType.REJET) &&
      (exploitation.point.name === undefined ||
        typeof exploitation.point.name === 'string') &&
      (exploitation.mostRecentAvailableDate === undefined ||
        exploitation.mostRecentAvailableDate === null ||
        typeof exploitation.mostRecentAvailableDate === 'string') &&
      hasValidConnector &&
      hasValidConnectors
    )
  })
}

function toOptionalDate(value: string | undefined): Date | undefined {
  if (!value) {
    return undefined
  }

  const parsed = new Date(value)
  if (Number.isNaN(parsed.getTime())) {
    return undefined
  }

  return parsed
}

function normalizeRate(value: unknown): number {
  if (typeof value !== 'number' || !Number.isFinite(value)) {
    return 100
  }

  return value
}

function alignDateToGranularity(date: Date, granularity: Granularity): Date {
  const aligned = new Date(date)

  switch (granularity) {
    case Granularity.FIFTEEN_MINUTES: {
      aligned.setUTCSeconds(0, 0)
      const minutes = aligned.getUTCMinutes()
      aligned.setUTCMinutes(Math.floor(minutes / 15) * 15)
      return aligned
    }

    case Granularity.HOUR: {
      aligned.setUTCMinutes(0, 0, 0)

      return aligned
    }

    case Granularity.DAY: {
      aligned.setUTCHours(0, 0, 0, 0)

      return aligned
    }

    case Granularity.WEEK: {
      aligned.setUTCHours(0, 0, 0, 0)
      const dayOfWeek = aligned.getUTCDay() // 0=Sunday, 1=Monday, ...
      const diffToMonday = (dayOfWeek + 6) % 7
      aligned.setUTCDate(aligned.getUTCDate() - diffToMonday)

      return aligned
    }

    case Granularity.MONTH: {
      aligned.setUTCDate(1)
      aligned.setUTCHours(0, 0, 0, 0)

      return aligned
    }

    case Granularity.QUARTER: {
      const quarterStartMonth = Math.floor(aligned.getUTCMonth() / 3) * 3
      aligned.setUTCMonth(quarterStartMonth, 1)
      aligned.setUTCHours(0, 0, 0, 0)

      return aligned
    }

    case Granularity.YEAR: {
      aligned.setUTCMonth(0, 1)
      aligned.setUTCHours(0, 0, 0, 0)

      return aligned
    }
  }
}

type BucketAggregator = (
  existing: TimeserieValue,
  candidate: TimeserieValue,
) => TimeserieValue

const metricBucketAggregators: Record<MetricType, BucketAggregator> = {
  [MetricType.VOLUME](existing, candidate) {
    // Une valeur de volume est additive dans un même bucket temporel.
    return {
      ...existing,
      value: existing.value + candidate.value,
    }
  },
  [MetricType.DEBIT](_existing, candidate) {
    // Un débit est instantané : on conserve la dernière valeur observée du bucket.
    return candidate
  },
  [MetricType.INDEX](_existing, candidate) {
    // Un index est un état instantané: on conserve la dernière valeur observée du bucket.
    return candidate
  },
}

function mergeValuesInBucket(
  metricType: MetricType,
  existing: TimeserieValue | undefined,
  candidate: TimeserieValue,
): TimeserieValue {
  if (!existing) {
    return candidate
  }

  return metricBucketAggregators[metricType](existing, candidate)
}

/**
 * Aligne les timestamps sur la granularite de la metrique, puis fusionne
 * les collisions dans un meme bucket via la strategie d'agregation du MetricType.
 */
function normalizeTimeserieValues(metric: Timeserie): TimeserieValue[] {
  const datedValues = metric.values
    .map((value) => {
      const parsedDate = new Date(value.date)
      const hasExplicitPeriod =
        value.periodStart !== undefined || value.periodEnd !== undefined
      const parsedPeriodStart = value.periodStart
        ? new Date(value.periodStart)
        : undefined
      const parsedPeriodEnd = value.periodEnd
        ? new Date(value.periodEnd)
        : undefined

      return {
        hasExplicitPeriod,
        parsedDate,
        parsedPeriodEnd,
        parsedPeriodStart,
        value,
      }
    })
    .filter(
      (entry) =>
        !Number.isNaN(entry.parsedDate.getTime()) &&
        (!entry.hasExplicitPeriod ||
          (entry.parsedPeriodStart !== undefined &&
            entry.parsedPeriodEnd !== undefined &&
            !Number.isNaN(entry.parsedPeriodStart.getTime()) &&
            !Number.isNaN(entry.parsedPeriodEnd.getTime()) &&
            entry.parsedPeriodEnd.getTime() >
              entry.parsedPeriodStart.getTime())),
    )

  const sortedValues: typeof datedValues = []
  for (const entry of datedValues) {
    const insertIndex = sortedValues.findIndex(
      (current) => current.parsedDate.getTime() > entry.parsedDate.getTime(),
    )
    if (insertIndex === -1) {
      sortedValues.push(entry)
    } else {
      sortedValues.splice(insertIndex, 0, entry)
    }
  }

  const valuesByBucket = new Map<string, TimeserieValue>()
  for (const entry of sortedValues) {
    if (
      entry.hasExplicitPeriod &&
      entry.parsedPeriodStart &&
      entry.parsedPeriodEnd
    ) {
      const bucketKey = `period:${entry.parsedPeriodStart.getTime()}:${entry.parsedPeriodEnd.getTime()}`
      const candidate: TimeserieValue = {
        date: entry.parsedDate,
        periodEnd: entry.parsedPeriodEnd,
        periodStart: entry.parsedPeriodStart,
        value: entry.value.value,
      }
      const merged = mergeValuesInBucket(
        metric.type,
        valuesByBucket.get(bucketKey),
        candidate,
      )
      valuesByBucket.set(bucketKey, merged)
      continue
    }

    const alignedDate = alignDateToGranularity(
      entry.parsedDate,
      metric.granularity,
    )
    const bucketKey = `instant:${alignedDate.getTime()}`
    const candidate: TimeserieValue = {
      date: alignedDate,
      value: entry.value.value,
    }
    const merged = mergeValuesInBucket(
      metric.type,
      valuesByBucket.get(bucketKey),
      candidate,
    )
    valuesByBucket.set(bucketKey, merged)
  }

  const sortedEntries: TimeserieValue[] = []
  for (const entry of valuesByBucket) {
    const value = entry[1]
    const insertIndex = sortedEntries.findIndex(
      (current) => current.date.getTime() > value.date.getTime(),
    )
    if (insertIndex === -1) {
      sortedEntries.push(value)
    } else {
      sortedEntries.splice(insertIndex, 0, value)
    }
  }

  return sortedEntries
}

function normalizePayloadData(data: ParsedPointPayload): ParsedPointPayload {
  const normalizedMetrics = data.metrics.map((metric) => ({
    ...metric,
    values: normalizeTimeserieValues(metric),
  }))

  const allMetricStarts = normalizedMetrics.flatMap((metric) =>
    metric.values.map((value) => value.periodStart ?? value.date),
  )
  const allMetricEnds = normalizedMetrics.flatMap((metric) =>
    metric.values.map((value) => value.periodEnd ?? value.date),
  )
  const minTimestamp = Math.min(
    ...allMetricStarts.map((value) => value.getTime()),
  )
  const maxTimestamp = Math.max(
    ...allMetricEnds.map((value) => value.getTime()),
  )

  return {
    ...data,
    metrics: normalizedMetrics,
    min_date:
      allMetricStarts.length > 0 ? new Date(minTimestamp) : data.min_date,
    max_date: allMetricEnds.length > 0 ? new Date(maxTimestamp) : data.max_date,
  }
}

function serializePayloadDataForPost(
  data: ParsedPointPayload,
): Record<string, unknown> {
  const granularityForApi = (granularity: Granularity): string => {
    switch (granularity) {
      case Granularity.FIFTEEN_MINUTES: {
        return '15 minutes'
      }

      case Granularity.HOUR: {
        return '1 hour'
      }

      case Granularity.DAY: {
        return '1 day'
      }

      case Granularity.WEEK: {
        return '1 week'
      }

      case Granularity.MONTH: {
        return '1 month'
      }

      case Granularity.QUARTER: {
        return '1 quarter'
      }

      case Granularity.YEAR: {
        return '1 year'
      }
    }
  }

  return {
    ...data,
    min_date: data.min_date?.toISOString(),
    max_date: data.max_date?.toISOString(),
    metrics: data.metrics.map((metric) => ({
      ...metric,
      granularity: granularityForApi(metric.granularity),
      values: metric.values.map((value) => ({
        ...value,
        date: value.date.toISOString(),
        ...(value.periodStart && {
          periodStart: value.periodStart.toISOString(),
        }),
        ...(value.periodEnd && {periodEnd: value.periodEnd.toISOString()}),
      })),
    })),
  }
}

function serializeOutputForPost(
  output: ConnectorOutput,
  normalizedData: ParsedPointPayload,
): Record<string, unknown> {
  return {
    ...output,
    lastRunAt: output.lastRunAt.toISOString(),
    data: serializePayloadDataForPost(normalizedData),
  }
}

/** Voir le commentaire de module pour le flux orchestration ↔ PLE. */
export class PartageonsLeauClient {
  private readonly baseUrl = process.env.PLE_BASE_URL
  private readonly clientId = process.env.CLIENT_ID
  private readonly clientSecret = process.env.CLIENT_SECRET

  /**
   * Comptes service à parcourir. En API réelle : uniquement `CLIENT_ID`
   * (même identifiant que celui utilisé pour obtenir le token).
   */
  async getAvailableServiceAccounts(): Promise<string[]> {
    if (this.isApiConfigured() && this.clientId) {
      // En mode API réelle, on exécute l'orchestration sur le SA porté
      // par le couple clientId/clientSecret local.
      return [this.clientId]
    }

    return availableServiceAccounts
  }

  /** JWT compte service (Bearer pour `/me/*` et `connectors/ingest`). */
  async getServiceAccountToken(
    serviceAccount: string,
    sanitized = false,
  ): Promise<string> {
    if (!this.isApiConfigured()) {
      return `mock-sa-token:${serviceAccount}`
    }

    const response = await this.postJson(
      '/service-accounts/token',
      {
        clientId: this.clientId,
        clientSecret: this.clientSecret,
      },
      undefined,
      sanitized,
    )

    if (!isRecord(response)) {
      throw new Error(
        '[PartageonsLeauClient] Invalid service account token response.',
      )
    }

    const {
      accessToken,
      access_token: legacyAccessToken,
      token: fallbackToken,
    } = response
    const token =
      (typeof accessToken === 'string' && accessToken) ||
      (typeof legacyAccessToken === 'string' && legacyAccessToken) ||
      (typeof fallbackToken === 'string' && fallbackToken)
    if (!token) {
      throw new Error(
        '[PartageonsLeauClient] Missing token in service account auth response.',
      )
    }

    return token
  }

  /** Déclarants rattachés au compte service (étape 3 du flux). */
  async getDeclarantsForServiceAccount(
    serviceAccount: string,
    serviceAccountToken: string,
  ): Promise<MockDeclarant[]> {
    if (!this.isApiConfigured()) {
      return declarantsByServiceAccount[serviceAccount] ?? []
    }

    const response = await this.getJson(
      '/service-accounts/me/declarants',
      serviceAccountToken,
    )

    if (!isServiceAccountDeclarantsResponse(response)) {
      return []
    }

    return response.data.map((item) => ({
      id: item.declarantUserId,
      name: item.declarantName ?? item.declarantUserId,
    }))
  }

  /**
   * JWT déclarant (`POST .../declarants/:id/token`, Bearer = compte service).
   * Non utilisé par `pull_updated_data` pour l’instant ; à employer si l’API
   * exige un Bearer déclarant sur `GET .../context`.
   */
  async getDeclarantToken(
    declarantId: string,
    serviceAccountToken: string,
  ): Promise<string> {
    if (!this.isApiConfigured()) {
      return `mock-declarant-token:${declarantId}`
    }

    const response = await this.postJson(
      `/service-accounts/declarants/${encodeURIComponent(declarantId)}/token`,
      {},
      serviceAccountToken,
    )

    if (!isRecord(response)) {
      throw new Error(
        '[PartageonsLeauClient] Invalid declarant token response.',
      )
    }

    const {
      accessToken,
      access_token: legacyAccessToken,
      token: fallbackToken,
    } = response
    const token =
      (typeof accessToken === 'string' && accessToken) ||
      (typeof legacyAccessToken === 'string' && legacyAccessToken) ||
      (typeof fallbackToken === 'string' && fallbackToken)
    if (!token) {
      throw new Error(
        `[PartageonsLeauClient] Missing token in declarant auth response for "${declarantId}".`,
      )
    }

    return token
  }

  /**
   * Points à synchroniser par connecteur. Mappe `exploitations[]` vers
   * `sourcePointId` / `connector` / `sourceFile` depuis `connector.parameters`.
   */
  async getContextsForDeclarant(
    declarantId: string,
    declarantToken: string,
  ): Promise<DeclarantContext[]> {
    if (!this.isApiConfigured()) {
      return contextsByDeclarant[declarantId] ?? []
    }

    const response = await this.getJson(
      `/service-accounts/declarants/${encodeURIComponent(declarantId)}/context`,
      declarantToken,
    )
    // Ancien format conservé pour compatibilité montante.
    if (isRecord(response) && Array.isArray(response.data)) {
      return response.data
        .filter((item): item is DeclarantContextPayload =>
          isDeclarantContextPayload(item),
        )
        .map((context) => ({
          contextId: context.contextId,
          points: context.points.map((point) => ({
            pointId: point.pointId,
            exploitationId: point.exploitationId,
            countingCode: point.countingCode,
            flowType: point.flowType,
            sourcePointId: point.sourcePointId,
            connector: point.connector,
            connectorId: point.connectorId,
            connectorRate: normalizeRate(point.connectorRate),
            mostRecentAvailableDate: toOptionalDate(
              point.mostRecentAvailableDate,
            ),
            sourceFile: point.sourceFile,
            ...(point.connectorParameters && {
              connectorParameters: point.connectorParameters,
            }),
          })),
        }))
    }

    if (!isDeclarantContextApiResponse(response)) {
      console.warn(
        `[PartageonsLeauClient] Invalid context response for declarant ${declarantId}:`,
        JSON.stringify(response, null, 2),
      )

      return []
    }

    const points = response.exploitations.flatMap((exploitation) => {
      const connectors =
        exploitation.connectors && exploitation.connectors.length > 0
          ? exploitation.connectors
          : exploitation.connector
            ? [exploitation.connector]
            : []

      return connectors
        .filter((connector) => {
          const connectorType = connector.type

          return typeof connectorType === 'string' && connectorType.length > 0
        })
        .map((connector) => {
          const connectorParameters = connector.parameters ?? {}
          const {sourceFile, sourcePointId} = connectorParameters

          return {
            pointId: exploitation.point.id,
            exploitationId: exploitation.id,
            countingCode: exploitation.countingCode ?? undefined,
            flowType: exploitation.point.flowType,
            sourcePointId:
              typeof sourcePointId === 'string'
                ? sourcePointId
                : exploitation.point.id,
            connector: connector.type ?? '',
            connectorId:
              typeof connector.id === 'string' ? connector.id : undefined,
            connectorRate: normalizeRate(connector.rate),
            mostRecentAvailableDate: toOptionalDate(
              connector.mostRecentAvailableDate !== undefined
                ? (connector.mostRecentAvailableDate ?? undefined)
                : (exploitation.mostRecentAvailableDate ?? undefined),
            ),
            sourceFile: typeof sourceFile === 'string' ? sourceFile : undefined,
            connectorParameters,
          }
        })
    })

    console.log(
      `[PartageonsLeauClient] Declarant ${declarantId}: ` +
        `exploitations=${response.exploitations.length}, ` +
        `connector points=${points.length}`,
    )

    return [
      {
        contextId: `declarant:${declarantId}`,
        points,
      },
    ]
  }

  /**
   * Envoie le résultat d’un connecteur vers PLE (étape 5 du flux).
   * Normalise d’abord les séries temporelles (alignement granularité, agrégation
   * selon `MetricType`) puis sérialise les dates en ISO pour le JSON.
   */
  async ingest(parameters: {
    output: ConnectorOutput
    pointId: string
    declarantId: string
    contextId: string
    serviceAccountToken: string
    requireAcknowledgement?: boolean
  }): Promise<{imported: boolean; skippedValues: number} | undefined> {
    const {output, pointId, declarantId, contextId, serviceAccountToken} =
      parameters

    const normalizedData = normalizePayloadData(output.data)

    const metricCount = normalizedData.metrics.length
    const valueCount = normalizedData.metrics.reduce(
      (total, metric) => total + metric.values.length,
      0,
    )

    const serializedOutput = serializeOutputForPost(output, normalizedData)

    const payload = {
      ...serializedOutput,
      metadata: {
        point_id: pointId,
        exploitation_id: output.exploitationId,
        counting_code: output.countingCode,
        declarant_id: declarantId,
        context_id: contextId,
        connector_id: output.connectorId,
        connector_rate: output.connectorRate,
        last_run_at: output.lastRunAt.toISOString(),
      },
    }

    if (!this.isApiConfigured()) {
      if (parameters.requireAcknowledgement) {
        throw new Error(
          '[PartageonsLeauClient] Real API configuration is required for acknowledged ingestion.',
        )
      }
      console.log(
        `[PartageonsLeauClient] Ingesting ${metricCount} metrics ` +
          `(${valueCount} values) for service account: ${output.serviceAccount} ` +
          `and source point: ${output.sourcePointId} ` +
          `with rate=${output.connectorRate}% ` +
          `and last_run_at=${output.lastRunAt.toISOString()}.`,
      )
      return
    }

    const response = await this.postJson(
      '/service-accounts/connectors/ingest',
      payload,
      serviceAccountToken,
      parameters.requireAcknowledgement,
    )
    if (parameters.requireAcknowledgement) {
      if (
        !isRecord(response) ||
        response.success !== true ||
        typeof response.imported !== 'boolean' ||
        !Number.isSafeInteger(response.skippedValues) ||
        (response.skippedValues as number) < 0 ||
        (response.skippedValues as number) > valueCount
      ) {
        throw new Error(
          '[PartageonsLeauClient] Invalid ingestion acknowledgement.',
        )
      }
      if (response.imported) {
        const minimum = Date.parse(String(response.minDate))
        const maximum = Date.parse(String(response.maxDate))
        if (
          typeof response.sourceId !== 'string' ||
          !response.sourceId ||
          !Number.isFinite(minimum) ||
          !Number.isFinite(maximum) ||
          maximum <= minimum ||
          !normalizedData.min_date ||
          !normalizedData.max_date ||
          minimum < normalizedData.min_date.getTime() ||
          maximum > normalizedData.max_date.getTime() ||
          (response.skippedValues === 0 &&
            (minimum !== normalizedData.min_date.getTime() ||
              maximum !== normalizedData.max_date.getTime())) ||
          (response.skippedValues as number) >= valueCount
        ) {
          throw new Error(
            '[PartageonsLeauClient] Incomplete ingestion acknowledgement.',
          )
        }
      } else if (
        response.reason !== 'ALL_METRICS_SKIPPED_BY_CONFLICT' ||
        response.skippedValues !== valueCount
      ) {
        throw new Error(
          '[PartageonsLeauClient] Ingestion was not acknowledged.',
        )
      }
      return {
        imported: response.imported,
        skippedValues: response.skippedValues as number,
      }
    }
  }

  /** API PLE réelle si base URL + identifiants OAuth compte service sont définis. */
  private isApiConfigured(): boolean {
    return Boolean(this.baseUrl && this.clientId && this.clientSecret)
  }

  private async getJson(path: string, bearerToken: string): Promise<unknown> {
    if (!this.baseUrl) {
      throw new Error('[PartageonsLeauClient] Missing PLE_BASE_URL.')
    }

    const response = await fetch(`${this.baseUrl}${path}`, {
      headers: {
        Accept: 'application/json',
        Authorization: `Bearer ${bearerToken}`,
      },
    })

    if (!response.ok) {
      const body = await response.text()
      throw new Error(
        `[PartageonsLeauClient] GET ${path} failed with status ${response.status}: ${body}`,
      )
    }

    return response.json()
  }

  private async postJson(
    path: string,
    body: Record<string, unknown>,
    bearerToken?: string,
    sanitized = false,
  ): Promise<unknown> {
    if (!this.baseUrl) {
      throw new Error('[PartageonsLeauClient] Missing PLE_BASE_URL.')
    }

    const headers: Record<string, string> = {
      Accept: 'application/json',
      'Content-Type': 'application/json',
    }
    if (bearerToken) {
      headers.Authorization = `Bearer ${bearerToken}`
    }

    let response: Response
    try {
      response = await fetch(`${this.baseUrl}${path}`, {
        method: 'POST',
        headers,
        body: JSON.stringify(body),
        ...(sanitized && {
          redirect: 'error',
          signal: AbortSignal.timeout(30_000),
        }),
      })
    } catch (error) {
      if (sanitized) {
        // eslint-disable-next-line preserve-caught-error -- Network errors may contain credentials or request details.
        throw new Error(
          '[PartageonsLeauClient] Ingestion request failed or timed out.',
        )
      }
      throw error
    }

    if (!response.ok) {
      if (sanitized) {
        throw new Error(
          `[PartageonsLeauClient] Ingestion HTTP ${response.status}.`,
        )
      }
      const responseBody = await response.text()
      throw new Error(
        `[PartageonsLeauClient] POST ${path} failed with status ${response.status}: ${responseBody}`,
      )
    }

    try {
      return await response.json()
    } catch (error) {
      if (sanitized) {
        // eslint-disable-next-line preserve-caught-error -- Invalid JSON errors may contain private response data.
        throw new Error(
          '[PartageonsLeauClient] Invalid ingestion JSON response.',
        )
      }
      throw error
    }
  }
}
