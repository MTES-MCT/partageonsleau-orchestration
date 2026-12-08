import {
  fetchGidafPdoWorkbook,
  GidafPdoHttpError,
} from '../connectors/gidaf-pdo.js'
import {parseGidafPdoWorkbook} from '../connectors/gidaf-pdo-workbook.js'
import {
  TerritorialImportClient,
  type GidafCounts,
  type GidafReceipt,
  type GidafVolumeImpact,
  type GidafVolumeImpactByFlow,
} from '../services/territorial-import-client.js'

export const BLV_ZONE = 'sage-SAGE06025'
export type GidafTarget = {zone: string; year: number; codes?: string[]}
type Summary = {
  zone: string
  year: number
  status: Record<string, number>
  counts: GidafCounts
  volumeImpact: GidafVolumeImpact
  volumeImpactByFlow?: GidafVolumeImpactByFlow
  sitesRequested: number | null
  sitesInZone: number
  discoveryIssueReasons: Record<string, number>
  discoveryIssues: number
  ingestionIssues: number
  yearUnavailable: boolean
}

export type GidafRun = {
  mode?: 'dry-run' | 'apply'
  pending: GidafTarget[]
  summaries: Summary[]
}

export class GidafPdoPause extends Error {
  constructor(
    readonly state: GidafRun,
    readonly httpStatus: number,
    readonly retryAfterMs = 0,
  ) {
    super(
      [401, 403].includes(httpStatus)
        ? 'GIDAF PDO : accès fournisseur refusé. Vérifier l’adresse IP de sortie.'
        : `GIDAF PDO : collecte suspendue (HTTP ${httpStatus}).`,
    )
  }
}

export function gidafRetryDelay(
  attemptsMade: number,
  _type?: string,
  error?: Error,
): number {
  return Math.max(
    5000 * 2 ** (attemptsMade - 1),
    error instanceof GidafPdoPause ? error.retryAfterMs : 0,
  )
}

export function isGidafPdoEnabled() {
  return process.env.GIDAF_PDO_ENABLED === 'true'
}

export function scheduledGidafTargets(
  now: Date,
  zoneList: string,
): GidafTarget[] {
  const local = new Intl.DateTimeFormat('en-GB', {
    timeZone: 'Europe/Paris',
    year: 'numeric',
    weekday: 'short',
  }).formatToParts(now)
  const year = Number(local.find((part) => part.type === 'year')?.value)
  const isSunday =
    local.find((part) => part.type === 'weekday')?.value === 'Sun'
  const zones = [
    ...new Set(
      zoneList
        .split(',')
        .map((zone) => zone.trim())
        .filter(Boolean),
    ),
  ]
  if (!zones.length) throw new Error('GIDAF PDO : aucune zone configurée.')
  return zones.flatMap((zone) =>
    (isSunday ? [year, year - 1] : [year]).map((y) => ({zone, year: y})),
  )
}

function addReceipt(summary: Summary, receipt: GidafReceipt) {
  for (const key of [
    'establishments',
    'points',
    'exploitations',
    'measures',
  ] as const) {
    for (const [action, count] of Object.entries(receipt.counts[key])) {
      const group = summary.counts[key]
      group[action] = (group[action] ?? 0) + count
    }
  }
  for (const key of ['incoming', 'replaced', 'difference'] as const) {
    summary.volumeImpact[key] += receipt.volumeImpact[key]
    if (summary.volumeImpactByFlow && receipt.volumeImpactByFlow) {
      for (const flow of ['PRELEVEMENT', 'REJET'] as const)
        summary.volumeImpactByFlow[flow][key] +=
          receipt.volumeImpactByFlow[flow][key]
    }
  }
  // An older API receipt has no breakdown. Keep the aggregate rather than publish partial totals.
  if (!receipt.volumeImpactByFlow) delete summary.volumeImpactByFlow
  summary.ingestionIssues += receipt.issues.length
}

function newSummary({zone, year}: GidafTarget): Summary {
  return {
    zone,
    year,
    status: {},
    counts: {establishments: {}, points: {}, exploitations: {}, measures: {}},
    volumeImpact: {incoming: 0, replaced: 0, difference: 0},
    volumeImpactByFlow: {
      PRELEVEMENT: {incoming: 0, replaced: 0, difference: 0},
      REJET: {incoming: 0, replaced: 0, difference: 0},
    },
    sitesRequested: null,
    sitesInZone: 0,
    discoveryIssueReasons: {},
    discoveryIssues: 0,
    ingestionIssues: 0,
    yearUnavailable: false,
  }
}

export async function runGidafPdo(
  state: GidafRun,
  options: {
    dryRun: boolean
    client?: Pick<TerritorialImportClient, 'listSites' | 'ingest'>
    download?: typeof fetchGidafPdoWorkbook
    parse?: typeof parseGidafPdoWorkbook
    checkpoint?: (state: GidafRun) => Promise<void>
  },
): Promise<GidafRun> {
  const mode = options.dryRun ? ('dry-run' as const) : ('apply' as const)
  const client = options.client ?? new TerritorialImportClient()
  const download = options.download ?? fetchGidafPdoWorkbook
  const parse = options.parse ?? parseGidafPdoWorkbook
  const pending: GidafTarget[] = []
  const summaries = structuredClone(state.summaries)
  const contexts = new Map<string, ReturnType<typeof client.listSites>>()
  const targets = state.pending

  for (const [i, target] of targets.entries()) {
    const {zone, year} = target
    let summary = summaries.find((s) => s.zone === zone && s.year === year)
    if (!summary) {
      summary = newSummary(target)
      summaries.push(summary)
    }

    const recordProgress = async (remaining: GidafTarget[]) => {
      const progress = {
        mode,
        pending: [...pending, ...remaining, ...targets.slice(i + 1)],
        summaries,
      }
      await options.checkpoint?.(progress)
      return progress
    }
    const discovery = contexts.get(zone) ?? client.listSites(zone)
    contexts.set(zone, discovery)
    let context: Awaited<typeof discovery>
    try {
      context = await discovery
    } catch (error) {
      console.error(
        '[gidaf-pdo] Découverte impossible',
        zone,
        error instanceof Error ? error.message : 'erreur technique',
      )
      pending.push(target)
      await recordProgress([])
      continue
    }
    summary.sitesInZone = context.sites.length
    summary.discoveryIssues = context.issues
    summary.discoveryIssueReasons = context.issueReasons
    const sites = new Map(context.sites.map((site) => [site.code, site]))
    const codes = target.codes ?? [...sites.keys()]
    const failed: string[] = []
    summary.sitesRequested ??= codes.length
    for (let offset = 0; offset < codes.length; offset += 3) {
      const group = codes.slice(offset, offset + 3)
      const downloads = await Promise.allSettled(
        group.map(async (code) => {
          if (!sites.has(code))
            throw new Error('Établissement absent de la zone.')
          return download(code, year)
        }),
      )
      let pause: GidafPdoHttpError | undefined
      for (const [index, result] of downloads.entries()) {
        const code = group[index]
        try {
          if (result.status === 'rejected') {
            const error: unknown = result.reason
            if (
              error instanceof GidafPdoHttpError &&
              ([401, 403, 429].includes(error.status) ||
                (error.retryAfterMs ?? 0) > 60_000) &&
              (!pause || (error.retryAfterMs ?? 0) > (pause.retryAfterMs ?? 0))
            ) {
              pause = error
            }
            throw result.reason
          }
          const file = result.value
          if (file.status === 'year-unavailable') {
            summary.status[file.status] = (summary.status[file.status] ?? 0) + 1
            continue
          }
          const receipt = await client.ingest({
            zone,
            site: sites.get(code)!,
            year,
            dryRun: options.dryRun,
            status: file.status,
            ...(file.status === 'ok' && {
              workbook: parse(file.buffer, code, year),
            }),
          })
          addReceipt(summary, receipt)
          summary.status[file.status] = (summary.status[file.status] ?? 0) + 1
        } catch (error) {
          failed.push(code)
          console.error(
            '[gidaf-pdo]',
            zone,
            year,
            code,
            error instanceof Error ? error.message : 'erreur technique',
          )
        }
      }
      const remaining = [...failed, ...codes.slice(offset + group.length)]
      summary.yearUnavailable =
        summary.sitesRequested > 0 &&
        summary.status['year-unavailable'] === summary.sitesRequested
      const progress = await recordProgress(
        remaining.length ? [{zone, year, codes: remaining}] : [],
      )
      if (pause)
        throw new GidafPdoPause(progress, pause.status, pause.retryAfterMs)
    }
    if (failed.length) pending.push({zone, year, codes: failed})
    await recordProgress([])
  }
  return {mode, pending, summaries}
}
