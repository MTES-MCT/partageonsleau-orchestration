import type {GidafPdoWorkbook} from '../connectors/gidaf-pdo-workbook.js'
import {PartageonsLeauClient} from './partageonsleau-client.js'

export const GIDAF_PROVIDER = 'gidaf-pdo'
export type GidafSite = {code: string; ticket: string}
export type GidafStatus = 'ok' | 'unknown-site' | 'no-analysis'
export type GidafCounts = Record<
  'establishments' | 'points' | 'exploitations' | 'measures',
  Record<string, number>
>
export type GidafVolumeImpact = Record<
  'incoming' | 'replaced' | 'difference',
  number
>
export type GidafVolumeImpactByFlow = Record<
  'PRELEVEMENT' | 'REJET',
  GidafVolumeImpact
>
export type GidafReceipt = {
  counts: GidafCounts
  volumeImpact: GidafVolumeImpact
  volumeImpactByFlow?: GidafVolumeImpactByFlow
  issues: unknown[]
}
export type GidafBatch = {
  zone: string
  site: GidafSite
  year: number
  dryRun: boolean
  status: GidafStatus
  workbook?: GidafPdoWorkbook
}

function record(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value)
}

function counts(value: unknown): value is GidafCounts {
  return (
    record(value) &&
    ['establishments', 'points', 'exploitations', 'measures'].every((key) => {
      const group = value[key]
      return (
        record(group) &&
        Object.values(group).every(
          (n) => typeof n === 'number' && Number.isSafeInteger(n) && n >= 0,
        )
      )
    })
  )
}

function impact(value: unknown): value is GidafVolumeImpact {
  return (
    record(value) &&
    ['incoming', 'replaced', 'difference'].every((key) =>
      Number.isFinite(value[key]),
    )
  )
}

function impactByFlow(value: unknown): value is GidafVolumeImpactByFlow {
  return record(value) && impact(value.PRELEVEMENT) && impact(value.REJET)
}

export class TerritorialImportClient {
  private readonly baseUrl: string
  private readonly clientId: string
  private readonly auth = new PartageonsLeauClient()
  private token?: Promise<string>

  constructor() {
    const {PLE_BASE_URL, CLIENT_ID, CLIENT_SECRET} = process.env
    if (!PLE_BASE_URL || !CLIENT_ID || !CLIENT_SECRET) {
      throw new Error(
        'GIDAF PDO : PLE_BASE_URL, CLIENT_ID et CLIENT_SECRET sont requis.',
      )
    }
    this.baseUrl = PLE_BASE_URL.replace(/\/$/v, '')
    this.clientId = CLIENT_ID
  }

  private async request(path: string, init?: RequestInit): Promise<unknown> {
    for (let attempt = 0; attempt < 2; attempt++) {
      const currentToken = (this.token ??= this.auth.getServiceAccountToken(
        this.clientId,
        true,
      ))
      const token = await currentToken
      const response = await fetch(this.baseUrl + path, {
        ...init,
        headers: {
          ...init?.headers,
          Authorization: `Bearer ${token}`,
          Accept: 'application/json',
        },
        signal: AbortSignal.timeout(180_000),
        redirect: 'error',
      })
      if (response.status === 401 && attempt === 0) {
        if (this.token === currentToken) this.token = undefined
        await response.body?.cancel()
        continue
      }
      if (!response.ok) {
        await response.body?.cancel()
        throw new Error(
          `GIDAF PDO : PE HTTP ${response.status} (${path.split('?')[0]}).`,
        )
      }
      return (await response.json()) as unknown
    }
    throw new Error('GIDAF PDO : authentification PE refusée.')
  }

  async listSites(zone: string) {
    const query = new URLSearchParams({provider: GIDAF_PROVIDER, zone})
    const data = await this.request(
      `/service-accounts/territorial-imports/sites?${query}`,
    )
    if (
      !record(data) ||
      !record(data.zone) ||
      (data.zone.code !== zone && data.zone.id !== zone) ||
      !Array.isArray(data.sites) ||
      !Array.isArray(data.issues)
    ) {
      throw new Error('GIDAF PDO : réponse PE invalide pour le périmètre.')
    }
    const seen = new Set<string>()
    const sites = (data.sites as unknown[]).map((site) => {
      if (
        !record(site) ||
        typeof site.code !== 'string' ||
        !/^\d{10}$/u.test(site.code) ||
        seen.has(site.code) ||
        typeof site.ticket !== 'string' ||
        !site.ticket
      )
        throw new Error('GIDAF PDO : établissement PE invalide ou dupliqué.')
      seen.add(site.code)
      return {code: site.code, ticket: site.ticket}
    })

    const reasons = new Map<string, number>()
    for (const issue of data.issues as unknown[]) {
      const reason =
        record(issue) && typeof issue.reason === 'string'
          ? issue.reason
          : 'unspecified'
      reasons.set(reason, (reasons.get(reason) ?? 0) + 1)
    }
    return {
      sites,
      issues: data.issues.length,
      issueReasons: Object.fromEntries(reasons),
    }
  }

  async ingest({site, ...batch}: GidafBatch): Promise<GidafReceipt> {
    const result = await this.request(
      '/service-accounts/territorial-imports/ingestions',
      {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'X-Gidaf-Site-Ticket': site.ticket,
        },
        body: JSON.stringify({provider: GIDAF_PROVIDER, ...batch}),
      },
    )
    if (
      !record(result) ||
      result.code !== site.code ||
      result.year !== batch.year ||
      result.dryRun !== batch.dryRun ||
      result.status !== batch.status ||
      !counts(result.counts) ||
      !impact(result.volumeImpact) ||
      (result.volumeImpactByFlow !== undefined &&
        !impactByFlow(result.volumeImpactByFlow)) ||
      !Array.isArray(result.issues)
    ) {
      throw new Error('GIDAF PDO : réception du lot non confirmée par PE.')
    }
    return {
      counts: result.counts,
      volumeImpact: result.volumeImpact,
      ...(result.volumeImpactByFlow && {
        volumeImpactByFlow: result.volumeImpactByFlow,
      }),
      issues: result.issues,
    }
  }
}
