import {setTimeout as delay} from 'node:timers/promises'

const endpoint =
  'https://gidaf.developpement-durable.gouv.fr/api/partenaires/etablissements'
const workbookLimit = 32 * 1024 * 1024
const retryable = new Set([408, 429, 500, 502, 503, 504])
let nextRequestAt = 0
let cooldown: {until: number; status: number} | undefined

export type GidafPdoDownload =
  | {status: 'ok'; buffer: Buffer; filename: string}
  | {status: 'no-analysis' | 'unknown-site' | 'year-unavailable'}

export class GidafPdoHttpError extends Error {
  constructor(
    readonly status: number,
    readonly retryAfterMs?: number,
  ) {
    super('GIDAF PDO : HTTP ' + status)
  }
}

async function readBody(response: Response, maxBytes: number): Promise<Buffer> {
  if (Number(response.headers.get('content-length')) > maxBytes) {
    await response.body?.cancel()
    throw new Error('Réponse GIDAF trop volumineuse.')
  }
  const chunks: Uint8Array[] = []
  let length = 0
  for await (const chunk of response.body ?? []) {
    length += chunk.byteLength
    if (length > maxBytes) throw new Error('Réponse GIDAF trop volumineuse.')
    chunks.push(chunk)
  }
  return Buffer.concat(chunks, length)
}

function knownAbsence(
  response: Response,
  body: Buffer,
): Exclude<GidafPdoDownload, {status: 'ok'}> | undefined {
  let payload: unknown
  try {
    payload = JSON.parse(body.toString('utf8'))
  } catch {
    return
  }
  if (!payload || typeof payload !== 'object' || !('errorCode' in payload))
    return
  if (response.status === 404) {
    if (payload?.errorCode === 'error.diffusion.export.analyseValideeNotFound')
      return {status: 'no-analysis'}
    if (payload?.errorCode === 'error.etablissement.notFound')
      return {status: 'unknown-site'}
  }
  if (
    response.status === 400 &&
    payload?.errorCode === 'error.badRequest' &&
    'parameters' in payload &&
    payload.parameters != null &&
    typeof payload.parameters === 'object' &&
    Object.entries(payload.parameters as Record<string, unknown>).some(
      ([field, messages]) =>
        field.endsWith('.annee') &&
        Array.isArray(messages) &&
        messages.includes("L'année choisie est invalide"),
    )
  )
    return {status: 'year-unavailable'}
}

function retryDelay(header: string | null, attempt: number): number {
  const fallback = 1000 * 2 ** attempt
  if (!header) return fallback
  const hint = /^\d+$/.test(header)
    ? Number(header) * 1000
    : Date.parse(header) - Date.now()
  return Number.isFinite(hint) ? Math.max(fallback, hint) : fallback
}

async function reserveRequest(): Promise<void> {
  for (;;) {
    const now = Date.now()
    const wait = Math.max(nextRequestAt, cooldown?.until ?? 0) - now
    if (wait <= 0) {
      nextRequestAt = now + 250
      return
    }
    if (cooldown && cooldown.until - now > 60_000) {
      throw new GidafPdoHttpError(cooldown.status, cooldown.until - now)
    }
    await delay(wait)
  }
}

export async function fetchGidafPdoWorkbook(
  code: string,
  year: number,
  fetchImpl: typeof fetch = fetch,
): Promise<GidafPdoDownload> {
  if (
    !/^\d{10}$/.test(code) ||
    !Number.isInteger(year) ||
    year < 1000 ||
    year > 9999
  ) {
    throw new Error('Code établissement ou année GIDAF invalide.')
  }
  const url = [endpoint, code, 'PDO', year].join('/')
  for (let attempt = 0; ; attempt++) {
    await reserveRequest()
    try {
      const response = await fetchImpl(url, {
        redirect: 'error',
        signal: AbortSignal.timeout(30_000),
        headers: {'User-Agent': 'PartageonsLeau-GIDAF/1.0'},
      })
      const body = await readBody(
        response,
        response.status === 200 ? workbookLimit : 32 * 1024,
      )
      if (response.status !== 200) {
        const absence = knownAbsence(response, body)
        if (absence) return absence
        if (!retryable.has(response.status))
          throw new GidafPdoHttpError(response.status)
        const wait = retryDelay(response.headers.get('retry-after'), attempt)
        const until = Date.now() + wait
        if (!cooldown || until > cooldown.until)
          cooldown = {until, status: response.status}
        if (attempt >= 2 || wait > 60_000)
          throw new GidafPdoHttpError(response.status, wait)
        continue
      }
      const filename = /(?:^|;)\s*filename="([^"]+)"/i.exec(
        response.headers.get('content-disposition') ?? '',
      )?.[1]
      if (
        filename !==
        [code, 'Consommation en eau', year].join('_') + '.xlsx'
      ) {
        throw new Error(
          'Le nom du classeur GIDAF ne correspond pas à la demande.',
        )
      }
      if (!body.subarray(0, 4).equals(Buffer.from('504b0304', 'hex'))) {
        throw new Error('Le fichier GIDAF reçu ne porte pas la signature XLSX.')
      }
      return {status: 'ok', buffer: body, filename}
    } catch (error) {
      if (
        !(error instanceof Error) ||
        !['TypeError', 'TimeoutError', 'AbortError'].includes(error.name) ||
        attempt >= 2
      )
        throw error
      await delay(1000 * 2 ** attempt)
    }
  }
}
