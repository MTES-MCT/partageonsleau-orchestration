import {Buffer} from 'node:buffer'
import {createHmac, timingSafeEqual} from 'node:crypto'
import {Worker} from 'node:worker_threads'
import express, {type RequestHandler} from 'express'
import {REUNION_MAX_BYTES, reunionConnectorName} from './connectors/reunion.js'

const readFile = express.raw({
  type: 'application/octet-stream',
  limit: REUNION_MAX_BYTES,
  inflate: false,
})

/** Parse workbooks off the main thread. A broken file must not block BullMQ or health checks. */
async function validateWorkbook(
  typeCode: string,
  file: Buffer,
  signal: AbortSignal,
) {
  const localSource = import.meta.url.endsWith('.ts')
  const worker = new Worker(
    new URL(
      localSource
        ? './declaration-validation-worker.ts'
        : './declaration-validation-worker.js',
      import.meta.url,
    ),
    {
      execArgv: localSource ? ['--import', 'tsx'] : [],
      workerData: {typeCode, file},
      resourceLimits: {maxOldGenerationSizeMb: 512},
    },
  )
  const stop = () => {
    void worker.terminate()
  }
  signal.addEventListener('abort', stop, {once: true})
  const timeout = setTimeout(stop, 150_000)
  try {
    return await new Promise<unknown>((resolve, reject) => {
      worker.once('message', resolve)
      worker.once('error', reject)
      worker.once('exit', () => reject(new Error('Validation interrompue.')))
    })
  } finally {
    clearTimeout(timeout)
    signal.removeEventListener('abort', stop)
    await worker.terminate()
  }
}

/** The type is signed along with the exact bytes. This endpoint neither queues a job nor stores files. */
export function createValidationHandler(
  secret: string | undefined,
): RequestHandler {
  let active = 0
  return async (request, response) => {
    const signature = request.get('X-PLE-Signature') ?? ''
    const {type} = request.query
    if (!secret || !/^[a-f\d]{64}$/i.test(signature)) {
      response.status(401).json({ok: false, error: 'Invalid webhook signature'})
      return
    }
    if (
      typeof type !== 'string' ||
      !reunionConnectorName(type) ||
      !request.is('application/octet-stream')
    ) {
      response
        .status(400)
        .json({ok: false, error: 'Invalid validation request'})
      return
    }
    if (active >= 2) {
      response
        .status(503)
        .json({ok: false, error: 'Validation temporarily unavailable'})
      return
    }
    active++
    const controller = new AbortController()
    response.once('close', () => controller.abort())
    try {
      const badRequest = await new Promise<boolean>((resolve) => {
        readFile(request, response, (error?: unknown) =>
          resolve(Boolean(error)),
        )
      })
      const raw: unknown = request.body
      if (badRequest || !Buffer.isBuffer(raw)) {
        response
          .status(400)
          .json({ok: false, error: 'Invalid file or file too large'})
        return
      }
      const digest = createHmac('sha256', secret)
        .update(type + '\n')
        .update(raw)
        .digest()
      if (!timingSafeEqual(Buffer.from(signature, 'hex'), digest)) {
        response
          .status(401)
          .json({ok: false, error: 'Invalid webhook signature'})
        return
      }
      if (controller.signal.aborted) return
      const diagnostics = await validateWorkbook(type, raw, controller.signal)
      if (!controller.signal.aborted) response.status(200).json(diagnostics)
    } catch {
      // Neither workbook contents nor parser exceptions should be sent to logs/Sentry.
      if (!controller.signal.aborted)
        response
          .status(503)
          .json({ok: false, error: 'Workbook validation failed'})
    } finally {
      active--
    }
  }
}
