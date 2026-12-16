import {Buffer} from 'node:buffer'
import {createHmac, timingSafeEqual} from 'node:crypto'
import express from 'express'
import {rateLimit} from 'express-rate-limit'
import {createValidationHandler} from './declaration-validation.js'

type Options = {
  secret: string | undefined
  behindProxy: boolean
  limit?: number
  enqueue: (input: {
    declarationId: string
  }) => Promise<{id?: string} | undefined>
}

export function createDeclarationWebhook({
  secret,
  behindProxy,
  limit = 120,
  enqueue,
}: Options) {
  const app = express()
  // Only the deployed Scaleway ingress may supply the nearest forwarded hop.
  app.set('trust proxy', behindProxy ? 1 : false)
  const limiter = rateLimit({
    windowMs: 60_000,
    limit,
    skipSuccessfulRequests: true,
    standardHeaders: 'draft-8',
    legacyHeaders: false,
    message: {ok: false, error: 'Too many webhook requests'},
  })

  app.post('/validate', limiter, createValidationHandler(secret))

  app.post(
    '/',
    limiter,
    express.raw({type: 'application/json'}),
    async (request, response) => {
      if (!secret) throw new Error('PLE_WEBHOOK_SECRET is not configured')
      const signature = request.get('X-PLE-Signature') ?? ''
      const raw: unknown = request.body
      if (
        !Buffer.isBuffer(raw) ||
        !/^[a-f\d]{64}$/i.test(signature) ||
        !timingSafeEqual(
          Buffer.from(signature, 'hex'),
          createHmac('sha256', secret).update(raw).digest(),
        )
      ) {
        response
          .status(401)
          .json({ok: false, error: 'Invalid webhook signature'})
        return
      }

      let body: unknown
      try {
        body = JSON.parse(raw.toString('utf8'))
      } catch {
        response.status(400).json({ok: false, error: 'Invalid request body'})
        return
      }
      if (
        !body ||
        typeof body !== 'object' ||
        !('event' in body) ||
        body.event !== 'declaration.uploaded'
      ) {
        response.status(400).json({ok: false, error: 'Invalid event'})
        return
      }
      if (
        !('declarationId' in body) ||
        typeof body.declarationId !== 'string' ||
        !body.declarationId
      ) {
        response.status(400).json({ok: false, error: 'Missing declarationId'})
        return
      }

      const job = await enqueue({declarationId: body.declarationId})
      response.status(202).json({ok: true, jobId: job?.id ?? null})
    },
  )

  return app
}
