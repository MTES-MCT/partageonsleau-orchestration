import process from 'node:process'
import express, {type NextFunction, type Request, type Response} from 'express'
import {Sentry} from './instrument.js'
import {createDeclarationWebhook} from './declaration-webhook.js'
import {addJobProcessDeclaration} from './queues/jobs.js'
import {closeRedisConnection, waitForRedisConnection} from './queues/redis.js'
import {startScheduler} from './queues/scheduler.js'
import {startWorkers} from './queues/workers.js'
import {closeQueues} from './queues/config.js'
import {createBullBoardRouter} from './queues/board.js'

const app = express()

const bullBoardPassword = process.env.BULLBOARD_PASSWORD

if (bullBoardPassword) {
  const basePath = '/admin/queues'
  const {router} = createBullBoardRouter(basePath, bullBoardPassword)
  app.use(basePath, express.json(), router)
  console.log(`📊 BullBoard disponible sur ${basePath}`)
} else if (process.env.NODE_ENV !== 'test') {
  console.warn(
    '⚠️  BullBoard désactivé : variable BULLBOARD_PASSWORD non définie',
  )
}

app.get('/health', (_request, response) => {
  response.status(200).json({ok: true})
})

app.use(
  '/hooks/declarations',
  createDeclarationWebhook({
    enqueue: addJobProcessDeclaration,
    secret: process.env.PLE_WEBHOOK_SECRET,
    behindProxy: process.env.PLE_WEBHOOK_BEHIND_PROXY === '1',
  }),
)

app.use(
  (
    error: unknown,
    _request: Request,
    response: Response,
    _next: NextFunction,
  ) => {
    Sentry.captureException(error)
    console.error(error)

    response.status(500).json({
      ok: false,
      error: error instanceof Error ? error.message : 'Internal server error',
    })
  },
)

const port = Number(process.env.PORT ?? 4000)

try {
  await waitForRedisConnection()
  await startScheduler()

  const workers = startWorkers()

  const server = app.listen(
    {port, host: process.env.BIND_HOST || undefined},
    () => {
      console.log(`Server listening on port ${port}`)
    },
  )

  let isShuttingDown = false

  const shutdown = async (signal: string) => {
    if (isShuttingDown) {
      return
    }

    isShuttingDown = true

    console.log(`Received ${signal}, shutting down...`)

    await new Promise<void>((resolve, reject) => {
      server.close((error) => {
        if (error) {
          reject(error)
          return
        }

        resolve()
      })
    })

    await Promise.all(workers.map(async (worker) => worker.close()))
    await closeQueues()
    await closeRedisConnection()
    await Sentry.close(2000)
  }

  process.on('SIGINT', () => {
    void shutdown('SIGINT')
  })

  process.on('SIGTERM', () => {
    void shutdown('SIGTERM')
  })
} catch (error: unknown) {
  Sentry.captureException(error)
  console.error('Failed to start server', error)
  await Sentry.close(2000)
  throw error
}
