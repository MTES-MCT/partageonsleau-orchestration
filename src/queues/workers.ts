import {selectedWorkerNames} from './execution-options.js'
import {Worker, type Job} from 'bullmq'
import * as Sentry from '@sentry/node'
import {connectorRegistry} from '../connectors/index.js'
import {pullUpdatedData} from '../jobs/pull_updated_data.js'
import {processDeclaration} from '../jobs/process-declaration.js'
import {pullRivesEtEaux} from '../jobs/pull-rives-et-eaux.js'
import {
  BLV_ZONE,
  GidafPdoPause,
  gidafRetryDelay,
  isGidafPdoEnabled,
  runGidafPdo,
  scheduledGidafTargets,
  type GidafRun,
} from '../jobs/pull-gidaf-pdo.js'
import {getConnection, getQueue, JOBS} from './config.js'

function isObjectRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null
}

const handlers: Record<string, (job: Job<unknown>) => Promise<void>> = {
  async 'pull-gidaf-pdo'(job) {
    if (!isGidafPdoEnabled()) return
    const data = job.data as {state?: GidafRun}
    const initial = data.state ?? {
      pending: scheduledGidafTargets(
        new Date(job.opts.prevMillis ?? job.timestamp),
        process.env.GIDAF_PDO_ZONES ?? BLV_ZONE,
      ),
      summaries: [],
    }
    const result = await runGidafPdo(initial, {
      dryRun: false,
      checkpoint: (state) => job.updateData({state}),
    }).catch(async (error: unknown) => {
      if (error instanceof GidafPdoPause && error.retryAfterMs > 0) {
        await getQueue('pull-gidaf-pdo').rateLimit(error.retryAfterMs)
      }
      throw error
    })
    await job.updateProgress(result.summaries)
    console.log('[gidaf-pdo] Bilan :', JSON.stringify(result))
    if (result.pending.length)
      throw new Error(
        'GIDAF PDO : collecte incomplète. Les établissements en échec sont conservés pour la reprise.',
      )
  },

  async 'pull-rives-et-eaux'() {
    await pullRivesEtEaux()
  },

  async 'pull-updated-data'(_job) {
    await pullUpdatedData(connectorRegistry)
  },

  async 'process-declaration'(job) {
    if (!isObjectRecord(job.data)) {
      throw new Error('[process-declaration] Missing declarationId')
    }

    const {declarationId} = job.data

    if (typeof declarationId !== 'string' || !declarationId) {
      throw new Error('[process-declaration] Missing declarationId')
    }

    await processDeclaration(declarationId)
  },
}

export function startWorkers() {
  const connection = getConnection()

  return selectedWorkerNames(JOBS.map((job) => job.name)).map((name) => {
    const handler = handlers[name]

    const worker = new Worker(name, handler, {
      connection,
      concurrency: 1,
      ...(name === 'pull-gidaf-pdo' && {
        settings: {backoffStrategy: gidafRetryDelay},
      }),
    })

    worker.on('error', (error) => {
      Sentry.captureException(error)
    })

    worker.on('failed', (job, error) => {
      const message = error?.message ?? String(error)
      const stack = error?.stack ?? ''

      console.error(
        `[worker ${name}] Job ${job?.id} failed:`,
        message,
        stack ? `\n${stack}` : '',
      )

      Sentry.withScope((scope) => {
        scope.setTag('queue', name)
        scope.setContext('job', {
          id: job?.id,
          name: job?.name,
          data: job?.data,
        })
        Sentry.captureException(error)
      })
    })

    worker.on('completed', (job) => {
      console.log(`[worker ${name}] Job ${job.id} completed`)
    })

    return worker
  })
}
