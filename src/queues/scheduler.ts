import {isSchedulerEnabled} from './execution-options.js'
import {isRivesEtEauxEnabled} from '../jobs/pull-rives-et-eaux.js'
import {isGidafPdoEnabled} from '../jobs/pull-gidaf-pdo.js'
import {JOBS, getQueue} from './config.js'

export async function startScheduler() {
  if (!isSchedulerEnabled()) return
  for (const job of JOBS) {
    if (!('cron' in job) || !job.cron) {
      continue
    }

    const queue = getQueue(job.name)

    if (!queue) {
      console.log(
        `[bullmq] Queue ${job.name} non disponible, planification ignorée`,
      )
      continue
    }

    if (
      (job.name === 'pull-rives-et-eaux' && !isRivesEtEauxEnabled()) ||
      (job.name === 'pull-gidaf-pdo' && !isGidafPdoEnabled())
    ) {
      await queue.removeJobScheduler(`${job.name}-daily`)
      continue
    }

    if (job.name === 'pull-gidaf-pdo') {
      await queue.setGlobalConcurrency(1)
      // Let a provider Retry-After pause all occurrences, including the following day.
      await queue.setGlobalRateLimit(1, 1000)
    }

    await queue.upsertJobScheduler(
      `${job.name}-daily`,
      {
        pattern: job.cron,
        ...('timeZone' in job ? {tz: job.timeZone} : {}),
      },
      {
        name: job.name,
        data: {
          trigger: 'scheduler',
        },
        opts: {
          removeOnComplete:
            job.name === 'pull-gidaf-pdo'
              ? {age: 30 * 24 * 3600, count: 30}
              : true,
          removeOnFail: false,
          attempts: 3,
          backoff: {
            type: job.name === 'pull-gidaf-pdo' ? 'gidaf-pdo' : 'exponential',
            delay: 5000,
          },
        },
      },
    )
  }
}
