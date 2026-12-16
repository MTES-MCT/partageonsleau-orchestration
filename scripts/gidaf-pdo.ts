import {writeFile} from 'node:fs/promises'
import {parseArgs} from 'node:util'
import {
  BLV_ZONE,
  GidafPdoPause,
  runGidafPdo,
  scheduledGidafTargets,
} from '../src/jobs/pull-gidaf-pdo.js'

const help =
  'Usage : gidaf-pdo [--env-file <fichier>] [--zone <code-ou-UUID>] [--annee <AAAA>] [--site <code AIOT à 10 chiffres>] [--sortie <nouveau-fichier.json>] [--dry-run | --apply]'
let outputFile: string | undefined
async function publish(report: unknown) {
  const json = JSON.stringify(report, null, 2)
  console.log(json)
  if (outputFile) {
    try {
      await writeFile(outputFile, json + '\n', {flag: 'wx', mode: 0o600})
    } catch (error) {
      console.error(
        'Écriture du bilan impossible.',
        error instanceof Error ? error.message : outputFile,
      )
      process.exitCode = 1
    }
  }
}

try {
  const {values} = parseArgs({
    options: {
      zone: {type: 'string'},
      annee: {type: 'string'},
      site: {type: 'string', multiple: true},
      'dry-run': {type: 'boolean'},
      apply: {type: 'boolean'},
      sortie: {type: 'string'},
      'env-file': {type: 'string'},
      help: {type: 'boolean'},
    },
  })
  if (values.help) console.log(help)
  else {
    if (values['env-file']) process.loadEnvFile(values['env-file'])
    const zone = (values.zone ?? BLV_ZONE).trim()
    const year =
      values.annee === undefined
        ? scheduledGidafTargets(new Date(), zone)[0].year
        : Number(values.annee)
    if (
      !zone ||
      (values.annee !== undefined && !/^\d{4}$/u.test(values.annee)) ||
      values.site?.some((code) => !/^\d{10}$/u.test(code)) ||
      (values['dry-run'] && values.apply)
    )
      throw new Error(help)
    const dryRun = !values.apply
    console.log(
      `GIDAF PDO · ${dryRun ? 'simulation' : 'application'} · ${zone} · ${year}`,
    )
    outputFile = values.sortie
    const codes = values.site ? [...new Set(values.site)] : undefined
    const result = await runGidafPdo(
      {pending: [{zone, year, codes}], summaries: []},
      {dryRun},
    )
    await publish(result)
    if (result.pending.length) process.exitCode = 1
  }
} catch (error) {
  if (error instanceof GidafPdoPause)
    await publish({...error.state, retryAfterMs: error.retryAfterMs})
  console.error(error instanceof Error ? error.message : 'Échec GIDAF PDO.')
  process.exitCode = 1
}
