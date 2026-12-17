import {Buffer} from 'node:buffer'
import {
  getReunionDiagnostics,
  REUNION_PARSER_VERSION,
} from './connectors/reunion.js'
import type {ReunionParseResult} from './connectors/reunion-types.js'

// Cap the public response before it crosses the thread boundary. The API also
// keeps successful checks alongside the antivirus verdict in a 32 KiB cache.
const MAX_BYTES = 24 * 1024
const MAX_DETAILS = 100
type Issue = ReturnType<typeof getReunionDiagnostics>['errors'][number]

export function validationReport(result: ReunionParseResult) {
  if (result.errors.length <= MAX_DETAILS) {
    const report = getReunionDiagnostics(result)
    if (Buffer.byteLength(JSON.stringify(report)) <= MAX_BYTES) return report
  }

  // Preserve totals and the first location for each repeated issue. A late
  // blocking error must still prevent submission even after the detail limit.
  const groups = new Map<string, Issue & {count: number}>()
  const omitted = {error: 0, warning: 0}
  let bytes = 1024 // envelope, counters, delimiters and overflow messages
  for (const {
    code,
    severity,
    sheet,
    column,
    row,
    cell,
    message,
  } of result.errors) {
    const key = JSON.stringify([severity, code, sheet, column, message])
    const group = groups.get(key)
    if (group) {
      group.count++
      continue
    }
    const issue = {code, severity, sheet, column, row, cell, message, count: 1}
    const size = Buffer.byteLength(JSON.stringify(issue)) + 12
    if (groups.size >= MAX_DETAILS || bytes + size > MAX_BYTES) {
      omitted[severity]++
      continue
    }
    groups.set(key, issue)
    bytes += size
  }

  const errors = [...groups.values()]
  for (const severity of ['error', 'warning'] as const) {
    if (omitted[severity]) {
      errors.push({
        code: 'ADDITIONAL_ISSUES',
        severity,
        count: omitted[severity],
        message:
          'D’autres anomalies ne sont pas détaillées. Vérifiez à nouveau le fichier après correction.',
        sheet: undefined,
        row: undefined,
        column: undefined,
        cell: undefined,
      })
    }
  }
  return {version: REUNION_PARSER_VERSION, compact: true, errors}
}
