import {Buffer} from 'node:buffer'
import {parentPort, workerData} from 'node:worker_threads'
import {parseReunionFile} from './connectors/reunion.js'
import {validationReport} from './declaration-validation-report.js'

const {typeCode, file} = workerData as {typeCode: string; file: Uint8Array}
const result = parseReunionFile({
  buffer: Buffer.from(file.buffer, file.byteOffset, file.byteLength),
  typeCode,
  // The API checks the actual extension, SheetJS checks the bytes.
  filename: 'declaration.xlsx',
})
parentPort?.postMessage(validationReport(result))
