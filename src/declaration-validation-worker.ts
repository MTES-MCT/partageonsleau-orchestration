import {Buffer} from 'node:buffer'
import {parentPort, workerData} from 'node:worker_threads'
import {getReunionDiagnostics, parseReunionFile} from './connectors/reunion.js'

const {typeCode, file} = workerData as {typeCode: string; file: Uint8Array}
const result = parseReunionFile({
  buffer: Buffer.from(file.buffer, file.byteOffset, file.byteLength),
  typeCode,
  // The API checks the actual extension, SheetJS checks the bytes.
  filename: 'declaration.xlsx',
})
parentPort?.postMessage(getReunionDiagnostics(result))
