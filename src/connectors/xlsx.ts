import fs from 'node:fs'
import * as XLSX from 'xlsx'
import * as codePages from 'xlsx/dist/cpexcel.full'

// Enable Node file access and the encodings used by legacy XLS files.
XLSX.set_fs(fs)
XLSX.set_cptable(codePages)

export default XLSX
