import assert from 'node:assert/strict'
import {createHmac} from 'node:crypto'
import {once} from 'node:events'
import {type AddressInfo} from 'node:net'
import test from 'node:test'
import express from 'express'
import {createDeclarationWebhook} from './declaration-webhook.js'

void test('limite les échecs avant le traitement, accepte les envois signés et isole les sources derrière le proxy', async (t) => {
  const secret = 'local-test-only'
  const calls: string[] = []
  const app = express()
  app.use(
    '/hooks/declarations',
    createDeclarationWebhook({
      secret,
      behindProxy: true,
      limit: 2,
      enqueue: ({declarationId}) => {
        calls.push(declarationId)
        return Promise.resolve({id: declarationId})
      },
    }),
  )
  const server = app.listen(0, '127.0.0.1')
  await once(server, 'listening')
  t.after(
    () =>
      new Promise<void>((resolve) => {
        server.close(() => resolve())
      }),
  )
  const {port} = server.address() as AddressInfo
  const origin = 'http://127.0.0.1:' + port
  const body = '{ "event": "declaration.uploaded", "declarationId": "test" }'
  const valid = createHmac('sha256', secret).update(body).digest('hex')
  const send = (forwarded: string, signature: string) =>
    fetch(origin + '/hooks/declarations', {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        'x-forwarded-for': forwarded,
        'x-ple-signature': signature,
      },
      body,
    })

  for (let i = 0; i < 4; i++) {
    const res = await send('192.0.2.1', valid)
    assert.equal(res.status, 202)
    assert.deepEqual(await res.json(), {ok: true, jobId: 'test'})
  }
  assert.equal((await send('192.0.2.2, 192.0.2.1', '')).status, 401)
  assert.equal((await send('192.0.2.3, 192.0.2.1', '0'.repeat(64))).status, 401)
  const limited = await send('192.0.2.4, 192.0.2.1', '')
  assert.equal(limited.status, 429)
  assert.ok(Number(limited.headers.get('retry-after')) > 0)
  assert.equal((await send('192.0.2.2', valid)).status, 202)
  assert.deepEqual(calls, Array(5).fill('test'))
})

void test('prévalide un classeur signé sans créer de tâche et lie le format à la signature', async (t) => {
  const secret = 'validation-tests-only'
  const app = createDeclarationWebhook({
    secret,
    behindProxy: false,
    enqueue: () => assert.fail('Validation sans effet de bord'),
  })
  const server = app.listen(0, '127.0.0.1')
  await once(server, 'listening')
  t.after(
    () =>
      new Promise<void>((resolve) => {
        server.close(() => resolve())
      }),
  )
  const {port} = server.address() as AddressInfo
  const send = async (
    type: string,
    signature: string,
    body: Uint8Array<ArrayBuffer>,
  ) =>
    fetch(`http://127.0.0.1:${port}/validate?type=${type}`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/octet-stream',
        'X-PLE-Signature': signature,
      },
      body,
    })
  const {default: XLSX} = await import('./connectors/xlsx.js')
  const workbook = XLSX.utils.book_new()
  XLSX.utils.book_append_sheet(
    workbook,
    XLSX.utils.aoa_to_sheet([
      [],
      [],
      ['Date', '412 Riv. St Denis La Colline'],
      ['01/01/2026', -1],
    ]),
    'Volumes',
  )
  const file = new Uint8Array(
    XLSX.write(workbook, {bookType: 'xlsx', type: 'array'}) as ArrayBuffer,
  )
  const type = 'reunion_camion_citerne'
  const signature = createHmac('sha256', secret)
    .update(type + '\n')
    .update(file)
    .digest('hex')
  assert.equal((await send(type, '', file)).status, 401)
  assert.equal((await send('reunion_multi_param', signature, file)).status, 401)
  assert.equal((await send(type, signature, new Uint8Array([0]))).status, 401)
  const response = await send(type, signature, file)
  assert.equal(response.status, 200)
  const result = (await response.json()) as {
    version: string
    errors: Record<string, unknown>[]
  }
  assert.equal(result.version, '2.0.0')
  assert.equal(result.errors[0].cell, 'B4')
  assert.equal(result.errors[0].severity, 'error')
  assert.equal(result.errors[0].code, 'INVALID_VALUE')
  assert.ok(!('rawValue' in result.errors[0]))
  assert.ok(!('filename' in result.errors[0]))
})
