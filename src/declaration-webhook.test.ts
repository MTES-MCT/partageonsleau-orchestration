import assert from 'node:assert/strict'
import {createHmac} from 'node:crypto'
import {once} from 'node:events'
import {type AddressInfo} from 'node:net'
import test from 'node:test'
import express from 'express'
import {createDeclarationWebhook} from './declaration-webhook.js'

await test('limite les échecs avant le traitement, accepte les envois signés et isole les sources derrière le proxy', async (t) => {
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
