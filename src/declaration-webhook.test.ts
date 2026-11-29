import assert from 'node:assert/strict'
import {createHmac} from 'node:crypto'
import {once} from 'node:events'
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
      async enqueue({declarationId}) {
        calls.push(declarationId)
        return {id: declarationId}
      },
    }),
  )
  const server = app.listen(0, '127.0.0.1')
  await once(server, 'listening')
  t.after(
    async () =>
      new Promise<void>((resolve) => {
        server.close(() => {
          resolve()
        })
      }),
  )
  const address = server.address()
  assert.ok(address && typeof address === 'object')
  const {port} = address
  const origin = 'http://127.0.0.1:' + port
  const body = '{ "event": "declaration.uploaded", "declarationId": "test" }'
  const valid = createHmac('sha256', secret).update(body).digest('hex')
  const send = async (forwarded: string, signature: string) =>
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
    const response = await send('192.0.2.1', valid)
    assert.equal(response.status, 202)
    assert.deepEqual(await response.json(), {ok: true, jobId: 'test'})
  }

  const missingSignature = await send('192.0.2.2, 192.0.2.1', '')
  assert.equal(missingSignature.status, 401)
  const invalidSignature = await send('192.0.2.3, 192.0.2.1', '0'.repeat(64))
  assert.equal(invalidSignature.status, 401)
  const limited = await send('192.0.2.4, 192.0.2.1', '')
  assert.equal(limited.status, 429)
  assert.ok(Number(limited.headers.get('retry-after')) > 0)
  const otherClient = await send('192.0.2.2', valid)
  assert.equal(otherClient.status, 202)
  assert.deepEqual(calls, Array.from({length: 5}).fill('test'))
})
