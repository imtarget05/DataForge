import assert from 'node:assert/strict'
import {randomUUID} from 'node:crypto'

const base = (process.env.EDGE_DEMO_URL || 'http://127.0.0.1:8799').replace(/\/$/, '')
const session = randomUUID()
const query = new URLSearchParams({session, currency: 'USD', period: '14'})
async function get(path = '/api/ledger?' + query) {
  const response = await fetch(base + path)
  return {status: response.status, body: await response.json()}
}
async function post(action, headers = {}) {
  const response = await fetch(base + '/api/ledger', {method: 'POST',
    headers: {'Content-Type': 'application/json', Origin: base, ...headers},
    body: JSON.stringify({session, currency: 'USD', period: 14, action})})
  return {status: response.status, body: await response.json()}
}
assert.equal((await get('/api/ledger?currency=USD&period=14&session=bad')).status, 400)
assert.equal((await get('/api/ledger?currency=USD&period=31&session='+session)).status, 400)
assert.equal((await post('reconcile', {Origin: 'https://example.invalid'})).status, 403)
assert.equal((await fetch(base + '/api/ledger', {method: 'POST',
  headers: {'Content-Type': 'text/plain'}, body: '{}'})).status, 415)
const initial = await get()
assert.equal(initial.status, 200)
assert.equal(initial.body.source, 'Cloudflare D1 · synthetic fixture')
assert.equal(initial.body.records.filter(row => row.status === 1).length, 3)
assert.equal(initial.body.records.filter(row => row.status === 2).length, 1)
assert.equal(initial.body.records.filter(row => row.status === 3).length, 1)
assert.equal((await post('add_late')).body.changed, 1)
assert.equal((await post('add_late')).body.changed, 0)
assert.equal((await get()).body.records.filter(row => row.status === 1).length, 4)
const reconciled = await post('reconcile')
assert.equal(reconciled.status, 200)
assert.equal(reconciled.body.changed, 4)
assert.equal((await post('reconcile')).body.changed, 0)
assert.equal((await get()).body.records.filter(row => row.status === 1).length, 0)
const foreignSession = new URLSearchParams({session: randomUUID(), currency: 'USD', period: '14'})
assert.equal((await get('/api/ledger?' + foreignSession)).body.records.filter(row => row.status === 1).length, 3)
assert.equal((await get()).body.records.filter(row => row.status === 2).length, 1)
assert.equal((await get()).body.records.filter(row => row.status === 3).length, 1)
assert.equal((await post('reset')).status, 200)
assert.equal((await get()).body.records.filter(row => row.status === 1).length, 3)
console.log('PASS D1 edge ledger: validation, late event, replay, persistence, reset')
