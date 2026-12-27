const CHANNELS = ['Thẻ quốc tế', 'Chuyển khoản', 'Ví điện tử', 'QR Pay']
const SESSION = /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i

function reply(body, status = 200) {
  return Response.json(body, {status, headers: {'Cache-Control': 'no-store',
    'X-Content-Type-Options': 'nosniff'}})
}

function input(request, values) {
  const url = new URL(request.url)
  const session = values?.session ?? url.searchParams.get('session')
  const currency = values?.currency ?? url.searchParams.get('currency')
  const period = Number(values?.period ?? url.searchParams.get('period'))
  if (!SESSION.test(session ?? '') || !['USD', 'EUR'].includes(currency) ||
      ![7, 14, 30].includes(period)) return null
  return {session, currency, period}
}

async function records(db, {session, currency, period}) {
  const base = await db.prepare(`SELECT tx_id AS id, day, time, channel,
    amount_cents AS amount, pending FROM demo_transactions
    WHERE currency=? AND day>? ORDER BY row_id`).bind(currency, 30 - period).all()
  const actions = await db.prepare(`SELECT tx_id, action FROM demo_session_actions
    WHERE session_id=? AND currency=?`).bind(session, currency).all()
  const posted = new Set(actions.results.filter(row => row.action === 'posted').map(row => row.tx_id))
  const rows = [...base.results]
  if (actions.results.some(row => row.action === 'late')) {
    rows.push({id: currency === 'USD' ? 'DF-893001' : 'DF-893002', day: 29,
      time: '19:50', channel: CHANNELS[1], amount: 12345, pending: 1, late: true})
  }
  const seen = new Set()
  return rows.map(row => {
    const status = row.amount <= 0 ? 3 : seen.has(row.id) ? 2 :
      row.pending && !posted.has(row.id) ? 1 : 0
    if (status < 2) seen.add(row.id)
    return {...row, status}
  }).reverse()
}

export async function onRequestGet({request, env}) {
  const scope = input(request)
  if (!scope) return reply({error: 'invalid_query'}, 400)
  if (!env.DEMO_DB) return reply({error: 'database_unavailable'}, 503)
  try {
    const actionRows = await env.DEMO_DB.prepare(`SELECT action FROM demo_session_actions
      WHERE session_id=? AND currency=? AND action='late' LIMIT 1`)
      .bind(scope.session, scope.currency).all()
    return reply({records: await records(env.DEMO_DB, scope),
      source: 'Cloudflare D1 · synthetic fixture', currency: scope.currency,
      period: scope.period, late_added: actionRows.results.length > 0})
  } catch (_) {
    return reply({error: 'database_unavailable'}, 503)
  }
}

export async function onRequestPost({request, env}) {
  if (request.headers.get('content-type')?.split(';')[0] !== 'application/json') {
    return reply({error: 'json_required'}, 415)
  }
  if (Number(request.headers.get('content-length') ?? 0) > 1024) {
    return reply({error: 'payload_too_large'}, 413)
  }
  const origin = request.headers.get('origin')
  if (origin && origin !== new URL(request.url).origin) return reply({error: 'origin_denied'}, 403)
  let body
  try { body = await request.json() } catch (_) { return reply({error: 'invalid_json'}, 400) }
  const scope = input(request, body)
  if (!scope || !['add_late', 'reconcile', 'reset'].includes(body.action)) {
    return reply({error: 'invalid_action'}, 400)
  }
  if (!env.DEMO_DB) return reply({error: 'database_unavailable'}, 503)
  try {
    const db = env.DEMO_DB
    if (body.action === 'reset') {
      await db.prepare('DELETE FROM demo_session_actions WHERE session_id=?').bind(scope.session).run()
      return reply({changed: 0, amount_cents: 0})
    }
    if (body.action === 'add_late') {
      const id = scope.currency === 'USD' ? 'DF-893001' : 'DF-893002'
      const result = await db.prepare(`INSERT OR IGNORE INTO demo_session_actions
        (session_id,currency,tx_id,action) VALUES(?,?,?,'late')`)
        .bind(scope.session, scope.currency, id).run()
      return reply({changed: result.meta.changes, amount_cents: result.meta.changes ? 12345 : 0})
    }
    const pending = (await records(db, scope)).filter(row => row.status === 1)
    if (!pending.length) return reply({changed: 0, amount_cents: 0})
    const statements = pending.map(row => db.prepare(`INSERT OR IGNORE INTO demo_session_actions
      (session_id,currency,tx_id,action) VALUES(?,?,?,'posted')`)
      .bind(scope.session, scope.currency, row.id))
    const results = await db.batch(statements)
    const changed = results.reduce((sum, result) => sum + result.meta.changes, 0)
    return reply({changed, amount_cents: results.reduce((sum, result, index) =>
      sum + (result.meta.changes ? pending[index].amount : 0), 0)})
  } catch (_) {
    return reply({error: 'database_unavailable'}, 503)
  }
}
