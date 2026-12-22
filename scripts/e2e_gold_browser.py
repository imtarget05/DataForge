"""Run from the repository root against the local PostgreSQL sandbox."""
import json
import os
import secrets
import socket
import subprocess
import sys
import tempfile
import time
from urllib.request import urlopen

import psycopg2
from scripts.e2e_gold_fastapi import setting

BROWSER = """
const {chromium} = require('playwright');
(async () => {
 const input = JSON.parse(require('fs').readFileSync(0,'utf8'));
 const browser = await chromium.launch({channel:'chrome'});
 try {
  const page = await browser.newPage();
  await page.goto(input.url);
  const denied=await page.request.get(input.url+'/v1/analytics/revenue?currency_code=USD');
  require('assert').strictEqual(denied.status(),401);
  console.log('PASS unauthenticated revenue denied 401');
  await page.fill('#token', input.token);
  for (const currency of ['USD','EUR']) {
   await page.selectOption('#currency', currency);
   await page.click('#filters button');
   await page.waitForFunction(c => document.querySelector('#status').innerText.includes(c+' daily rows'), currency, {timeout:10000});
   const actual = await page.locator('#rows tr').evaluateAll(rows => rows.map(r =>
     Array.from(r.cells).slice(0,3).map(c=>c.innerText.replace(/,/g,''))));
   require('assert').deepStrictEqual(actual,input.expected[currency]);
   if(process.env.PORTFOLIO_BROWSER_EVIDENCE){
     await page.screenshot({path:process.env.PORTFOLIO_BROWSER_EVIDENCE+'/dataforge-'+currency+'.png',
       fullPage:true,maskColor:'#d7e6e0',mask:[page.locator('#token')]});
   }
   console.log(currency, actual.length, 'dashboard rows matched SQL');
  }
 } finally {await browser.close()}
})().catch(e=>{console.error(e.message);process.exitCode=1});
"""


def main():
    dsn = psycopg2.extensions.make_dsn(
        host='127.0.0.1', port=55433, user=setting('POSTGRES_USER'),
        password=setting('POSTGRES_PASSWORD'), dbname=setting('POSTGRES_DB'))
    expected = {}
    with psycopg2.connect(dsn) as db, db.cursor() as cur:
        for currency in ('USD', 'EUR'):
            cur.execute("""SELECT event_date::text,currency_code,revenue_cents::text
                           FROM gold_daily_revenue WHERE currency_code=%s ORDER BY event_date""",
                        (currency,))
            expected[currency] = cur.fetchall()
            assert expected[currency]
    with tempfile.TemporaryDirectory() as tmp, socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        url = f'http://127.0.0.1:{sock.getsockname()[1]}'
        token = secrets.token_hex(32)
        env = dict(os.environ, DATAFORGE_DATABASE_URL=dsn, DATAFORGE_ANALYTICS_TOKEN=token,
                   DATAFORGE_MONITORING_DB=tmp+'/audit.db')
        server = subprocess.Popen([sys.executable, '-m', 'uvicorn', 'analytics_api:app',
                                   '--fd', str(sock.fileno()), '--no-access-log'],
                                  pass_fds=(sock.fileno(),), env=env)
        try:
            for _ in range(50):
                try:
                    with urlopen(url+'/healthz', timeout=1) as response:
                        if response.status == 200:
                            break
                except OSError:
                    time.sleep(.1)
            else:
                raise RuntimeError('server unavailable')
            subprocess.run(['node', '-e', BROWSER], check=True, timeout=45, text=True,
                           input=json.dumps(dict(url=url, token=token, expected=expected)))
        finally:
            server.terminate()
            server.wait(timeout=10)


if __name__ == '__main__':
    main()
