const assert = require('node:assert/strict')
const fs = require('node:fs/promises')
const http = require('node:http')
const path = require('node:path')
const {chromium} = require('playwright')

const root = path.resolve(__dirname, '../../public-demo')
const assets = new Map([
  ['/', ['index.html', 'text/html; charset=utf-8']],
  ['/app.js', ['app.js', 'text/javascript; charset=utf-8']],
  ['/style.css', ['style.css', 'text/css; charset=utf-8']],
])

async function main() {
  let server
  let url = process.env.PUBLIC_DEMO_URL?.replace(/\/$/, '')
  if (!url) {
    server = http.createServer(async (request, response) => {
      const asset = assets.get(new URL(request.url, 'http://localhost').pathname)
      if (!asset) { response.writeHead(404); response.end(); return }
      const body = await fs.readFile(path.join(root, asset[0]))
      response.writeHead(200, {'Content-Type': asset[1]})
      response.end(body)
    })
    await new Promise(resolve => server.listen(0, '127.0.0.1', resolve))
    url = `http://127.0.0.1:${server.address().port}`
  }
  const browser = await chromium.launch({channel: 'chrome', headless: true})
  try {
    const page = await browser.newPage({acceptDownloads: true,
      viewport: {width: 1440, height: 900}})
    const errors = []
    page.on('pageerror', error => errors.push(error.message))
    const initialApi = page.waitForResponse(response => response.url().includes('/api/ledger'))
    await page.goto(url)
    await initialApi
    assert.match(await page.title(), /DataForge/)
    assert.equal(await page.locator('#pending').innerText(), '3')
    const before = await page.locator('#net').innerText()
    await page.click('#late')
    await page.waitForFunction(() => document.querySelector('#pending')?.textContent === '4')
    assert.equal(await page.locator('#pending').innerText(), '4')
    await page.click('#run')
    await page.waitForFunction(() => document.querySelector('#pending')?.textContent === '0')
    assert.equal(await page.locator('#pending').innerText(), '0')
    const after = await page.locator('#net').innerText()
    assert.notEqual(after, before)
    await page.click('#run')
    await page.waitForFunction(() => document.querySelector('#result')?.textContent.includes('0 giao dịch mới'))
    assert.equal(await page.locator('#net').innerText(), after)
    assert.match(await page.locator('#result').innerText(), /0 giao dịch mới/)
    const reloadApi = page.waitForResponse(response => response.url().includes('/api/ledger'))
    await page.reload()
    await reloadApi
    await page.waitForFunction(expected => document.querySelector('#net')?.textContent.trim() === expected, after)
    assert.equal(await page.locator('#net').innerText(), after)

    const downloadReady = page.waitForEvent('download')
    await page.click('#export')
    const download = await downloadReady
    assert.match(download.suggestedFilename(), /DataForge-USD-202611\.csv/)
    const csv = await fs.readFile(await download.path(), 'utf8')
    assert.match(csv, /Mã,Ngày,Giờ,Kênh,Số tiền,Đơn vị,Trạng thái/)
    assert.match(csv, /DF-893001/)
    await page.selectOption('#currency', 'EUR')
    await page.waitForFunction(() => document.querySelector('#net')?.textContent.includes('EUR'))
    assert.match(await page.locator('#net').innerText(), /EUR/)
    await page.click('#reset')
    await page.waitForFunction(() => document.querySelector('#pending')?.textContent === '3' &&
      document.querySelector('#net')?.textContent.includes('USD'))
    assert.equal(await page.locator('#pending').innerText(), '3')
    assert.equal(await page.locator('#net').innerText(), before)

    await page.setViewportSize({width: 390, height: 844})
    await page.reload()
    assert.equal(await page.locator('#run').isVisible(), true)
    assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth + 1), true)
    assert.deepEqual(errors, [])
    console.log('PASS DataForge browser: late event, idempotent replay, persistence, CSV, currency, reset, mobile')
  } finally {
    await browser.close()
    if (server) await new Promise(resolve => server.close(resolve))
  }
}

main().catch(error => { console.error(error); process.exitCode = 1 })
