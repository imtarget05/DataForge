"""Synthetic in-process check for the dashboard's cursor pagination client."""
from __future__ import annotations

import io
import shutil
import subprocess
import unittest

from analytics_server import application

NODE = shutil.which('node')


@unittest.skipUnless(NODE, 'Node.js is required to execute the embedded dashboard script')
class DashboardPaginationTests(unittest.TestCase):
    def test_dashboard_fetches_next_page_and_aggregates_all_synthetic_rows(self):
        responses = []

        def start_response(status, _headers):
            responses.append(status)

        html = b''.join(application({
            'PATH_INFO': '/', 'REQUEST_METHOD': 'GET', 'QUERY_STRING': '',
            'wsgi.input': io.BytesIO(), 'CONTENT_LENGTH': '0',
        }, start_response)).decode()
        script = html.split('<script>', 1)[1].split('</script>', 1)[0]
        harness = r"""
const requests = [];
const elements = new Map();
let datasetChanged = false;
function element() {
  return {value:'', textContent:'', className:'', children:[], appendChild(x){this.children.push(x)},
    replaceChildren(){this.children=[]}, setAttribute(){}, addEventListener(){}, colSpan:1};
}
for (const id of ['token','start','end','currency','status','chart','forecast-chart','revenue','paid','cancelled',
                  'rejects','quality-total','forecast-wape','forecast-source','forecast-note',
                  'range','rows','quality','filters','portfolio-dataset','portfolio-head',
                  'portfolio-rows']) elements.set(id, element());
elements.get('token').value = 'synthetic-token';
elements.get('currency').value = 'USD';
elements.get('portfolio-dataset').value = 'sales_performance';
const row = (event_date, revenue_cents, paid_bookings) => ({
  event_date, currency_code:'USD', revenue_cents, paid_bookings, cancelled_bookings:0, source_events:1
});
const freshness = {currency_code:'USD', stale:false,
  latest_updated_at:'2026-01-02T00:00:00+00:00', cdc:{state:'available',backlog_records:0}};
async function fetch(url) {
  requests.push(String(url));
  if (String(url).startsWith('/v1/analytics/portfolio-marts')) {
    return {ok:true,json:async()=>({dataset:'sales_performance',rows:[{date_key:'2026-01-01',revenue_cents:30}]})};
  }
  if (String(url).startsWith('/v1/analytics/forecast')) {
    return {ok:true,json:async()=>({candidate_wape:0.125,baseline_wape:0.2,source:'csv_fixture',
      holdout_points_source:'deterministic_synthetic_fixture',holdout_predictions:[
        {event_date:'2026-01-01',actual_revenue_cents:10,forecast_revenue_cents:9},
        {event_date:'2026-01-02',actual_revenue_cents:20,forecast_revenue_cents:21}
      ]})};
  }
  if (String(url).startsWith('/v1/analytics/quality')) {
    return {ok:true, json:async()=>({total_rejects:0,batch_rejects:0,cdc_quarantined:0,reasons:[]})};
  }
  const page = requests.filter(value=>value.startsWith('/v1/analytics/revenue')).length;
  if (datasetChanged && page === 2) {
    return {ok:false,status:409,json:async()=>({error:'analytics_snapshot_changed',restart:true})};
  }
  if (page === 1) return {ok:true,json:async()=>({
    rows:[row('2026-01-01',10,1)], freshness,
    page:{limit:100,has_more:true,next_cursor:'synthetic-opaque-next'}
  })};
  return {ok:true,json:async()=>({
    rows:[row('2026-01-02',20,2)], freshness,
    page:{limit:100,has_more:false,next_cursor:null}
  })};
}
const document = {getElementById:id=>elements.get(id), createElement:element, createElementNS:element};
"""
        assertions = r"""
loadData().then(() => {
  const revenueRequests = requests.filter(value=>value.startsWith('/v1/analytics/revenue'));
  if (revenueRequests.length !== 2) throw Error('expected two revenue page requests');
  if (!revenueRequests[1].includes('cursor=synthetic-opaque-next')) {
    throw Error('the second page did not use the returned cursor');
  }
  if (elements.get('revenue').textContent !== '30') throw Error('revenue total omitted a page');
  if (elements.get('paid').textContent !== '3') throw Error('booking total omitted a page');
  if (elements.get('forecast-wape').textContent !== '12.5%') throw Error('forecast WAPE was not rendered');
  if (elements.get('forecast-chart').children.length !== 1) throw Error('holdout forecast chart was not rendered');
  if (elements.get('portfolio-rows').children.length !== 1) throw Error('portfolio mart row was not rendered');
  datasetChanged = true;
  requests.length = 0;
  return loadData();
}).then(() => {
  if (!elements.get('status').textContent.includes('refresh to restart pagination')) {
    throw Error('snapshot conflict did not request a pagination restart');
  }
  console.log('synthetic pagination passed: 2 pages, totals verified, snapshot conflict requested restart');
}).catch(error => { console.error(error); process.exitCode = 1; });
"""
        result = subprocess.run(
            [NODE, '--unhandled-rejections=strict', '-'],
            input=harness + script + assertions, text=True, capture_output=True, timeout=10,
            check=False,
        )
        self.assertEqual(responses, ['200 OK'])
        self.assertEqual(result.returncode, 0, result.stderr or result.stdout)
        self.assertIn('2 pages, totals verified, snapshot conflict requested restart', result.stdout)


if __name__ == '__main__':
    unittest.main()
