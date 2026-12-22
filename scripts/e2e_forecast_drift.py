"""Exercise authenticated forecast serving and honest covariate-drift reporting."""
from __future__ import annotations
import io,json,os,sys
from pathlib import Path
import pandas as pd
import sqlite3
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
os.environ.setdefault('DATAFORGE_ANALYTICS_TOKEN','local-e2e-drift-token')
from analytics_server import application

def request(path,method='GET',body=None,token=None):
 raw=json.dumps(body).encode() if body is not None else b''
 env={'REQUEST_METHOD':method,'PATH_INFO':path,'QUERY_STRING':'','CONTENT_LENGTH':str(len(raw)),'wsgi.input':io.BytesIO(raw)}
 if token: env['HTTP_AUTHORIZATION']=f'Bearer {token}'
 result={}; data=b''.join(application(env,lambda status,_headers:result.update(status=int(status.split()[0]))))
 return result['status'],json.loads(data)

def main():
 token=os.environ['DATAFORGE_ANALYTICS_TOKEN']; manifest=json.loads((ROOT/'artifacts/forecast_model.json').read_text())
 db_path=Path(os.environ.get('DATAFORGE_MONITORING_DB',str(ROOT/'artifacts/model_monitoring.sqlite3')))
 with sqlite3.connect(db_path) as db:
  db.execute('''CREATE TABLE IF NOT EXISTS forecast_observations(id text PRIMARY KEY, created_at text NOT NULL DEFAULT CURRENT_TIMESTAMP, target_date text NOT NULL, model_version text NOT NULL, history_json text NOT NULL)''')
  db.execute('DELETE FROM forecast_observations WHERE model_version=?',(str(manifest['model_version']),))
 unauth,_=request('/v1/models/drift'); before_status,before=request('/v1/models/drift',token=token)
 frame=pd.read_csv(ROOT/'fixtures/forecast_daily_revenue.csv')
 history=[float(value) for value in frame.revenue_cents.iloc[-14:]]
 from datetime import date,timedelta
 target=(date.fromisoformat(manifest['last_observed_date'])+timedelta(days=1)).isoformat()
 predictions=[]
 for _ in range(5): predictions.append(request('/v1/predict','POST',{'date':target,'history':[10_000_000.0]*14},token)[0])
 after_status,after=request('/v1/models/drift',token=token)
 result={'result':'PASS','unauthenticated_status':unauth,'before_status':before_status,'before_drift_status':before['status'],
         'prediction_statuses':predictions,'after_status':after_status,'after_drift_status':after['status'],
         'prediction_windows':after.get('prediction_windows'),'labels_available':after.get('labels_available'),
         'psi':after.get('psi'),'threshold':after.get('threshold')}
 if not(unauth==401 and before_status==200 and before['status']=='unknown' and predictions==[200]*5 and after_status==200 and after['status']=='drift' and after['labels_available'] is False): result['result']='FAIL'
 print(json.dumps(result));return 0 if result['result']=='PASS' else 1
if __name__=='__main__': raise SystemExit(main())
