"""Prove that a latest CDC delete tombstone removes the current booking fact."""
from __future__ import annotations
import os, subprocess, uuid
from datetime import date
import psycopg2
url=os.environ.get('DATAFORGE_DATABASE_URL'); mage=os.getenv('DATAFORGE_MAGE_BIN','mage')
if not url: raise SystemExit('Set DATAFORGE_DATABASE_URL')
def run(start=None,end=None):
    env=os.environ.copy()
    for key in ('DATAFORGE_REPLAY_START_DATE','DATAFORGE_REPLAY_END_DATE'): env.pop(key,None)
    if start:
        env['DATAFORGE_REPLAY_START_DATE']=start; env['DATAFORGE_REPLAY_END_DATE']=end
    result=subprocess.run([mage,'run','.','cdc_revenue_mart','--test'],cwd=os.path.dirname(os.path.dirname(__file__)),env=env,capture_output=True,text=True,timeout=300)
    if result.returncode: raise RuntimeError(result.stderr[-2000:])
booking='tombstone-e2e-'+uuid.uuid4().hex; first=booking+'-1'; deleted=booking+'-2'
with psycopg2.connect(url) as conn,conn.cursor() as cur:
    cur.execute('SELECT current_date::text'); today=cur.fetchone()[0]
try:
    with psycopg2.connect(url) as conn,conn.cursor() as cur:
        cur.execute('''INSERT INTO canonical_booking_events(event_id,booking_id,event_type,amount_cents,currency_code,event_time,is_deleted,source_partition,source_offset)
          VALUES (%s,%s,'paid',777,'USD',now(),false,9999,1),(%s,%s,'cancelled',777,'USD',now()+interval '1 second',true,9999,2)''',(first,booking,deleted,booking))
    run(today,today)
    with psycopg2.connect(url) as conn,conn.cursor() as cur:
        cur.execute('SELECT count(*) FROM cdc_fact_booking_state WHERE booking_id=%s',(booking,)); facts=cur.fetchone()[0]
        cur.execute("SELECT count(*) FROM cdc_gold_daily_revenue WHERE event_date=%s::date AND currency_code='USD'",(today,)); gold=cur.fetchone()[0]
    if facts: raise AssertionError('latest tombstone was resurrected into a booking fact')
    with psycopg2.connect(url) as conn,conn.cursor() as cur:
        date_value=date.fromisoformat(today)
        cur.execute('''INSERT INTO dim_date(date_key,calendar_year,calendar_quarter,calendar_month,day_of_month,day_of_week)
            VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT (date_key) DO NOTHING''',
            (today,date_value.year,(date_value.month-1)//3+1,date_value.month,date_value.day,date_value.isoweekday()))
        cur.execute('''INSERT INTO cdc_fact_booking_state(booking_id,date_key,booking_status,amount_cents,currency_code,source_events)
            VALUES (%s,%s,'paid',777,'USD',1) ON CONFLICT (booking_id) DO UPDATE SET date_key=excluded.date_key,
            booking_status=excluded.booking_status,amount_cents=excluded.amount_cents,currency_code=excluded.currency_code,source_events=excluded.source_events''',(booking,today))
    run()
    with psycopg2.connect(url) as conn,conn.cursor() as cur:
        cur.execute('SELECT count(*) FROM cdc_fact_booking_state WHERE booking_id=%s',(booking,))
        full_snapshot_facts=cur.fetchone()[0]
    if full_snapshot_facts: raise AssertionError('full snapshot preserved a fact for a deleted canonical booking')
    print({'result':'PASS','incremental_tombstone_fact_rows':facts,'full_snapshot_tombstone_fact_rows':full_snapshot_facts,'gold_rows_for_today':gold})
finally:
    with psycopg2.connect(url) as conn,conn.cursor() as cur:
        cur.execute('DELETE FROM canonical_booking_events WHERE event_id IN (%s,%s)',(first,deleted))
    run()
