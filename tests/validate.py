"""Local checks for generated CSVs and event notebook (no Databricks runtime)."""
import csv, json, collections, io, contextlib, runpy, time, ast
from pathlib import Path
from decimal import Decimal
from unittest.mock import patch
R=Path(__file__).resolve().parents[1]
def read(name):
    with (R/'data'/name).open() as f: return list(csv.DictReader(f))
c,p,o=map(read,['customers.csv','products.csv','orders_2026_h1.csv'])
assert (len(c),len(p),len(o))==(1000,197,13717)
customers={x['customer_id']:x for x in c}; products={x['product_id']:x for x in p}
assert len(customers)==len(c) and len(products)==len(p)
byid=collections.defaultdict(list)
for row in o: byid[row['order_line_id']].append(row)
assert all(all(x==rs[0] for x in rs) for rs in byid.values())
assert sum(len(rs)>1 for rs in byid.values())==234
assert sum(int(x['quantity'])<=0 for x in o)==259
valid=[rs[0] for rs in byid.values() if int(rs[0]['quantity'])>0]
assert len(valid)==13228
silver=[x for x in valid if x['status'].lower()!='cancelled']; assert len(silver)==11061
assert all(x['customer_id'] in customers and x['product_id'] in products for x in silver)
completed=[x for x in silver if x['status'].lower()=='completed']
revenue=sum(Decimal(x['unit_price'])*int(x['quantity']) for x in completed)
category=collections.defaultdict(Decimal); daily=collections.defaultdict(Decimal); cust=collections.defaultdict(Decimal)
for x in completed:
    amt=Decimal(x['unit_price'])*int(x['quantity'])
    category[products[x['product_id']]['category']]+=amt
    daily[x['order_ts'][:10]]+=amt; cust[x['customer_id']]+=amt
assert sum(category.values())==sum(daily.values())==sum(cust.values())==revenue
class FakeFS:
    def __init__(self): self.files={}
    def mkdirs(self,p): pass
    def put(self,p,content,overwrite=False):
        assert p not in self.files and not overwrite
        self.files[p]=content
class DBUtils:
    fs=FakeFS()
with patch.object(time,'sleep',lambda _:None), contextlib.redirect_stdout(io.StringIO()):
    runpy.run_path(str(R/'notebooks/04_stream_events.py'),init_globals={'dbutils':DBUtils()})
files=DBUtils.fs.files
assert len(files)==60
assert all(len(v.splitlines())==25 for v in files.values())
events=[json.loads(s) for v in files.values() for s in v.splitlines()]
assert len(events)==len({e['event_id'] for e in events})==len({e['order_id'] for e in events})==1500
assert all(e['customer_id'] in customers and e['product_id'] in products for e in events)
for f in R.rglob('*.py'): ast.parse(f.read_text(), filename=str(f))
job=json.loads((R/'config/job.example.json').read_text()); assert job['schedule']['pause_status']=='PAUSED'
assert [t.get('depends_on',[]) for t in job['tasks']]==[[],[{'task_key':'bronze_ingestion'}],[{'task_key':'silver_layer'}]]
print(json.dumps({'customers':len(c),'products':len(p),'bronze_orders':len(o),'duplicate_line_ids':234,'invalid_quantity_rows':259,'valid_deduplicated':len(valid),'silver_non_cancelled':len(silver),'completed_lines':len(completed),'completed_revenue':str(revenue),'categories':{k:str(v) for k,v in sorted(category.items())},'simulated_files':len(files),'simulated_events':len(events),'validation':'PASS: local CSV, Decimal reconciliation, mocked file writer, Python syntax and job JSON checks only'},indent=2))
