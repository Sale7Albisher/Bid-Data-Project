"""Fetch full-year 2025 complaints without saving street addresses."""
import csv, hashlib, json, time
from urllib.request import urlopen
from urllib.parse import urlencode
from pathlib import Path

def fetch(offset):
    params = {'$select':'unique_key,created_date,incident_zip,incident_address',
              '$where':"agency='HPD' AND complaint_type='HEAT/HOT WATER' AND created_date >= '2025-01-01T00:00:00' AND created_date < '2026-01-01T00:00:00'",
              '$order':'created_date,unique_key','$limit':5000,'$offset':offset}
    for attempt in range(4):
        try:
            with urlopen('https://data.cityofnewyork.us/resource/erm2-nwe9.json?'+urlencode(params),timeout=90) as response:
                return json.load(response)
        except OSError:
            if attempt == 3: raise
            time.sleep(2**attempt)

seen=set()
out=Path('data/heat_history.tmp')
offset=0
out.parent.mkdir(parents=True, exist_ok=True)
with out.open('w',newline='') as f:
    writer=csv.writer(f)
    writer.writerow(['id','created','zip','address'])
    while True:
        rows=fetch(offset)
        for r in rows:
            z=r.get('incident_zip','').strip()
            a=' '.join(r.get('incident_address','').upper().split())
            if len(z)!=5 or not z.isdigit() or not a or r['unique_key'] in seen: continue
            seen.add(r['unique_key'])
            writer.writerow([r['unique_key'],r['created_date'],z,hashlib.sha256((z+'|'+a).encode()).hexdigest()])
        offset+=len(rows)
        print(offset,len(seen),flush=True)
        if len(rows)<5000: break
assert seen
out.replace('data/heat_history.csv')

