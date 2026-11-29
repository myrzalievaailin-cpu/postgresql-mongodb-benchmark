"""Single-node durable, individual-write benchmark. Run from activated venv."""
import csv, time, threading, random, statistics, math
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import psycopg, psutil
from pymongo import MongoClient
from pymongo.write_concern import WriteConcern

N = 1000
CLIENTS = (1, 4, 8)
SIZES = (1024, 4096)
REPEATS = 5
OUT = Path("main_results.csv")
FIELDS = ("database","repeat","clients","payload_bytes","records","elapsed_seconds",
          "records_per_second","latency_median_ms","latency_p95_ms",
          "vm_cpu_percent","vm_ram_peak_mib","samples")
def pgconn():
    return psycopg.connect("dbname=write_benchmark", autocommit=True)
def setup(db):
    if db == "PostgreSQL":
        with pgconn() as c:
            for key in ("fsync","synchronous_commit","full_page_writes"):
                if c.execute("SHOW "+key).fetchone()[0] != "on":
                    raise RuntimeError(key+" is not on")
            c.execute("CREATE TABLE IF NOT EXISTS main_writes (id integer PRIMARY KEY, payload text NOT NULL)")
            c.execute("TRUNCATE main_writes")
    else:
        with MongoClient("mongodb://127.0.0.1:27017") as m:
            d=m.write_benchmark
            d.drop_collection("main_writes")
            d.create_collection("main_writes")
def run(db, clients, size):
    setup(db)
    payload="x"*size
    ready=threading.Barrier(clients+1, timeout=30)
    go=threading.Event()
    stop=threading.Event()
    ram=[]
    def monitor():
        while not stop.is_set():
            ram.append(psutil.virtual_memory().used/1048576)
            stop.wait(.05)
    def worker(k):
        lat=[]
        if db=="PostgreSQL":
            conn=pgconn()
            conn.execute("SET synchronous_commit=on")
            def insert(i): conn.execute("INSERT INTO main_writes VALUES (%s,%s)",(i,payload))
        else:
            conn=MongoClient("mongodb://127.0.0.1:27017")
            conn.admin.command("ping")
            col=conn.write_benchmark.get_collection("main_writes",write_concern=WriteConcern(w=1,j=True))
            def insert(i): col.insert_one({"_id":i,"payload":payload})
        try:
            ready.wait()
            go.wait()
            for i in range(k,N,clients):
                t=time.perf_counter_ns()
                insert(i)
                lat.append((time.perf_counter_ns()-t)/1e6)
            return lat
        finally: conn.close()
    with ThreadPoolExecutor(max_workers=clients) as pool:
        futures=[pool.submit(worker,k) for k in range(clients)]
        ready.wait()
        mon=threading.Thread(target=monitor)
        mon.start()
        psutil.cpu_percent(None)
        start=time.perf_counter()
        go.set()
        try: lat=[x for f in futures for x in f.result()]
        finally:
            elapsed=time.perf_counter()-start
            cpu=psutil.cpu_percent(None)
            stop.set(); mon.join()
    if db=="PostgreSQL":
        with pgconn() as c: count=c.execute("SELECT count(*) FROM main_writes").fetchone()[0]
    else:
        with MongoClient("mongodb://127.0.0.1:27017") as m: count=m.write_benchmark.main_writes.count_documents({})
    if count!=N or len(lat)!=N: raise RuntimeError(f"count mismatch: {count}, {len(lat)}")
    lat.sort()
    return (count,elapsed,N/elapsed,statistics.median(lat),lat[math.ceil(.95*N)-1],cpu,max(ram),len(ram))
def main():
    if OUT.exists(): raise SystemExit("main_results.csv already exists; rename it before running again.")
    rng=random.Random(77702)
    scenarios=[(r,c,s) for r in range(1,REPEATS+1) for c in CLIENTS for s in SIZES]
    rng.shuffle(scenarios)
    with OUT.open("x",newline="") as f:
        w=csv.writer(f); w.writerow(FIELDS); f.flush()
        for r,c,s in scenarios:
            dbs=["PostgreSQL","MongoDB"]; rng.shuffle(dbs)
            for db in dbs:
                time.sleep(2)
                values=run(db,c,s)
                w.writerow((db,r,c,s,*values)); f.flush()
                print(f"{db} repeat={r} clients={c} payload={s}: {values[2]:.1f} records/s",flush=True)
    print("Saved",OUT)
if __name__=="__main__": main()
