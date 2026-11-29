import csv
import time
import psycopg
from pymongo import MongoClient
from pymongo.write_concern import WriteConcern

N = 100
payload = 'x' * 1024
rows = []

with psycopg.connect('dbname=write_benchmark', autocommit=True) as pg:
    pg.execute('SET synchronous_commit = on')
    pg.execute('CREATE TABLE IF NOT EXISTS pilot_writes (id integer PRIMARY KEY, payload text NOT NULL)')
    pg.execute('TRUNCATE pilot_writes')
    start = time.perf_counter()
    for i in range(N):
        pg.execute('INSERT INTO pilot_writes VALUES (%s, %s)', (i, payload))
    elapsed = time.perf_counter() - start
    count = pg.execute('SELECT count(*) FROM pilot_writes').fetchone()[0]
    assert count == N, f'PostgreSQL count: {count}'
    rows.append(['PostgreSQL', N, 1024, elapsed, N / elapsed])

with MongoClient('mongodb://127.0.0.1:27017', serverSelectionTimeoutMS=5000) as mongo:
    col = mongo.write_benchmark.get_collection('pilot_writes', write_concern=WriteConcern(w=1, j=True))
    col.drop()
    mongo.write_benchmark.create_collection('pilot_writes')
    start = time.perf_counter()
    for i in range(N):
        col.insert_one({'_id': i, 'payload': payload})
    elapsed = time.perf_counter() - start
    count = col.count_documents({})
    assert count == N, f'MongoDB count: {count}'
    rows.append(['MongoDB', N, 1024, elapsed, N / elapsed])

with open('pilot_results.csv', 'w', newline='') as f:
    writer = csv.writer(f)
    writer.writerow(['database', 'records', 'payload_bytes', 'elapsed_seconds', 'records_per_second'])
    writer.writerows(rows)
for db, n, size, elapsed, rate in rows:
    print(f'{db}: {n} records, {elapsed:.3f} s, {rate:.1f} records/s')
print('Saved pilot_results.csv')
