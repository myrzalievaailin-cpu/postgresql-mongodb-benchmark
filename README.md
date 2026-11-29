# PostgreSQL and MongoDB Write Benchmark

Empirical Performance Comparison of Relational (PostgreSQL) and Non-Relational (MongoDB) Databases for Write-Intensive Workloads

## Research Objective

This project compares PostgreSQL and MongoDB under controlled write-intensive workloads. It examines write throughput and latency under different levels of client concurrency and payload sizes. CPU and memory measurements provide additional system-level context.

## Experimental Environment

- Ubuntu running in an Oracle VirtualBox virtual machine
- PostgreSQL 18.6
- MongoDB 9.0.8 with WiredTiger
- Python 3.14.4
- Python dependencies listed in `requirements.txt`

## Repository Contents

- `pilot.py` — preliminary single-client write benchmark.
- `pilot_results.csv` — raw pilot measurements.
- `main_benchmark.py` — main benchmark script.
- `main_results.csv` — raw measurements from the main experiment.
- `requirements.txt` — Python package versions used in the project.

## Methodology

The pilot benchmark inserts 100 records into each database individually, using a 1,024-byte payload. PostgreSQL uses autocommit with `synchronous_commit=on`; MongoDB uses write concern `w=1, j=True`. Each database has a unique identifier index, and the script checks the final record count.

The main experiment tests individual writes with 1, 4, and 8 concurrent clients and payload sizes of 1,024 and 4,096 bytes. Each scenario uses 1,000 records and is repeated five times for each database. The recorded metrics include throughput, median latency, p95 latency, and virtual-machine CPU and memory usage.

The benchmark scripts and raw CSV files are retained to support inspection and reproducibility.

## Limitations

The measurements describe this specific virtual-machine environment and workload. They should not be interpreted as a universal ranking of PostgreSQL and MongoDB. CPU and memory measurements represent the entire virtual machine rather than isolated database processes. The experiment does not evaluate replicated deployments or multi-record transactions.
