# IceRemedy

Explains, predicts and repairs wrong answers caused by an Apache Iceberg table's history.

Libraries that read the same Iceberg table can disagree, because each must reconcile files written under old schemas with the
current one. IceRemedy names the files behind a wrong answer, confirms the cause on a small lab table, predicts from metadata
which other questions are at risk, and rewrites only the files at risk.

## Run the demo
Needs Docker, Python 3 and about 4 GB of memory for Docker. The first start builds the libraries, two of them Rust builds from
source, so allow time for it. Later starts take about a minute.

```sh
python3 data/download_btc.py    # optional: 25 MB of public Bitcoin files for the "Real files" example
python3 demo/server.py          # then open http://localhost:8765
```

The page listens on this machine only.

## Check the paper's numbers
```sh
python3 check_numbers.py        # recomputes them from results/, no Docker needed
```

## Run the experiments again
| Experiment | Command | Stored results |
|---|---|---|
| Learn the rules from 150 lab tables | `python3 risk.py learn`, then `python3 risk.py rules out/fuzz/lab.jsonl` (this replaces `rules.json`) | `results/random-tables/lab-*.jsonl` |
| Predict and repair random tables | `python3 risk.py test --start 30000 --seeds 20` (also 30100 and 30200), then `python3 risk_report.py out/fuzz/risk.jsonl` | `results/random-tables/risk-*.jsonl` |
| Joined filters, partitioned tables | `python3 scope.py --mode plain --start 60000 --seeds 60 --out out/plain.jsonl` (and `--mode key --start 61000`) | `results/joined-filters/final-*.jsonl` |
| Tables partitioned by a data column (trial, has misses) | `python3 scope.py --mode column --start 50000 --seeds 4 --out out/column.jsonl` | `results/joined-filters/trial.jsonl` |
| Java against rows computed without Iceberg | `python3 model.py --start 30000 --seeds 20 --out out/model.jsonl` (also 30100 and 30200) | `results/reference-check/` |
| Tables without value counts | `python3 nocounts.py --start 40000 --seeds 20 --out out/nocounts.jsonl` | `results/no-value-counts/` |
| Explain wrong answers | `python3 doctor.py --start 11000 --seeds 16` (also 11100 and 11200) | `results/cause-finder/` |
| Bitcoin files | `python3 experiments/btc_full.py check`, then `python3 experiments/btc_full.py repair rust-release` | `results/bitcoin/` |
| Tables of 200 files | `python3 scale.py --tables 8`, then `python3 scale_report.py out/fuzz/scale.jsonl` | `results/larger-tables/` |
| Older releases | the script is not included | `results/older-releases/report.txt` |

If you built the images before joined filters were added, remove the two Rust ones so
that they are built again: `docker rmi iceberg-interop-rust:release iceberg-interop-rust:8fde49e`.
Stop the demo first, or set `COMPOSE_PROJECT_NAME` to another name.
The stored results also cover iceberg-rust with proposed fix #3508 (commit in `results/random-tables/pr3508.sha`). To include
another build, tag its image and set `RUST_EXTRA`, for example `RUST_EXTRA=rust-fixed=pr3508`.

## Versions
Iceberg Java 1.12.0 on Spark 4.0.5 (the reference), PyIceberg 0.12.0, DuckDB 2.0.1, iceberg-rust 0.11.0 and its main branch at `8fde49e`.

## Limits
Prediction and repair cover filters on one or more columns joined with `AND` and `OR`, on flat tables that are unpartitioned or
partitioned by the row key. The demo page and the explanations handle one column at a time. Java's reading of a table is trusted
as correct; on 60 random tables it matched rows computed without any Iceberg library. The rules know seven kinds of history. Repair rewrites table files: this is a research prototype, so do not point it at a production table.

- **Unique key.** Explaining a wrong answer needs a column with a unique value per row; the code expects it to be named `id`.
- **Wide tables.** The tool uses the value counts that Iceberg keeps per file and column. By default Iceberg collects them for the
  first 100 columns only. In a test on 20 tables with most counts turned off, no failure was missed, but there were 971 false
  alarms in 7,108 predictions.
- **Partitioned by a data column.** Not covered: in a trial on four tables, of which two were partitioned this way, failures were missed.
- **Older snapshots.** A repair changes the current table only. Time travel to an older snapshot still reads the old files, and a
  later schema change can bring new risk.

## Credits
The bugs shown were reported by others: apache/iceberg-rust#3355 and apache/iceberg-python#4613.
Bitcoin files: AWS Public Blockchain Data. Claude, an AI model by Anthropic, helped write this code.

## License
Copyright 2026 Abhishek Sinha. Licensed under the Apache License 2.0; see `LICENSE`. The Bitcoin files are not included here;
`data/download_btc.py` fetches them from AWS.
