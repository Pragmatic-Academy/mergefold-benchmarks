# Raw results

The files behind the tables in [../README.md](../README.md), one folder per engine. The files behind the tables are from 17 December, except Mergefold's (e04fc17) and Oban's parallel workflow, from 18 December; Mergefold's d17c1d0 files are an earlier commit's, one file per engine and workflow, each holding all three rounds (per round under `batches`, `summary.batches` on n8n and Temporal, `bursts.batches` on Mergefold and Oban). Mergefold's and Oban's memory figures are in the `-memory.txt` file next to each run.

The 16 December files are an earlier test, no longer in the README: one burst of 10,000 runs whose steps slept 10 ms, three rounds per engine.

| Folder | Format | Written by |
|---|---|---|
| [mergefold](mergefold) | one JSON object per round, and the memory figures | Mergefold's own harness, the same measurement as [../oban](../oban). Its rows name the engine `mergeflow`, Mergefold's earlier name |
| [oban](oban) | one JSON object per round on 16 December, one per run on 17 December, and the memory figures | [../oban](../oban), `mix oban_bench.run`; the fields are listed in its README |
| [langgraph](langgraph) | one JSON object per round | [../langgraph/bench.py](../langgraph/bench.py); the fields are listed in its README |
| [n8n](n8n) | one JSON file per round: `summary`, and the samples as `series` | [../n8n/scripts/scenario.js](../n8n/scripts/scenario.js) |
| [temporal](temporal) | one JSON file per round: `summary`, and the samples as `series` | [../temporal/cmd/bench](../temporal/cmd/bench) |
