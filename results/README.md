# Raw results

The files behind the tables in [../README.md](../README.md), one folder per engine. Each holds the three rounds published. The `parallel-…-3x5x1000-after-done-llmstub` files in [n8n](n8n) and [temporal](temporal) are the "Parallel, in bursts" table: one file holds all three rounds, in `summary.batches`.

| Folder | Format | Written by |
|---|---|---|
| [mergefold](mergefold) | one JSON object per round, and the memory figures | Mergefold's own harness, the same measurement as [../oban](../oban). Its rows name the engine `mergeflow`, Mergefold's earlier name |
| [oban](oban) | one JSON object per round, and the memory figures | [../oban](../oban), `mix oban_bench.run`; the fields are listed in its README |
| [langgraph](langgraph) | one JSON object per round | [../langgraph/bench.py](../langgraph/bench.py); the fields are listed in its README |
| [n8n](n8n) | one JSON file per round: `summary`, and the samples as `series` | [../n8n/scripts/scenario.js](../n8n/scripts/scenario.js) |
| [temporal](temporal) | one JSON file per round: `summary`, and the samples as `series` | [../temporal/cmd/bench](../temporal/cmd/bench) |
