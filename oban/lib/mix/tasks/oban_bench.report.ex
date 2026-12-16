defmodule Mix.Tasks.ObanBench.Report do
  @shortdoc "Prints the results oban_bench.run appended to a file as Markdown tables"

  @moduledoc """
  Prints the scenarios `mix oban_bench.run` appended to a file, one
  table row per scenario, in Markdown.

      mix oban_bench.report results/20261216-120000.jsonl
  """

  use Mix.Task

  @impl true
  def run([path]) do
    results = path |> File.stream!() |> Enum.map(&Jason.decode!/1)

    Mix.shell().info(
      Enum.join(
        [
          table(
            [
              "scenario",
              "runs/s",
              "tasks/s",
              "jobs/s",
              "p50 ms",
              "p90 ms",
              "p99 ms",
              "max ms",
              "overhead p50 ms",
              "bench cores",
              "pg cores"
            ],
            results,
            fn r ->
              l = r["latency_ms"] || %{}
              c = r["cost"]

              [
                r["label"],
                r["runs_per_s"],
                r["tasks_per_s"],
                c["seconds"] > 0 && Float.round(c["jobs"] / c["seconds"], 1),
                l["p50"],
                l["p90"],
                l["p99"],
                l["max"],
                get_in(r, ["overhead_ms", "p50"]),
                c["bench_cores"],
                c["pg_cores"]
              ]
            end
          ),
          hops_table(results),
          table(
            [
              "scenario",
              "backlog max",
              "running mean",
              "mailbox mean",
              "commits/run",
              "WAL KB/run",
              "unfinished"
            ],
            results,
            fn r ->
              c = r["cost"]

              [
                r["label"],
                c["backlog_max"],
                c["running_mean"],
                c["producer_mailbox_mean"],
                get_in(r, ["per_run", "commits"]),
                get_in(r, ["per_run", "wal_kb"]),
                r["unfinished"]
              ]
            end
          )
        ],
        "\n"
      )
    )
  end

  def run(_args), do: Mix.raise("Usage: mix oban_bench.report PATH")

  # Each engine's hops, in a table of their own.
  defp hops_table(results) do
    names = & &1["hop_names"]

    results
    |> Enum.chunk_by(names)
    |> Enum.map_join("\n", fn [first | _] = group ->
      names = names.(first)

      table(["scenario (p50 ms)" | names], group, fn r ->
        [r["label"] | Enum.map(names, &get_in(r, ["hops_ms", &1, "p50"]))]
      end)
    end)
  end

  defp table(header, results, row) do
    lines = [header, Enum.map(header, fn _ -> "---" end) | Enum.map(results, row)]

    Enum.map_join(lines, "\n", fn cells ->
      "| " <> Enum.map_join(cells, " | ", &cell/1) <> " |"
    end) <> "\n"
  end

  defp cell(nil), do: "-"
  defp cell(value) when is_map(value), do: "-"
  defp cell(value), do: to_string(value)
end
