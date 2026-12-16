defmodule Mix.Tasks.ObanBench.Run do
  @shortdoc "Runs one benchmark scenario on Oban"

  @moduledoc """
  Runs one scenario of a workload (`ObanBench.Workload`) on this node,
  prints its results and appends them, as a line of JSON, to `--out`.

      mix oban_bench.run --engine oban --mode burst --batch-size 10000
      mix oban_bench.run --mode closed --runs 200
      mix oban_bench.run --mode open --rate 100 --duration 30 --warmup 5
      mix oban_bench.run --mode burst --batch-size 10000 --batches 3 --interval 5

  `--engine` picks what runs: `oban` (the default and only one), running
  `ObanBench.Chain` on Oban's workers.

  ## Modes

    * `closed` — `--runs` runs one after another (default 200), after
      `--warmup` runs to warm up (default 10).
    * `open` — `--rate` runs a second for `--warmup` seconds (default 5),
      then for `--duration` seconds (default 30), which are measured.
    * `burst` — `--batch-size` runs started at once, in one batch (default
      10000), measured from the batch's start to the last run's end. With
      `--batches N`, N batches are started, `--interval` seconds apart
      (default 5), each run's latency counting from its own batch's start.

  Before it starts, the scenario deletes every run of its engine (unless
  `--keep`) and checkpoints, so each scenario starts from empty tables. It
  waits up to `--drain` seconds (default 300) for the runs to finish, and
  reports any that didn't. While it's measured, `ObanBench.Profiler` logs
  every second where the time goes.

  The queue's concurrency and the repo's pool come from the environment
  (`config/runtime.exs`): `OBAN_CONCURRENCY`, `POOL_SIZE` and `POOL_COUNT`.
  """

  use Mix.Task

  alias ObanBench.Analysis
  alias ObanBench.Load
  alias ObanBench.Probe
  alias ObanBench.Profiler
  alias ObanBench.Recorder
  alias ObanBench.Step
  alias ObanBench.Workload

  @switches [
    engine: :string,
    mode: :string,
    runs: :integer,
    rate: :float,
    duration: :integer,
    warmup: :integer,
    drain: :integer,
    label: :string,
    out: :string,
    keep: :boolean,
    batch_size: :integer,
    batches: :integer,
    interval: :integer
  ]

  @impl true
  def run(args) do
    {opts, _} = OptionParser.parse!(args, strict: @switches)
    mode = Keyword.get(opts, :mode, "closed")
    workload = Workload.named(Keyword.get(opts, :engine, "oban"))
    Mix.Task.run("app.start")

    context = workload.prepare()
    unless opts[:keep], do: reset(workload, context)

    {runs, window, cost} = scenario(mode, {workload, context}, opts)
    Load.await_all(Enum.map(runs, &elem(&1, 0)), Keyword.get(opts, :drain, 300) * 1000)

    result =
      %{
        label: opts[:label] || "#{workload.engine()} #{mode}",
        engine: workload.engine(),
        mode: mode,
        hop_names: [:start | workload.hop_names()],
        options: Map.new(Keyword.drop(opts, [:label, :out])),
        settings: settings(workload, context),
        node: Probe.node_info(),
        postgres: Probe.pg_info(),
        cost: cost
      }
      |> Map.merge(Analysis.summarize(workload, runs, window))
      |> per_run_cost()

    result = Map.put(result, :verified, verify(workload, context, runs))
    print(result)
    out = opts[:out] || "results/results.jsonl"
    File.mkdir_p!(Path.dirname(out))
    File.write!(out, [Jason.encode!(result), "\n"], [:append])
    Mix.shell().info("Appended to #{out}")
  end

  defp scenario("closed", {workload, context}, opts) do
    Load.closed_loop(workload, context, Keyword.get(opts, :warmup, 10))
    from = MapSet.new(Recorder.runs(), &elem(&1, 0))
    before = Probe.snapshot()
    profiler = Profiler.start(workload.profile(context))
    Load.closed_loop(workload, context, Keyword.get(opts, :runs, 200))
    later = Probe.snapshot()
    runs = Enum.reject(Recorder.runs(), &MapSet.member?(from, elem(&1, 0)))
    {runs, {before.at, later.at}, cost(before, later, profiler)}
  end

  defp scenario("open", {workload, context}, opts) do
    rate = Keyword.fetch!(opts, :rate)
    warmup_ms = Keyword.get(opts, :warmup, 5) * 1000
    duration_ms = Keyword.get(opts, :duration, 30) * 1000
    origin = Recorder.now()
    load = Task.async(fn -> Load.open_loop(workload, context, rate, warmup_ms + duration_ms) end)

    sleep_until(origin + warmup_ms * 1000)
    before = Probe.snapshot()
    profiler = Profiler.start(workload.profile(context))
    sleep_until(origin + (warmup_ms + duration_ms) * 1000)
    later = Probe.snapshot()
    {load_origin, count} = Task.await(load, :infinity)

    # Every planned run has been started, or has failed to: wait for the
    # last ones to be recorded.
    await_recorded(count)

    from = load_origin + warmup_ms * 1000
    runs = Enum.filter(Recorder.runs(), fn {_, planned, _, _} -> planned >= from end)
    {runs, {before.at, later.at}, cost(before, later, profiler)}
  end

  defp scenario("burst", {workload, context}, opts) do
    before = Probe.snapshot()
    profiler = Profiler.start(workload.profile(context))
    size = Keyword.get(opts, :batch_size, 10_000)
    interval_us = Keyword.get(opts, :interval, 5) * 1_000_000
    origin = Recorder.now()

    run_ids =
      Enum.flat_map(0..(Keyword.get(opts, :batches, 1) - 1)//1, fn k ->
        sleep_until(origin + k * interval_us)
        Load.burst(workload, context, size)
      end)

    Load.await_all(run_ids, Keyword.get(opts, :drain, 300) * 1000)

    later = Probe.snapshot()
    {Recorder.runs(), {before.at, later.at}, cost(before, later, profiler)}
  end

  defp scenario(mode, _target, _opts), do: Mix.raise("Unknown --mode #{inspect(mode)}")

  defp cost(before, later, profiler) do
    Probe.diff(before, later) |> Map.merge(Profiler.stop(profiler))
  end

  defp per_run_cost(%{cost: cost, runs_per_s: rate} = result) when rate > 0 do
    finished = rate * cost.seconds

    Map.put(result, :per_run, %{
      commits: Float.round(cost.commits / finished, 1),
      tuples_inserted: Float.round(cost.tuples_inserted / finished, 1),
      wal_kb: Float.round(cost.wal_bytes / finished / 1024, 1)
    })
  end

  defp per_run_cost(result), do: result

  # Whether the runs ended with the state their steps wrote, for a workload
  # that can tell.
  defp verify(workload, context, runs) do
    if function_exported?(workload, :verify, 2),
      do: workload.verify(context, Enum.map(runs, &elem(&1, 0)))
  end

  defp settings(workload, context) do
    Map.merge(workload.settings(context), %{
      sleep_ms: Step.sleep_ms(),
      critical_path_ms: workload.critical_path_ms(),
      pool_size: ObanBench.Repo.config()[:pool_size],
      pool_count: ObanBench.Repo.config()[:pool_count]
    })
  end

  defp reset(workload, context) do
    :ok = workload.reset(context)
    repo = ObanBench.Repo
    repo.query!("VACUUM ANALYZE", [], timeout: :infinity)
    repo.query!("CHECKPOINT", [], timeout: :infinity)
  end

  defp await_recorded(count, tries \\ 600) do
    recorded = length(Recorder.runs()) + Recorder.counts().failed_invokes

    cond do
      recorded >= count -> :ok
      tries == 0 -> Mix.shell().error("Only #{recorded} of #{count} runs were started")
      true -> Process.sleep(100) && await_recorded(count, tries - 1)
    end
  end

  defp sleep_until(at) do
    wait = div(at - Recorder.now(), 1000)
    if wait > 0, do: Process.sleep(wait)
  end

  defp print(result) do
    l = result.latency_ms || %{}
    h = result.hops_ms

    Mix.shell().info("""

    #{result.label}: #{result.runs} runs measured, #{result.unfinished} unfinished
      throughput   #{result.runs_per_s} runs/s, #{result.tasks_per_s} tasks/s, #{jobs_per_s(result)} jobs/s over #{result.window_s} s
      latency ms   p50 #{l[:p50]}  p90 #{l[:p90]}  p99 #{l[:p99]}  max #{l[:max]}
      overhead ms  p50 #{result.overhead_ms[:p50]}  p99 #{result.overhead_ms[:p99]}
      hops p50 ms  #{Enum.map_join(result.hop_names, "  ", &"#{&1} #{get_in(h, [&1, :p50])}")}
      cpu cores    bench #{result.cost.bench_cores}  postgres #{result.cost.pg_cores}
      backlog max  #{result.cost.backlog_max} tasks, oldest #{result.cost.oldest_age_max_s} s
      producer     #{result.cost.running_mean} jobs running on average (max #{result.cost.running_max}), mailbox #{result.cost.producer_mailbox_mean} on average (max #{result.cost.producer_mailbox_max})
      jobs         #{result.cost.jobs} (#{result.cost.failed_jobs} failed), #{result.cost.failed_invokes} failed starts
      state        #{inspect(result.verified)}
      per run      #{inspect(result[:per_run])}
    """)
  end

  defp jobs_per_s(%{cost: %{jobs: jobs, seconds: seconds}}) when seconds > 0,
    do: Float.round(jobs / seconds, 1)

  defp jobs_per_s(_result), do: nil
end
