defmodule Mix.Tasks.ObanBench.Run do
  @shortdoc "Runs one benchmark scenario on Oban"

  @moduledoc """
  Runs one scenario of a workload (`ObanBench.Workload`) on this node,
  prints its results and appends them, as a line of JSON, to `--out`.

      mix oban_bench.run --engine oban --mode burst --batch-size 10000
      mix oban_bench.run --mode closed --runs 200
      mix oban_bench.run --mode open --rate 100 --duration 30 --warmup 5
      mix oban_bench.run --mode burst --batch-size 10000 --batches 3 --interval 5

  `--engine` picks what runs: `oban` (the default and only one).

  `--workflow` picks the workflow (`ObanBench.Workflow`): `chain` (the
  default, also called `sequential`), four jobs one after another
  (`ObanBench.Chain`), or `parallel`, `a`, then `b` and `c` at once, then `d`
  once both have run (`ObanBench.Parallel`). Results carry the workflow, and
  for `parallel` a `branches` block (`ObanBench.Workload.branches/1`).

      mix oban_bench.run --mode bursts --batches 3 --batch-size 5000 --bursts 5 --workflow parallel

  ## Modes

    * `closed` — `--runs` runs one after another (default 200), after
      `--warmup` runs to warm up (default 10).
    * `open` — `--rate` runs a second for `--warmup` seconds (default 5),
      then for `--duration` seconds (default 30), which are measured.
    * `burst` — `--batch-size` runs started at once, in one batch (default
      10000), measured from the batch's start to the last run's end. With
      `--batches N`, N batches are started, `--interval` seconds apart
      (default 5), each run's latency counting from its own batch's start.
    * `bursts` — `--batches` batches (default 3), each of `--bursts` bursts
      (default 5) of `--batch-size` / `--bursts` runs (default 5000 / 5),
      `--burst-interval` seconds apart (default 1, start to start). Every run
      is started on its own (`ObanBench.Load.bursts/7`), by
      `--submitters` processes at once (default 256), and a burst doesn't
      wait for the one before to be accepted. Once every run of a batch has
      finished, the next starts `--batch-wait` seconds later (default 5). Each
      run's latency counts from its own burst's start. Results carry a
      `bursts` block: each batch's runs a second, from its start to its last
      run's end, and `overall`, every run over the batches' times added up,
      without the pauses between them (`elapsed_s` has the wall time). The
      cores the app's container and Postgres used count the same way:
      `cores` over each batch's own time (from its start until its runs
      have finished), `cores_elapsed` over the whole scenario, pauses
      included.

  Before it starts, the scenario deletes every run of its engine (unless
  `--keep`) and checkpoints, so each scenario starts from empty tables. It
  waits up to `--drain` seconds (default 300) for the runs to finish, and
  reports any that didn't. While it's measured, `ObanBench.Profiler` logs
  every second where the time goes.

  The queue's concurrency and the repo's pool come from the environment
  (`config/runtime.exs`): `OBAN_CONCURRENCY`, `POOL_SIZE` and `POOL_COUNT`;
  so do llmstub's (`LLM_CALLS`, `LLMSTUB_URL`) and each step's sleep
  (`SLEEP_MS`).
  """

  use Mix.Task

  alias ObanBench.Analysis
  alias ObanBench.Load
  alias ObanBench.Probe
  alias ObanBench.Profiler
  alias ObanBench.Recorder
  alias ObanBench.Workflow
  alias ObanBench.Workload

  @switches [
    engine: :string,
    workflow: :string,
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
    interval: :integer,
    bursts: :integer,
    burst_interval: :integer,
    batch_wait: :integer,
    submitters: :integer
  ]

  @impl true
  def run(args) do
    {opts, _} = OptionParser.parse!(args, strict: @switches)
    mode = Keyword.get(opts, :mode, "closed")
    workload = Workload.named(Keyword.get(opts, :engine, "oban"))
    Mix.Task.run("app.start")
    Workflow.select!(Keyword.get(opts, :workflow, "chain"))

    context = workload.prepare()
    unless opts[:keep], do: reset(workload, context)

    {runs, window, cost} = scenario(mode, {workload, context}, opts)
    Load.await_all(Enum.map(runs, &elem(&1, 0)), Keyword.get(opts, :drain, 300) * 1000)

    result =
      %{
        label: opts[:label] || "#{workload.engine()} #{mode}",
        engine: workload.engine(),
        workflow: to_string(Workflow.current()),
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

    result =
      result
      |> Map.put(:verified, verify(workload, context, runs))
      |> put_branches(workload, runs)
      |> put_bursts()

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

  defp scenario("bursts", {workload, context}, opts) do
    batches = Keyword.get(opts, :batches, 3)
    size = Keyword.get(opts, :batch_size, 5000)
    bursts = Keyword.get(opts, :bursts, 5)
    if rem(size, bursts) != 0, do: Mix.raise("--batch-size must be a multiple of --bursts")
    burst_interval_ms = Keyword.get(opts, :burst_interval, 1) * 1000
    batch_wait_ms = Keyword.get(opts, :batch_wait, 5) * 1000
    submitters = Keyword.get(opts, :submitters, 256)
    drain_ms = Keyword.get(opts, :drain, 300) * 1000

    before = Probe.snapshot()
    profiler = Profiler.start(workload.profile(context))

    done =
      for b <- 0..(batches - 1)//1 do
        if b > 0, do: Process.sleep(batch_wait_ms)
        Mix.shell().info("batch #{b}: #{size} runs in #{bursts} bursts")
        cpu_from = {Recorder.now(), Probe.cpu_us()}

        batch =
          Load.bursts(
            workload,
            context,
            b * size,
            bursts,
            div(size, bursts),
            burst_interval_ms,
            submitters
          )

        Load.await_all(batch.run_ids, drain_ms)
        batch = Map.merge(batch, %{batch: b, cpu: cpu_used(cpu_from, {Recorder.now(), Probe.cpu_us()})})
        Mix.shell().info("batch #{b}: #{inspect(batch_summary(batch))}")
        batch
      end

    later = Probe.snapshot()
    cost = cost(before, later, profiler)
    Process.put(:bursts, bursts_summary(done, opts, submitters, cost))
    {Recorder.runs(), {before.at, later.at}, cost}
  end

  defp scenario(mode, _target, _opts), do: Mix.raise("Unknown --mode #{inspect(mode)}")

  # The CPU time the app's container and Postgres used between two
  # readings, and the wall time between them, in microseconds.
  defp cpu_used({from_at, from}, {to_at, to}) do
    %{
      wall_us: to_at - from_at,
      app_us: from.bench && to.bench && to.bench - from.bench,
      postgres_us: from.pg && to.pg && to.pg - from.pg
    }
  end

  defp cores(%{wall_us: wall} = cpu) when wall > 0 do
    Map.new([:app, :postgres], fn who ->
      used = cpu[:"#{who}_us"]
      {who, used && Float.round(used / wall, 2)}
    end)
  end

  # A batch of the `bursts` mode: its runs a second, from its start to its
  # last run's end, how long its starts took, and its runs' latencies, each
  # from its own burst's start.
  defp batch_summary(batch) do
    finished = batch.run_ids |> Enum.map(&Recorder.finished_at/1) |> Enum.reject(&is_nil/1)
    last = Enum.max(finished, fn -> nil end)
    planned = Map.new(Recorder.runs(), fn {run_id, planned, _, _} -> {run_id, planned} end)

    latencies =
      for run_id <- batch.run_ids,
          at = Recorder.finished_at(run_id),
          do: (at - planned[run_id]) / 1000

    %{
      batch: batch.batch,
      runs: length(batch.run_ids),
      finished: length(finished),
      failed_starts: batch.failed,
      submitted_s: Float.round((batch.submitted - batch.start) / 1_000_000, 2),
      done_s: last && Float.round((last - batch.start) / 1_000_000, 2),
      runs_per_s: last && Float.round(length(finished) / ((last - batch.start) / 1_000_000), 1),
      latency_ms: Analysis.distribution(latencies),
      cores: cores(batch.cpu)
    }
  end

  defp bursts_summary(done, opts, submitters, cost) do
    batches = Enum.map(done, &batch_summary/1)
    finished = Enum.sum(Enum.map(batches, & &1.finished))

    # Each batch's time, from its start to its last run's end: the pauses
    # between batches aren't counted.
    ends = Enum.map(done, &last_finished(&1.run_ids, &1.start))
    busy_s = done |> Enum.zip(ends) |> Enum.map(fn {b, e} -> e - b.start end) |> Enum.sum()
    busy_s = busy_s / 1_000_000
    elapsed_s = (Enum.max(ends) - hd(done).start) / 1_000_000

    busy_cpu =
      Enum.reduce(done, %{wall_us: 0, app_us: 0, postgres_us: 0}, fn %{cpu: cpu}, sum ->
        Map.new(sum, fn {k, v} -> {k, v && cpu[k] && v + cpu[k]} end)
      end)

    %{
      load: %{
        batches: length(done),
        batch_size: Keyword.get(opts, :batch_size, 5000),
        bursts: Keyword.get(opts, :bursts, 5),
        burst_interval_s: Keyword.get(opts, :burst_interval, 1),
        batch_wait_s: Keyword.get(opts, :batch_wait, 5),
        after_done: true,
        submitters: submitters
      },
      batches: batches,
      overall: %{
        runs: finished,
        seconds: Float.round(busy_s, 2),
        runs_per_s: Float.round(finished / max(busy_s, 1.0e-6), 1),
        elapsed_s: Float.round(elapsed_s, 2),
        cores: cores(busy_cpu),
        cores_elapsed: %{app: cost.bench_cores, postgres: cost.pg_cores}
      }
    }
  end

  defp last_finished(run_ids, start) do
    run_ids
    |> Enum.map(&Recorder.finished_at/1)
    |> Enum.reject(&is_nil/1)
    |> Enum.max(fn -> start end)
  end

  defp put_bursts(result) do
    case Process.get(:bursts) do
      nil -> result
      bursts -> Map.put(result, :bursts, bursts)
    end
  end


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

  # A workflow with branches: how its runs ran them.
  defp put_branches(result, workload, runs) do
    branches =
      if function_exported?(workload, :branches, 1),
        do: workload.branches(Enum.map(runs, &elem(&1, 0)))

    if branches, do: Map.put(result, :branches, branches), else: result
  end

  defp settings(workload, context) do
    Map.merge(workload.settings(context), %{
      sleep_ms: Workflow.sleep_ms(),
      llm_calls: ObanBench.LLM.enabled?(),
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
      per run      #{inspect(result[:per_run])}
      state        #{inspect(result.verified)}#{branches_line(result)}#{bursts_lines(result)}
    """)
  end

  defp bursts_lines(%{bursts: %{batches: batches, overall: overall}}) do
    lines =
      Enum.map(batches, fn b ->
        l = b.latency_ms || %{}

        "\n  batch #{b.batch}      #{b.runs_per_s} runs/s, #{b.finished} of #{b.runs} runs done in #{b.done_s} s " <>
          "(started in #{b.submitted_s} s, #{b.failed_starts} failed), latency ms p50 #{l[:p50]} p99 #{l[:p99]} max #{l[:max]}, " <>
          "cores app #{b.cores[:app]} postgres #{b.cores[:postgres]}"
      end)

    Enum.join(lines) <>
      "\n  overall      #{overall.runs_per_s} runs/s, #{overall.runs} runs over the batches' #{overall.seconds} s " <>
        "(#{overall.elapsed_s} s with the pauses), cores app #{overall.cores[:app]} postgres #{overall.cores[:postgres]} " <>
        "(#{overall.cores_elapsed[:app]} and #{overall.cores_elapsed[:postgres]} with the pauses)"
  end

  defp bursts_lines(_result), do: ""

  defp branches_line(%{branches: b}),
    do:
      "\n  branches     missing #{inspect(b.missing_node)}, ran twice #{inspect(b.ran_twice)}, " <>
        "out of order #{b.out_of_order}, overlapped #{b.overlapped_pct}%, " <>
        "overlap ms #{inspect(b.overlap_ms)}, start gap ms #{inspect(b.start_gap_ms)}"

  defp branches_line(_result), do: ""


  defp jobs_per_s(%{cost: %{jobs: jobs, seconds: seconds}}) when seconds > 0,
    do: Float.round(jobs / seconds, 1)

  defp jobs_per_s(_result), do: nil
end
