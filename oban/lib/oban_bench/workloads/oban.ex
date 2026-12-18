defmodule ObanBench.Workloads.Oban do
  @moduledoc """
  Oban running the current workflow (`ObanBench.Workflow`) on this node's
  `chain` queue: `ObanBench.Chain`, a chain of four jobs, or
  `ObanBench.Parallel`, a fork and a join.

  A run has finished once its last job (`job4`, or `d`) has been recorded as
  completed: Oban emits `[:oban, :job, :stop]` after that update.

  Its hops, each from one job's step ending to the next one's starting:

    * `pickup` — the run's start returning to the first job starting: the
      producer claiming it.
    * in `chain`, `job1_job2`, `job2_job3`, `job3_job4` — a job's insert of
      the next, its completion, and the next one's claim.
    * in `parallel`, `a_b` and `a_c` — the fork; `join` — the later of `b`
      and `c` ending to `d` starting.
    * `finish` — the last job's step ending to its completion.
  """

  @behaviour ObanBench.Workload

  alias ObanBench.Chain
  alias ObanBench.Parallel
  alias ObanBench.Recorder
  alias ObanBench.Workflow

  @queue "chain"

  # Oban.insert_all/1 inserts with one statement, which Postgres caps at
  # 65535 parameters: a batch is inserted in chunks, in one transaction.
  @chunk 1_000

  @impl true
  def engine, do: "oban"

  @impl true
  def prepare do
    :telemetry.attach_many(
      {__MODULE__, :jobs},
      [[:oban, :job, :stop], [:oban, :job, :exception]],
      &__MODULE__.handle_job/4,
      nil
    )

    await_producer()
    Oban.config()
  end

  @impl true
  def reset(conf) do
    conf.repo.query!(
      "TRUNCATE #{table(conf)}, #{Chain.states_table()}, #{ObanBench.Join.arrivals_table()}",
      [], timeout: :infinity)

    :ok
  end

  @impl true
  def invoke(_conf, _i) do
    run = run_id()
    {:ok, _job} = Oban.insert(first(run))
    run
  end

  @impl true
  def batch(conf, count) do
    runs = for _ <- 1..count//1, do: run_id()

    {:ok, :ok} =
      conf.repo.transact(fn ->
        runs
        |> Enum.map(&first/1)
        |> Enum.chunk_every(@chunk)
        |> Enum.each(&Oban.insert_all/1)

        {:ok, :ok}
      end)

    runs
  end

  @impl true
  def verify(conf, run_ids) do
    %{rows: [[wrong]]} =
      conf.repo.query!(
        """
        SELECT count(*) FROM unnest($1::bigint[]) AS r(run)
        LEFT JOIN #{Chain.states_table()} s ON s.run = r.run
        WHERE NOT coalesce(#{right_state()}, false)
        """,
        [run_ids, ObanBench.Step.final_state()],
        timeout: :infinity
      )

    %{checked: length(run_ids), wrong: wrong}
  end

  # A run's final state is right if it holds exactly the map and the list
  # its last writes gave and, with llmstub, the replies `b` (or `job2`) and
  # `c` (or `job3`) wrote, both non-empty, saved by the last node as
  # `replies`, and nothing else.
  defp right_state do
    if ObanBench.LLM.enabled?() do
      """
      s.state - 'reply_b' - 'reply_c' - 'replies' = $2::jsonb
        AND s.state->>'reply_b' <> '' AND s.state->>'reply_c' <> ''
        AND s.state->'replies' = jsonb_build_object('b', s.state->'reply_b', 'c', s.state->'reply_c')
      """
    else
      "s.state = $2::jsonb"
    end
  end

  @impl true
  def branches(run_ids) do
    if Workflow.branched?(), do: ObanBench.Workload.branches(run_ids)
  end

  @impl true
  def tasks_per_run, do: Workflow.tasks_per_run()

  @impl true
  def critical_path_ms, do: Workflow.critical_path_ms()

  @impl true
  def hop_names do
    if Workflow.branched?(),
      do: [:pickup, :a_b, :a_c, :join, :finish],
      else: ObanBench.Workload.chain_hop_names(Workflow.nodes())
  end

  @impl true
  def hops(run, returned, finished) do
    if Workflow.branched?(),
      do: ObanBench.Workload.fork_join_hops(run, returned, finished),
      else: ObanBench.Workload.chain_hops(run, Workflow.nodes(), returned, finished)
  end

  @impl true
  def settings(conf) do
    %{
      queue: @queue,
      queues: inspect(conf.queues),
      oban: to_string(Application.spec(:oban, :vsn)),
      engine: inspect(conf.engine),
      notifier: inspect(conf.notifier)
    }
  end

  @impl true
  def profile(conf) do
    %{
      job_event: [:oban, :job],
      kinds: Workflow.nodes(),
      watches?: fn metadata -> metadata[:queue] == @queue end,
      kind: fn job -> node_name(job.args) end,
      enqueued_at: & &1.scheduled_at,
      claim?: &(&1 == "oban.fetch"),
      ack?: &(&1 == "oban.complete"),
      statement_name: &statement_name/1,
      producer: fn -> Oban.Registry.whereis(conf.name, {:producer, @queue}) end,
      backlog: fn -> backlog(conf) end
    }
  end

  @doc false
  def handle_job(event, _measurements, %{queue: @queue, job: job} = metadata, _config) do
    if event == [:oban, :job, :stop] and metadata[:state] == :success do
      Recorder.job_ended(:ok)
      if node_name(job.args) == Workflow.last_node(), do: Recorder.run_finished(job.args["run"])
    else
      Recorder.job_ended(:failed)
    end

    :ok
  end

  def handle_job(_event, _measurements, _metadata, _config), do: :ok

  # Oban's own statements, by what they do: the producer's claim, a job's
  # completion and insert, and the notification of an insert.
  defp statement_name(query) do
    cond do
      query =~ "SKIP LOCKED" and query =~ "attempted_by" -> "oban.fetch"
      query =~ ~s("completed_at" = ) -> "oban.complete"
      query =~ ~r/^INSERT INTO "\w+"\."oban_jobs"/ -> "oban.insert"
      query =~ "pg_notify" -> "pg_notify"
      true -> nil
    end
  end

  defp backlog(conf) do
    %{rows: [[tasks, age]]} =
      conf.repo.query!(
        """
        SELECT count(*),
               coalesce(extract(epoch FROM timezone('UTC', now()) - min(scheduled_at))::integer, 0)
        FROM #{table(conf)}
        WHERE queue = $1 AND state IN ('available', 'executing')
        """,
        [@queue]
      )

    %{tasks: tasks, age: age}
  end

  defp table(conf), do: ~s("#{conf.prefix}".oban_jobs)

  defp first(run), do: if(Workflow.branched?(), do: Parallel.first(run), else: Chain.first(run))

  defp node_name(%{"node" => _} = args), do: Parallel.node_name(args)
  defp node_name(args), do: Chain.node_name(args)

  defp run_id, do: System.unique_integer([:positive, :monotonic])

  defp await_producer(tries \\ 600) do
    cond do
      Oban.Registry.whereis(Oban, {:producer, @queue}) -> :ok
      tries == 0 -> raise "Oban isn't running the #{@queue} queue"
      true -> Process.sleep(100) && await_producer(tries - 1)
    end
  end
end
