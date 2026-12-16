defmodule ObanBench.Workloads.Oban do
  @moduledoc """
  Oban running `ObanBench.Chain`, a chain of four jobs, on this
  node's `chain` queue.

  A run has finished once its last job, `job4`, has been recorded as
  completed: Oban emits `[:oban, :job, :stop]` after that update.

  Its hops, each from one job's sleep ending to the next one's starting:

    * `pickup` — the run's start returning to `job1` starting: the producer
      claiming it.
    * `job1_job2`, `job2_job3`, `job3_job4` — a job's insert of the next,
      its completion, and the next one's claim.
    * `finish` — `job4` ending to its completion.
  """

  @behaviour ObanBench.Workload

  alias ObanBench.Chain
  alias ObanBench.Recorder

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
    conf.repo.query!("TRUNCATE #{table(conf)}, #{Chain.states_table()}", [], timeout: :infinity)

    :ok
  end

  @impl true
  def invoke(_conf, _i) do
    run = run_id()
    {:ok, _job} = Oban.insert(Chain.first(run))
    run
  end

  @impl true
  def batch(conf, count) do
    runs = for _ <- 1..count//1, do: run_id()

    {:ok, :ok} =
      conf.repo.transact(fn ->
        runs
        |> Enum.map(&Chain.first/1)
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
        WHERE s.state IS DISTINCT FROM $2::jsonb
        """,
        [run_ids, ObanBench.Step.final_state()],
        timeout: :infinity
      )

    %{checked: length(run_ids), wrong: wrong}
  end

  @impl true
  def tasks_per_run, do: Chain.steps()

  @impl true
  def critical_path_ms, do: Chain.steps() * ObanBench.Step.sleep_ms()

  @impl true
  def hop_names, do: ObanBench.Workload.chain_hop_names(steps())

  @impl true
  def hops(run, returned, finished),
    do: ObanBench.Workload.chain_hops(run, steps(), returned, finished)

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
      kinds: steps(),
      watches?: fn metadata -> metadata[:queue] == @queue end,
      kind: fn job -> "job#{job.args["step"]}" end,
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
      if job.args["step"] == Chain.steps(), do: Recorder.run_finished(job.args["run"])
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

  defp steps, do: Enum.map(1..Chain.steps(), &"job#{&1}")

  defp run_id, do: System.unique_integer([:positive, :monotonic])

  defp await_producer(tries \\ 600) do
    cond do
      Oban.Registry.whereis(Oban, {:producer, @queue}) -> :ok
      tries == 0 -> raise "Oban isn't running the #{@queue} queue"
      true -> Process.sleep(100) && await_producer(tries - 1)
    end
  end
end
