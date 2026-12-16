defmodule ObanBench.Chain do
  @moduledoc """
  The benchmark's work on Oban: a chain of four jobs, where each job sleeps
  (`ObanBench.Step`), then inserts the next one:

      job1 -> job2 -> job3 -> job4

  Each job writes to its run's state what `ObanBench.Step.writes/1` gives
  for its step: Oban keeps no state, so the run's is a row of
  `bench_oban_states`, which `job1` inserts and each later job updates,
  replacing its key, in the transaction that inserts the next job.

  Every job is this worker, its run and its step in its args. A chain can't
  finish in less than four sleeps: its critical path. A job records when it
  slept and emits `[:oban_bench, :node, :stop]` for `ObanBench.Profiler`.
  """

  use Oban.Worker, queue: :chain

  @steps 4

  @doc "How many jobs a chain has."
  def steps, do: @steps

  @doc "The job that starts the run `run`."
  def first(run), do: new(%{"run" => run, "step" => 1})

  @impl Oban.Worker
  def perform(%Oban.Job{args: %{"run" => run, "step" => step}}) do
    ObanBench.Step.work(run, "job#{step}")
    repo = Oban.config().repo
    changes = ObanBench.Step.writes("job#{step}")

    {:ok, :ok} =
      repo.transact(fn ->
        write_state(repo, run, step, changes)
        if step < @steps, do: {:ok, _job} = Oban.insert(new(%{"run" => run, "step" => step + 1}))
        {:ok, :ok}
      end)

    :ok
  end

  @doc "The table that holds each run's state."
  def states_table, do: "bench_oban_states"

  defp write_state(repo, run, 1, changes),
    do: repo.query!("INSERT INTO #{states_table()} (run, state) VALUES ($1, $2)", [run, changes])

  # `||` replaces each key `changes` gives, and keeps the others.
  defp write_state(repo, run, _step, changes) do
    %{num_rows: 1} =
      repo.query!("UPDATE #{states_table()} SET state = state || $2 WHERE run = $1", [
        run,
        changes
      ])
  end
end
