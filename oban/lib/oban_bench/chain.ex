defmodule ObanBench.Chain do
  @moduledoc """
  The `chain` workflow on Oban: four jobs, where each job runs its step
  (`ObanBench.Step`), then inserts the next one:

      job1 -> job2 -> job3 -> job4

  Each job writes to its run's state what its step gives: Oban keeps no
  state, so the run's is a row of `bench_oban_states`, which `job1` inserts
  and each later job updates, replacing its keys, in the transaction that
  inserts the next job. A step that needs the state handed to it
  (`Step.reads_state?/1`: `job4` with llmstub) reads the row first.

  Every job is this worker, its run and its step in its args. A job records
  when its step ran and emits `[:oban_bench, :node, :stop]` for
  `ObanBench.Profiler`.
  """

  use Oban.Worker, queue: :chain

  alias ObanBench.Step

  @steps 4

  @doc "How many jobs a chain has."
  def steps, do: @steps

  @doc "The job that starts the run `run`."
  def first(run), do: new(%{"run" => run, "step" => 1})

  @doc "The node of a job's args."
  def node_name(%{"step" => step}), do: "job#{step}"

  @impl Oban.Worker
  def perform(%Oban.Job{args: %{"run" => run, "step" => step} = args}) do
    repo = Oban.config().repo
    node = node_name(args)
    state = if Step.reads_state?(node), do: read_state(repo, run)
    changes = Step.run(run, node, state)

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

  @doc "The run `run`'s state."
  def read_state(repo, run) do
    %{rows: [[state]]} = repo.query!("SELECT state FROM #{states_table()} WHERE run = $1", [run])
    state
  end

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
