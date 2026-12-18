defmodule ObanBench.Parallel do
  @moduledoc """
  The `parallel` workflow on Oban, a fork and a join:

      a -> b --+
      a -> c --+--> d

  Open-source Oban has no workflows of its own, so the fork and the join
  are written into the jobs, each in the transaction that writes its step's
  changes, with `ObanBench.Join`, an idempotent join:

    * `a` inserts the run's state row (a row of `bench_oban_states`, as in
      `ObanBench.Chain`), with how many arrivals the join expects, and both
      `b`'s and `c`'s jobs: the fork.
    * `b` and `c` each arrive at the join with their changes. The one that
      completes the set merges both into the state and inserts `d`'s job:
      the join. `d` can't start before both branches' writes have
      committed, and a branch that runs again arrives only once.
    * `d` reads the state, checks it holds `b`'s list and `c`'s map (and,
      with llmstub, both replies), then writes its own.

  Every job is this worker, its run and its node in its args, on the same
  queue as the chain's jobs.
  """

  use Oban.Worker, queue: :chain

  alias ObanBench.Chain
  alias ObanBench.Join
  alias ObanBench.Step

  @branches ~w(b c)

  @doc "The job that starts the run `run`."
  def first(run), do: new(%{"run" => run, "node" => "a"})

  @doc "The node of a job's args."
  def node_name(%{"node" => node}), do: node

  @impl Oban.Worker
  def perform(%Oban.Job{args: %{"run" => run, "node" => node}}) do
    repo = Oban.config().repo
    state = if Step.reads_state?(node), do: Chain.read_state(repo, run)
    changes = Step.run(run, node, state)

    {:ok, :ok} = repo.transact(fn -> {:ok, write(repo, run, node, changes)} end)
    :ok
  end

  # The join's expected count goes in with the state row.
  defp write(repo, run, "a", changes) do
    repo.query!(
      "INSERT INTO #{Chain.states_table()} (run, state, expected) VALUES ($1, $2, $3)",
      [run, changes, length(@branches)]
    )

    [_b, _c] = Oban.insert_all(Enum.map(@branches, &job(run, &1)))
    :ok
  end

  defp write(repo, run, branch, changes) when branch in @branches do
    case Join.arrive(repo, Chain.states_table(), run, "d", branch, changes) do
      :last -> {:ok, _d} = Oban.insert(job(run, "d"))
      _waiting_or_duplicate -> :ok
    end

    :ok
  end

  defp write(repo, run, "d", changes) do
    %{num_rows: 1} =
      repo.query!("UPDATE #{Chain.states_table()} SET state = state || $2 WHERE run = $1", [
        run,
        changes
      ])

    :ok
  end

  defp job(run, node), do: new(%{"run" => run, "node" => node})
end
