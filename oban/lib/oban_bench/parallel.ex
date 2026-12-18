defmodule ObanBench.Parallel do
  @moduledoc """
  The `parallel` workflow on Oban, a fork and a join:

      a -> b --+
      a -> c --+--> d

  Open-source Oban has no workflows of its own, so the fork and the join
  are written into the jobs, each in the transaction that writes its step's
  changes to the run's state (a row of `bench_oban_states`, as in
  `ObanBench.Chain`):

    * `a` inserts the state row and both `b`'s and `c`'s jobs: the fork.
    * `b` and `c` each update the state, replacing their keys, and add 1 to
      the row's `joined`. Their updates take the row's lock one after the
      other, so exactly one sees `joined` reach 2, the one that commits
      last, and it inserts `d`'s job: the join. `d` can't start before both
      branches' writes have committed.
    * `d` reads the state, checks it holds `b`'s list and `c`'s map (and,
      with llmstub, both replies), then writes its own.

  With `JOIN=generic` the fork and the join are `ObanBench.Join`'s instead:
  idempotent arrivals, an expected count, skipped branches and merge
  conflicts, what an engine needs in general.

  Every job is this worker, its run and its node in its args, on the same
  queue as the chain's jobs.
  """

  use Oban.Worker, queue: :chain

  alias ObanBench.Chain
  alias ObanBench.Join
  alias ObanBench.Step

  @branches ~w(b c)

  @doc "The join in use: `:counter` (the default) or `:generic` (`JOIN`)."
  def join, do: Application.get_env(:oban_bench, :join, :counter)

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

  defp write(repo, run, "a", changes) do
    # With the generic join, the expected count goes in with the state row.
    expected = if join() == :generic, do: length(@branches)

    repo.query!(
      "INSERT INTO #{Chain.states_table()} (run, state, expected) VALUES ($1, $2, $3)",
      [run, changes, expected]
    )

    [_b, _c] = Oban.insert_all(Enum.map(@branches, &job(run, &1)))
    :ok
  end

  defp write(repo, run, branch, changes) when branch in @branches do
    if join() == :generic,
      do: generic(repo, run, branch, changes),
      else: counter(repo, run, changes)
  end

  defp write(repo, run, "d", changes) do
    %{num_rows: 1} =
      repo.query!("UPDATE #{Chain.states_table()} SET state = state || $2 WHERE run = $1", [
        run,
        changes
      ])

    :ok
  end

  defp generic(repo, run, branch, changes) do
    case Join.arrive(repo, Chain.states_table(), run, "d", branch, changes) do
      :last -> {:ok, _d} = Oban.insert(job(run, "d"))
      _waiting_or_duplicate -> :ok
    end

    :ok
  end

  defp counter(repo, run, changes) do
    %{rows: [[joined]]} =
      repo.query!(
        """
        UPDATE #{Chain.states_table()} SET state = state || $2, joined = joined + 1
        WHERE run = $1 RETURNING joined
        """,
        [run, changes]
      )

    if joined == 2, do: {:ok, _d} = Oban.insert(job(run, "d"))
    :ok
  end

  defp job(run, node), do: new(%{"run" => run, "node" => node})
end
