defmodule ObanBench.Join do
  @moduledoc """
  A generic join for `ObanBench.Parallel` (`JOIN=generic`), in place of its
  counter (`JOIN=counter`, the default). It's what a workflow engine on
  plain Oban would need, measured on the same fork `a -> [b, c] -> d`:

    * **Expected count at the fork.** The forking step writes how many
      arrivals the join expects, in the transaction that inserts the
      branches' jobs, so a fan-out of any length (a map over a list) works.
    * **Idempotent arrivals.** Each branch inserts one row,
      `(run, join, branch)`, keyed uniquely, with its output. A branch that
      runs again after committing inserts nothing and does nothing else.
    * **Skipped branches.** A branch a conditional edge doesn't take
      arrives as skipped (`skip/4`), so the join doesn't wait for it.
    * **No hot row per arrival.** Branches only insert their own rows; the
      run's state row is locked once per arrival, briefly, to count, and
      written only by the last arrival.
    * **Merge conflicts.** The last arrival merges every branch's output
      into the state, and raises if two branches wrote the same key.

  The last arrival, the one whose count reaches the expected one under the
  row's lock, inserts the join's job in the same transaction: the job can't
  start before every branch's output is committed.
  """

  @arrivals "bench_oban_arrivals"

  @doc "The table of arrivals."
  def arrivals_table, do: @arrivals

  @doc """
  At the fork: records that the run `run`'s join expects `expected`
  arrivals, in the transaction that inserts the branches. (The benchmark's
  fork writes it with the state row instead, saving this update.)
  """
  def expect(repo, states, run, expected) do
    %{num_rows: 1} =
      repo.query!("UPDATE #{states} SET expected = $2 WHERE run = $1", [run, expected])

    :ok
  end

  @doc """
  The branch `branch` arrives at the join `join` with `output`. Returns
  `:last` if it completed the set (the state then holds every output and
  the caller inserts the join's job in this transaction), `:waiting` if
  others are still to come, `:duplicate` if it had already arrived.
  """
  def arrive(repo, states, run, join, branch, output),
    do: record(repo, states, run, join, branch, false, output)

  @doc "As `arrive/6`, for a branch that doesn't run: it adds no output."
  def skip(repo, states, run, join, branch),
    do: record(repo, states, run, join, branch, true, nil)

  defp record(repo, states, run, join, branch, skipped, output) do
    %{num_rows: inserted} =
      repo.query!(
        """
        INSERT INTO #{@arrivals} (run, join_node, branch, skipped, output)
        VALUES ($1, $2, $3, $4, $5) ON CONFLICT DO NOTHING
        """,
        [run, join, branch, skipped, output]
      )

    if inserted == 0, do: :duplicate, else: check(repo, states, run, join)
  end

  # The row lock makes the count a queue: whoever counts after taking it
  # sees every arrival committed before, so exactly one sees the full set.
  defp check(repo, states, run, join) do
    %{rows: [[expected]]} =
      repo.query!("SELECT expected FROM #{states} WHERE run = $1 FOR UPDATE", [run])

    %{rows: [[arrived]]} =
      repo.query!(
        "SELECT count(*) FROM #{@arrivals} WHERE run = $1 AND join_node = $2",
        [run, join]
      )

    if arrived < expected, do: :waiting, else: merge(repo, states, run, join)
  end

  defp merge(repo, states, run, join) do
    %{rows: rows} =
      repo.query!(
        """
        SELECT branch, output FROM #{@arrivals}
        WHERE run = $1 AND join_node = $2 AND NOT skipped ORDER BY branch
        """,
        [run, join]
      )

    merged =
      Enum.reduce(rows, %{}, fn [branch, output], acc ->
        case Enum.filter(Map.keys(output), &Map.has_key?(acc, &1)) do
          [] -> Map.merge(acc, output)
          keys -> raise "join #{join} of run #{run}: #{branch} rewrites #{inspect(keys)}"
        end
      end)

    %{num_rows: 1} =
      repo.query!("UPDATE #{states} SET state = state || $2 WHERE run = $1", [run, merged])

    :last
  end
end
