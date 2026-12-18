defmodule ObanBench.Workflow do
  @moduledoc """
  The benchmark's two workflows. A scenario runs one, `current/0`, which
  `select!/1` sets (`mix oban_bench.run --workflow`): `chain` unless another
  is selected.

    * `chain` (also called `sequential`) — four jobs, one after another
      (`ObanBench.Chain`):

          job1 -> job2 -> job3 -> job4

    * `parallel` — a fork and a join (`ObanBench.Parallel`): `a`, then `b`
      and `c` at once, then `d` once both have run:

          a -> b --+
          a -> c --+--> d

  The same workflows run on the other engines this benchmark compares.
  """

  @workflows [:chain, :parallel]

  @doc """
  Makes the workflow named `name` the one scenarios run: `sequential` is
  `chain`'s other name. Raises on an unknown name.
  """
  def select!("sequential"), do: select!("chain")

  def select!(name) when is_binary(name) do
    case Enum.find(@workflows, &(to_string(&1) == name)) do
      nil ->
        raise ArgumentError, "unknown workflow #{inspect(name)}"

      workflow ->
        Application.put_env(:oban_bench, :workflow, workflow)
        workflow
    end
  end

  @doc "The workflow scenarios run."
  def current, do: Application.get_env(:oban_bench, :workflow, :chain)

  @doc "Whether the workflow forks and joins."
  def branched?, do: current() == :parallel

  @doc "Its nodes, in a run's order (`b` and `c` run at once in `parallel`)."
  def nodes, do: nodes(current())

  defp nodes(:chain), do: ~w(job1 job2 job3 job4)
  defp nodes(:parallel), do: ~w(a b c d)

  @doc "The workflow's last node, whose job's end ends the run and which saves the replies with llmstub."
  def last_node, do: List.last(nodes())

  @doc """
  With llmstub, the key under which `node` writes its reply for the last
  node to save: `"b"` for `job2` or `b`, `"c"` for `job3` or `c`; `nil` for
  any other node.
  """
  def reply_key(node) when node in ["job2", "b"], do: "b"
  def reply_key(node) when node in ["job3", "c"], do: "c"
  def reply_key(_node), do: nil

  @doc "How long each node sleeps, in milliseconds: `SLEEP_MS`, 0 with llmstub."
  def sleep_ms, do: Application.get_env(:oban_bench, :sleep_ms, 10)

  @doc "How many jobs a run has: one per node."
  def tasks_per_run, do: length(nodes())

  @doc "The least time a run can take: the sleeps on its longest path."
  def critical_path_ms, do: if(branched?(), do: 3, else: 4) * sleep_ms()
end
