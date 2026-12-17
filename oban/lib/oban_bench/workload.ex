defmodule ObanBench.Workload do
  @moduledoc """
  What a scenario runs, on one engine: here only Oban
  (`ObanBench.Workloads.Oban`), running the current workflow
  (`ObanBench.Workflow`): `ObanBench.Chain`, a chain of four jobs, or
  `ObanBench.Parallel`, a fork and a join.

  The other engines this benchmark compares run the same workflows, with the
  same steps, so a scenario compares what each engine adds around the work.
  """

  @typedoc "What `c:prepare/0` sets up, passed back to every other callback."
  @type context :: term()

  @typedoc "A run's ID, as `ObanBench.Recorder` records it."
  @type run_id :: term()

  @doc "The engine's name, as results label it."
  @callback engine() :: String.t()

  @doc """
  Gets the engine ready: attaches the telemetry handler that tells
  `ObanBench.Recorder` of each job and of each run's end, and waits until
  its queue is read.
  """
  @callback prepare() :: context()

  @doc "Deletes every run, job and state the engine has, so a scenario starts empty."
  @callback reset(context()) :: :ok

  @doc "Starts one run. Returns its ID."
  @callback invoke(context(), pos_integer()) :: run_id()

  @doc "Starts `count` runs at once, in one batch. Returns their IDs."
  @callback batch(context(), pos_integer()) :: [run_id()]

  @doc "How many tasks a run has, each running one step."
  @callback tasks_per_run() :: pos_integer()

  @doc "The least time a run can take: the sleeps on its longest path."
  @callback critical_path_ms() :: number()

  @doc "The names of the hops `c:hops/3` works out, in a run's order."
  @callback hop_names() :: [atom()]

  @doc """
  The hops of the run `run_id`, in microseconds, from when its start
  returned to when it finished, from the step times `ObanBench.Recorder`
  holds: `nil` if any is missing.
  """
  @callback hops(run_id(), returned :: integer(), finished :: integer()) :: map() | nil

  @doc "The engine's settings, for the results."
  @callback settings(context()) :: map()

  @doc """
  Checks that the runs `run_ids` ended with the state their steps wrote
  (`ObanBench.Step.final_state/0`). Returns how many it checked and how many
  were wrong.
  """
  @callback verify(context(), [run_id()]) :: %{
              checked: non_neg_integer(),
              wrong: non_neg_integer()
            }

  @doc "For a workflow with branches, how its runs ran them (`branches/1`); `nil` otherwise."
  @callback branches([run_id()]) :: map() | nil

  @optional_callbacks verify: 2, branches: 1

  @doc "What `ObanBench.Profiler` needs to tell the engine's jobs and queries apart."
  @callback profile(context()) :: ObanBench.Profiler.spec()

  @doc "The hops of a chain: `pickup`, then each hand-off from one step to the next, then `finish`."
  @spec chain_hop_names([String.t()]) :: [atom()]
  def chain_hop_names(steps) do
    handoffs =
      steps |> Enum.chunk_every(2, 1, :discard) |> Enum.map(fn [a, b] -> :"#{a}_#{b}" end)

    [:pickup | handoffs] ++ [:finish]
  end

  @doc """
  The hops of the run `run_id` of a chain of `steps`, in microseconds:
  `pickup`, from its start returning to the first step starting; each
  hand-off, from one step ending to the next starting; and `finish`, from the
  last step ending to the run finishing. `nil` if a step's times are missing.
  """
  @spec chain_hops(run_id(), [String.t()], integer(), integer()) :: map() | nil
  def chain_hops(run_id, steps, returned, finished) do
    times = Enum.map(steps, &ObanBench.Recorder.node_times(run_id, &1))

    if Enum.all?(times) do
      handoffs =
        steps
        |> Enum.zip(times)
        |> Enum.chunk_every(2, 1, :discard)
        |> Map.new(fn [{a, {_, ended}}, {b, {started, _}}] -> {:"#{a}_#{b}", started - ended} end)

      {first_started, _} = hd(times)
      {_, last_ended} = List.last(times)
      Map.merge(handoffs, %{pickup: first_started - returned, finish: finished - last_ended})
    end
  end

  @doc """
  The hops of the run `run_id` of the `parallel` workflow, in microseconds:
  `pickup`, from its start returning to `a` starting; `a_b` and `a_c`, from
  `a` ending to each branch starting; `join`, from the later of `b` and `c`
  ending to `d` starting; and `finish`, from `d` ending to the run
  finishing. `nil` if a node's times are missing.
  """
  @spec fork_join_hops(run_id(), integer(), integer()) :: map() | nil
  def fork_join_hops(run_id, returned, finished) do
    times = Map.new(~w(a b c d), &{&1, ObanBench.Recorder.node_times(run_id, &1)})

    with %{"a" => {a_start, a_end}, "b" => {b_start, b_end}, "c" => {c_start, c_end},
           "d" => {d_start, d_end}} <- times do
      %{
        pickup: a_start - returned,
        a_b: b_start - a_end,
        a_c: c_start - a_end,
        join: d_start - max(b_end, c_end),
        finish: finished - d_end
      }
    else
      _missing -> nil
    end
  end

  @doc """
  How the runs `run_ids` of the `parallel` workflow ran their branches, as
  Mergefold's harness reports it: runs missing a node, nodes that ran more
  than once, runs whose nodes ran out of order (`b` or `c` before `a` ended,
  `d` before both ended), how often and how long `b` and `c` ran at once,
  and the gap between their starts.
  """
  def branches(run_ids) do
    alias ObanBench.Analysis
    alias ObanBench.Recorder

    nodes = ~w(a b c d)
    times = Enum.map(run_ids, fn run_id -> Map.new(nodes, &{&1, Recorder.node_times(run_id, &1)}) end)
    missing = Map.new(nodes, fn node -> {node, Enum.count(times, &is_nil(&1[node]))} end)
    ids = MapSet.new(run_ids)

    repeats =
      Enum.filter(Recorder.repeats(), fn {{run_id, _}, _} -> MapSet.member?(ids, run_id) end)

    both = for %{"b" => {_, _} = b, "c" => {_, _} = c} <- times, do: {b, c}

    out_of_order =
      Enum.count(times, fn t ->
        before_a? =
          case t["a"] do
            {_, a_end} -> Enum.any?([t["b"], t["c"]], &match?({s, _} when s < a_end, &1))
            nil -> false
          end

        d_early? =
          case {t["d"], t["b"], t["c"]} do
            {{d_start, _}, {_, b_end}, {_, c_end}} -> d_start < max(b_end, c_end)
            _ -> false
          end

        before_a? or d_early?
      end)

    overlaps =
      for {{b_start, b_end}, {c_start, c_end}} <- both,
          do: max(min(b_end, c_end) - max(b_start, c_start), 0) / 1000

    gaps = for {{b_start, _}, {c_start, _}} <- both, do: abs(b_start - c_start) / 1000

    %{
      runs: length(run_ids),
      missing_node:
        Map.put(missing, "runs", Enum.count(times, fn t -> Enum.any?(Map.values(t), &is_nil/1) end)),
      ran_twice: %{
        runs: repeats |> Enum.map(fn {{run_id, _}, _} -> run_id end) |> Enum.uniq() |> length(),
        by_node:
          repeats
          |> Enum.group_by(fn {{_, node}, _} -> node end, fn {_, count} -> count end)
          |> Map.new(fn {node, counts} -> {node, Enum.sum(counts)} end)
      },
      out_of_order: out_of_order,
      overlapped_pct:
        if(both != [], do: Float.round(100 * Enum.count(overlaps, &(&1 > 0)) / length(both), 1)),
      overlap_ms: Analysis.distribution(overlaps),
      start_gap_ms: Analysis.distribution(gaps)
    }
  end

  @doc "The workload of the engine named `name`."
  @spec named(String.t()) :: module()
  def named("oban"), do: ObanBench.Workloads.Oban
  def named(name), do: raise(ArgumentError, "unknown engine #{inspect(name)}")
end
