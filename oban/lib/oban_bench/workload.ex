defmodule ObanBench.Workload do
  @moduledoc """
  What a scenario runs, on one engine: here only Oban
  (`ObanBench.Workloads.Oban`), running `ObanBench.Chain`, a chain of four
  jobs, each inserting the next.

  The other engines this benchmark compares run the same chain, sleeping the
  same time in each step, so a scenario compares what each engine adds around
  the work.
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

  @optional_callbacks verify: 2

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

  @doc "The workload of the engine named `name`."
  @spec named(String.t()) :: module()
  def named("oban"), do: ObanBench.Workloads.Oban
  def named(name), do: raise(ArgumentError, "unknown engine #{inspect(name)}")
end
