defmodule ObanBench.Step do
  @moduledoc """
  Every step of the benchmark's chain: it sleeps, as a step waiting on an
  API or a model would, records when it ran, and writes what `writes/1`
  gives for its step: a map, a list, then an overwrite of each. It emits
  `[:oban_bench, :node, :stop]`, with its duration in microseconds, for
  `ObanBench.Profiler`.

  The same steps, sleeping the same time and writing the same state, run on
  the other engines this benchmark compares.
  """

  alias ObanBench.Recorder

  @doc "How long each step sleeps, in milliseconds."
  def sleep_ms, do: Application.get_env(:oban_bench, :sleep_ms, 10)

  @doc """
  What the step `node` writes to its run's state, the same in every engine:
  `job1` a map and `job2` a list, which `job3` and `job4` overwrite, each
  replacing the key's whole value.
  """
  def writes("job1"), do: %{"map" => %{"a" => 1, "b" => 2, "c" => 3}}
  def writes("job2"), do: %{"list" => [1, 2, 3]}
  def writes("job3"), do: %{"map" => %{"a" => 10, "b" => 20, "c" => 30}}
  def writes("job4"), do: %{"list" => [10, 20, 30]}

  @doc "The state's keys once every step has run: `job3`'s map and `job4`'s list."
  def final_state, do: Map.merge(writes("job3"), writes("job4"))

  @doc """
  One step's work, the same in every engine: sleeps `sleep_ms/0`, records
  when it ran for the run `run_id`, and emits `[:oban_bench, :node, :stop]`.
  """
  def work(run_id, node) do
    started = Recorder.now()
    Process.sleep(sleep_ms())
    finished = Recorder.now()
    Recorder.node_ran(run_id, node, started, finished)

    :telemetry.execute(
      [:oban_bench, :node, :stop],
      %{duration: finished - started},
      %{node: to_string(node)}
    )
  end
end
