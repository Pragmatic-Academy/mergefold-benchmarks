defmodule ObanBench.Step do
  @moduledoc """
  Every step of the benchmark's workflows (`ObanBench.Workflow`): it waits,
  as a step calling an API or a model would, records when it ran, and works
  out what it writes to its run's state: a map, a list, then an overwrite of
  each. It emits `[:oban_bench, :node, :stop]`, with its duration in
  microseconds, for `ObanBench.Profiler`.

  Without llmstub, a step sleeps `Workflow.sleep_ms/0` and writes
  `writes/1`. With llmstub (`LLM.enabled?/0`, `LLM_CALLS=1`, run with
  `SLEEP_MS=0`), no step waits, as in the other engines' harnesses:

    * every node but the workflow's last makes one request to llmstub and
      writes as before. The two whose replies the last node saves
      (`Workflow.reply_key/1`: `job2` and `job3`, or `b` and `c`) also write
      the reply's text, under `reply_b` and `reply_c`: the state is how a
      step hands anything to a later one.
    * the last node (`job4`, or `d`) makes no request: it raises unless the
      state it was handed holds both replies, then writes its list and saves
      them, under `replies`, as `%{"b" => ..., "c" => ...}`.

  In `parallel`, `d` also raises unless the state it is handed holds both
  `b`'s list and `c`'s map, so a join that ran `d` before both branches had
  committed fails the run.
  """

  alias ObanBench.LLM
  alias ObanBench.Recorder
  alias ObanBench.Workflow

  @doc """
  Runs the step `node` of the run `run_id`, which was handed `state` (the
  run's state as its job read it, or `nil` if it reads none), and returns
  what it writes to the run's state.
  """
  def run(run_id, node, state \\ nil) do
    if node == "d", do: check_join!(state)
    work(run_id, node, fn -> changes(node, state) end)
  end

  @doc "Whether `node` reads the run's state before it runs: the join, and the last node with llmstub."
  def reads_state?(node), do: node == "d" or (LLM.enabled?() and node == Workflow.last_node())

  defp changes(node, state) do
    cond do
      not LLM.enabled?() ->
        writes(node)

      node == Workflow.last_node() ->
        Map.put(writes(node), "replies", replies!(node, state))

      true ->
        text = LLM.complete(node)

        case Workflow.reply_key(node) do
          nil -> writes(node)
          key -> Map.put(writes(node), "reply_" <> key, text)
        end
    end
  end

  defp replies!(node, state) do
    replies = %{"b" => state["reply_b"], "c" => state["reply_c"]}

    unless Enum.all?(Map.values(replies), &(is_binary(&1) and &1 != "")) do
      raise "#{node} wasn't handed b's and c's replies: #{inspect(replies)}"
    end

    replies
  end

  defp check_join!(state) do
    list = state["list"]
    map = state["map"]

    unless list == writes("b")["list"] and map == writes("c")["map"] do
      raise "d ran on a state without b's list and c's map: " <>
              "list #{inspect(list)}, map #{inspect(map)}"
    end
  end

  @doc """
  What the step `node` writes to its run's state, the same in every engine:
  in `chain`, `job1` a map and `job2` a list, which `job3` and `job4`
  overwrite; in `parallel`, `a` the map, `b` the list, `c` the map's
  overwrite and `d` the list's. Each write replaces the key's whole value.
  """
  def writes("job1"), do: %{"map" => %{"a" => 1, "b" => 2, "c" => 3}}
  def writes("job2"), do: %{"list" => [1, 2, 3]}
  def writes("job3"), do: %{"map" => %{"a" => 10, "b" => 20, "c" => 30}}
  def writes("job4"), do: %{"list" => [10, 20, 30]}
  def writes("a"), do: writes("job1")
  def writes("b"), do: writes("job2")
  def writes("c"), do: writes("job3")
  def writes("d"), do: writes("job4")

  @doc "The state's map and list once every step has run (the same in both workflows)."
  def final_state, do: Map.merge(writes("job3"), writes("job4"))

  @doc """
  One step's work: `fun`, then a sleep of `Workflow.sleep_ms/0`. Records
  when it ran for the run `run_id`, emits `[:oban_bench, :node, :stop]` and
  returns what `fun` returned.
  """
  def work(run_id, node, fun) do
    started = Recorder.now()
    result = fun.()
    with ms when ms > 0 <- Workflow.sleep_ms(), do: Process.sleep(ms)
    finished = Recorder.now()
    Recorder.node_ran(run_id, node, started, finished)

    :telemetry.execute(
      [:oban_bench, :node, :stop],
      %{duration: finished - started},
      %{node: node}
    )

    result
  end
end
