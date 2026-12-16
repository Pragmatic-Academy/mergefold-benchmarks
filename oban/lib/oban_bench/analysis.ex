defmodule ObanBench.Analysis do
  @moduledoc """
  Works out a scenario's results from what `ObanBench.Recorder` recorded.

  A run's **latency** counts from when it was planned to when it finished, so
  it includes any wait to start it. Its **overhead** is its latency less the
  workload's critical path: what the engine and Postgres added. The overhead
  splits into hops: `start`, from when the run was planned to its start
  returning (inserting it), then the workload's own (`hops/3` of
  `ObanBench.Workload`), each from one node's end to the next one's
  start, measured on the run's own nodes.
  """

  alias ObanBench.Recorder

  @percentiles [p50: 0.5, p90: 0.9, p99: 0.99]

  @doc """
  The latencies of `runs`, as `ObanBench.Recorder.runs/0` gives them,
  and the throughput of every run that finished between `window_from` and
  `window_to`.
  """
  def summarize(workload, runs, {window_from, window_to}) do
    critical_ms = workload.critical_path_ms()
    measured = Enum.map(runs, &measure(workload, &1))
    finished = Enum.filter(measured, & &1.finished)
    window_s = (window_to - window_from) / 1_000_000
    in_window = Recorder.finished_between(window_from, window_to)

    latencies = Enum.map(finished, & &1.latency_ms)

    %{
      runs: length(runs),
      unfinished: length(runs) - length(finished),
      window_s: Float.round(window_s, 2),
      runs_per_s: Float.round(in_window / window_s, 1),
      tasks_per_s: Float.round(workload.tasks_per_run() * in_window / window_s, 1),
      latency_ms: distribution(latencies),
      overhead_ms: distribution(Enum.map(latencies, &(&1 - critical_ms))),
      hops_ms:
        Map.new([:start | workload.hop_names()], fn hop ->
          {hop, finished |> Enum.map(& &1.hops[hop]) |> Enum.reject(&is_nil/1) |> distribution()}
        end)
    }
  end

  defp measure(workload, {run_id, planned, started, returned}) do
    finished = Recorder.finished_at(run_id)
    hops = finished && workload.hops(run_id, returned, finished)

    %{
      started: started,
      finished: finished,
      latency_ms: finished && ms(finished - planned),
      hops:
        if(hops,
          do:
            hops
            |> Map.new(fn {hop, us} -> {hop, ms(us)} end)
            |> Map.put(:start, ms(returned - planned)),
          else: %{}
        )
    }
  end

  @doc "The mean, percentiles and maximum of `values`."
  def distribution([]), do: nil

  def distribution(values) do
    sorted = Enum.sort(values)
    count = length(sorted)
    tuple = List.to_tuple(sorted)

    percentiles =
      Map.new(@percentiles, fn {name, p} ->
        {name, round1(elem(tuple, max(ceil(p * count) - 1, 0)))}
      end)

    Map.merge(percentiles, %{
      mean: round1(Enum.sum(sorted) / count),
      max: round1(List.last(sorted)),
      min: round1(hd(sorted))
    })
  end

  defp ms(us), do: us / 1000
  defp round1(value), do: Float.round(value / 1, 1)
end
