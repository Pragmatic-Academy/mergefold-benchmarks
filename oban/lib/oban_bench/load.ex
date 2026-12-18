defmodule ObanBench.Load do
  @moduledoc """
  Starts runs of a workload (`ObanBench.Workload`), in three ways:

    * `closed_loop/2` starts one run at a time, each once the one before has
      finished: a run's latency with nothing else going on.
    * `open_loop/3` starts runs at a steady rate, whether or not earlier ones
      have finished, as users would: the latency a given load gets. Each run
      is planned for its time on a fixed schedule and started then in a
      process of its own, so a slow start never delays the next one, and its
      latency counts from when it was planned (no coordinated omission).
    * `burst/2` starts many runs at once, in one batch: how fast a backlog
      drains.
    * `bursts/7` starts a batch in bursts a fixed time apart, each run on its
      own (`invoke`, not one batch insert), as the other engines' harnesses
      do with `--bursts`: how a backlog that keeps arriving drains.

  Each takes the workload's module and the context its `prepare/0` returned.
  """

  alias ObanBench.Recorder

  # The generator wakes this often, and starts every run planned since.
  @tick_ms 2

  @doc "Starts `count` runs, one at a time. Returns their IDs."
  def closed_loop(workload, context, count) do
    for i <- 1..count//1 do
      planned = Recorder.now()
      run_id = invoke(workload, context, i, planned)
      :ok = await!(run_id, 60_000)
      run_id
    end
  end

  @doc """
  Starts `rate` runs a second for `duration_ms`. Returns when the first was
  planned, and how many it planned.
  """
  def open_loop(workload, context, rate, duration_ms) do
    interval = 1_000_000 / rate
    count = trunc(rate * duration_ms / 1000)
    origin = Recorder.now()
    schedule({workload, context}, origin, interval, 0, count)
    {origin, count}
  end

  defp schedule(_target, _origin, _interval, i, count) when i >= count, do: :ok

  defp schedule({workload, context} = target, origin, interval, i, count) do
    now = Recorder.now()
    due = Enum.take_while(i..(count - 1)//1, &(origin + &1 * interval <= now))

    for n <- due do
      planned = trunc(origin + n * interval)

      Task.Supervisor.start_child(ObanBench.TaskSupervisor, fn ->
        try do
          invoke(workload, context, n, planned)
        rescue
          _error -> Recorder.invoke_failed()
        end
      end)
    end

    Process.sleep(@tick_ms)
    schedule(target, origin, interval, i + length(due), count)
  end

  @doc "Starts `count` runs at once, in one batch. Returns their IDs."
  def burst(workload, context, count) do
    started = Recorder.now()
    run_ids = workload.batch(context, count)
    returned = Recorder.now()
    for run_id <- run_ids, do: Recorder.invoked(run_id, started, started, returned)
    run_ids
  end

  @doc """
  Starts `bursts` bursts of `burst_size` runs each, `interval_ms` apart
  (start to start), numbered from `first`. Each run is started on its own,
  by `submitters` processes taking the runs in order, as many at once as
  there are submitters. A burst doesn't wait for the one before to be
  accepted: its runs are due at its scheduled start, and each run's latency
  counts from it (no coordinated omission). A run that fails to start is
  counted (`Recorder.invoke_failed/0`).

  Returns the batch's start, its bursts' scheduled starts, the IDs of the
  runs started, how many failed to start, and when the last start returned.
  """
  def bursts(workload, context, first, bursts, burst_size, interval_ms, submitters) do
    start = Recorder.now()
    burst_starts = for k <- 0..(bursts - 1)//1, do: start + k * interval_ms * 1000

    due =
      burst_starts
      |> Stream.with_index()
      |> Stream.flat_map(fn {burst_start, k} ->
        wait = div(burst_start - Recorder.now(), 1000)
        if wait > 0, do: Process.sleep(wait)
        Enum.map(0..(burst_size - 1)//1, &{first + k * burst_size + &1, burst_start})
      end)

    results =
      Task.Supervisor.async_stream_nolink(
        ObanBench.TaskSupervisor,
        due,
        fn {i, planned} -> invoke(workload, context, i, planned) end,
        max_concurrency: submitters,
        ordered: false,
        timeout: :infinity
      )
      |> Enum.to_list()

    run_ids = for {:ok, run_id} <- results, do: run_id
    failed = length(results) - length(run_ids)
    for _ <- 1..failed//1, do: Recorder.invoke_failed()

    %{
      start: start,
      burst_starts: burst_starts,
      run_ids: run_ids,
      failed: failed,
      submitted: Recorder.now()
    }
  end

  @doc "Waits until every run in `run_ids` has finished, for at most `timeout_ms` in all."
  def await_all(run_ids, timeout_ms) do
    deadline = Recorder.now() + timeout_ms * 1000

    Enum.reduce_while(run_ids, :ok, fn run_id, :ok ->
      left = max(div(deadline - Recorder.now(), 1000), 0)

      case await(run_id, left) do
        :ok -> {:cont, :ok}
        :timeout -> {:halt, :timeout}
      end
    end)
  end

  defp invoke(workload, context, i, planned) do
    started = Recorder.now()
    run_id = workload.invoke(context, i)
    Recorder.invoked(run_id, planned, started, Recorder.now())
    run_id
  end

  defp await(run_id, timeout) do
    case Recorder.await(run_id, timeout) do
      :timeout -> :timeout
      _finished -> :ok
    end
  end

  defp await!(run_id, timeout) do
    case await(run_id, timeout) do
      :ok -> :ok
      :timeout -> raise "run #{run_id} didn't finish within #{timeout} ms"
    end
  end
end
