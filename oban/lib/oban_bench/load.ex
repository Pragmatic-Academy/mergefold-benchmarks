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
