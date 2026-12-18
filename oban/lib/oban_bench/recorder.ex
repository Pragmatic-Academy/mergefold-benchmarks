defmodule ObanBench.Recorder do
  @moduledoc """
  Records when each run was started, when each of its nodes ran and when it
  finished, in ETS tables any process writes to, on one monotonic clock in
  microseconds.

  Each workload (`ObanBench.Workload`) tells it of every job that ends,
  and of each run's end, from its engine's telemetry.
  """

  use GenServer

  @runs :oban_bench_runs
  @nodes :oban_bench_nodes
  @done :oban_bench_done
  @waiters :oban_bench_waiters
  @repeats :oban_bench_repeats

  # :counters slots.
  @jobs 1
  @failed_jobs 2
  @finished 3
  @failed_invokes 4

  def start_link(_opts), do: GenServer.start_link(__MODULE__, nil, name: __MODULE__)

  @doc "Now, on the clock every measurement uses."
  def now, do: System.monotonic_time(:microsecond)

  @doc "Counts a job that ended, and whether it failed."
  def job_ended(:ok), do: :counters.add(counters(), @jobs, 1)

  def job_ended(:failed) do
    ref = counters()
    :counters.add(ref, @jobs, 1)
    :counters.add(ref, @failed_jobs, 1)
  end

  @doc "Records that the run `run_id` finished now, and tells whoever awaits it."
  def run_finished(run_id) do
    finished = now()
    :ets.insert(@done, {run_id, finished})
    :counters.add(counters(), @finished, 1)

    case :ets.lookup(@waiters, run_id) do
      [{_, pid}] -> send(pid, {:run_finished, run_id, finished})
      [] -> :ok
    end
  end

  @doc "Records that the run `run_id`, planned for `planned`, was started between `started` and `returned`."
  def invoked(run_id, planned, started, returned),
    do: :ets.insert(@runs, {run_id, planned, started, returned})

  @doc """
  Records that `node` of the run `run_id` ran from `started` to `finished`.
  A node that ran before for the run keeps its last times, and is counted
  in `repeats/0`.
  """
  def node_ran(run_id, node, started, finished) do
    record = {{run_id, node}, started, finished}

    unless :ets.insert_new(@nodes, record) do
      :ets.insert(@nodes, record)
      :ets.update_counter(@repeats, {run_id, node}, 1, {{run_id, node}, 0})
    end

    true
  end

  @doc "Each `{run_id, node}` that ran more than once, with how many times more."
  def repeats, do: :ets.tab2list(@repeats)

  @doc "Waits for the run `run_id` to finish, for at most `timeout` ms. Returns its end, or `:timeout`."
  def await(run_id, timeout) do
    :ets.insert(@waiters, {run_id, self()})

    result =
      case :ets.lookup(@done, run_id) do
        [{_, finished}] ->
          finished

        [] ->
          receive do
            {:run_finished, ^run_id, finished} -> finished
          after
            timeout -> :timeout
          end
      end

    :ets.delete(@waiters, run_id)
    result
  end

  @doc "Records that starting a run failed."
  def invoke_failed, do: :counters.add(counters(), @failed_invokes, 1)

  @doc "How many jobs ended, how many of them failed, how many runs finished, and how many failed to start, so far."
  def counts do
    ref = counters()

    %{
      jobs: :counters.get(ref, @jobs),
      failed_jobs: :counters.get(ref, @failed_jobs),
      finished: :counters.get(ref, @finished),
      failed_invokes: :counters.get(ref, @failed_invokes)
    }
  end

  @doc "Every run recorded: `{run_id, planned, started, returned}`."
  def runs, do: :ets.tab2list(@runs)

  @doc "When the run `run_id` finished, or `nil`."
  def finished_at(run_id) do
    case :ets.lookup(@done, run_id) do
      [{_, finished}] -> finished
      [] -> nil
    end
  end

  @doc "How many runs finished between `from` and `to`."
  def finished_between(from, to) do
    :ets.select_count(@done, [{{:_, :"$1"}, [{:>=, :"$1", from}, {:"=<", :"$1", to}], [true]}])
  end

  @doc "When `node` of the run `run_id` ran, as `{started, finished}`, or `nil`."
  def node_times(run_id, node) do
    case :ets.lookup(@nodes, {run_id, node}) do
      [{_, started, finished}] -> {started, finished}
      [] -> nil
    end
  end

  @impl true
  def init(nil) do
    for table <- [@runs, @nodes, @done, @waiters, @repeats] do
      :ets.new(table, [
        :named_table,
        :public,
        :set,
        write_concurrency: true,
        read_concurrency: true
      ])
    end

    :persistent_term.put({__MODULE__, :counters}, :counters.new(4, [:write_concurrency]))

    {:ok, nil}
  end

  defp counters, do: :persistent_term.get({__MODULE__, :counters})
end
