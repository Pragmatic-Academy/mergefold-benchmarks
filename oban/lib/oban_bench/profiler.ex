defmodule ObanBench.Profiler do
  @moduledoc """
  Logs, every second while a scenario is measured, where the time goes, and
  once more for the whole scenario when it stops, so the log shows what holds
  throughput back. What tells the engine's jobs and queries apart is the
  workload's `profile/1` (`ObanBench.Workload`).
  Each entry has these lines:

    * `rate` — runs and jobs finished per second, by kind of job (the step
      of the chain it runs, `job1` to `job4`); the backlog; and the CPU each
      container used.
    * `queued` — how long a job waited between being enqueued and starting.
    * `job` — what a job's time went to: its node, its queries, waiting for a
      connection from the pool, and the rest. The rest is mostly round trips
      the queries' times miss: Postgrex prepares a raw-SQL statement
      (`Repo.query`) in a round trip of its own, which DBConnection doesn't
      time inside a transaction. The engine's own code is a small part of it.
    * `ack` — recording the job as done once it has run: Oban's completion.
    * `slots` — how long a job holds one of the queue's slots (Little's law:
      the jobs held, over the jobs finished a second) against how long it
      works (job and ack). The rest is spent waiting for the producer to free
      the slot.
    * `producer` — the queue's producer, the one process that claims its jobs:
      its claims, how many jobs each takes, the time its queries take, and
      the share of its time spent on them or running.
    * `postgres` — what Postgres's busy backends wait on, sampled ten times a
      second from `pg_stat_activity`: `CPU` when they wait on nothing, `idle
      in transaction` when they wait for the application mid-transaction.
    * `sql` — the queries, and the statements that took the most time.

  It reads the engine's job telemetry, the repo's query telemetry and the
  nodes' `[:oban_bench, :node, :stop]` events. A query is told apart by
  the process that runs it: a job's own before the job ends, unless the
  workload names it an acknowledgement, which it is anyway once the job has
  ended; the producer's; and any other. The producer's state is an internal
  of its engine, read with `:sys.get_state/1`.
  """

  require Logger

  alias ObanBench.Probe
  alias ObanBench.Recorder

  @typedoc """
  What tells a workload's jobs and queries apart:

    * `job_event` — the prefix of its engine's job telemetry, as
      `[:oban, :job]`;
    * `kinds` — its kinds of job, in a run's order, the last one ending it;
    * `watches?` — whether a job event's metadata is of its queue;
    * `kind` — a job's kind;
    * `enqueued_at` — when a job was enqueued, as a `DateTime`;
    * `claim?` — whether a statement claims jobs;
    * `ack?` — whether a statement records a job as done;
    * `statement_name` — a query's statement name, or `nil` for the default;
    * `producer` — the queue's producer's pid;
    * `backlog` — the jobs not done yet, and how long the oldest has waited,
      as `%{tasks: count, age: seconds}`;
    * `samples_postgres?` — whether to sample what Postgres's backends wait
      on (default `true`).
  """
  @type spec :: %{
          optional(:samples_postgres?) => boolean(),
          job_event: [atom()],
          kinds: [String.t()],
          watches?: (map() -> boolean()),
          kind: (term() -> String.t()),
          enqueued_at: (term() -> DateTime.t() | nil),
          claim?: (String.t() -> boolean()),
          ack?: (String.t() -> boolean()),
          statement_name: (String.t() -> String.t() | nil),
          producer: (-> pid() | nil),
          backlog: (-> %{tasks: non_neg_integer(), age: non_neg_integer() | nil})
        }

  @table :oban_bench_profile
  @statements :oban_bench_statements
  @job_key {__MODULE__, :job}

  # The producer and pg_stat_activity are sampled this often, and an entry is
  # logged every @samples_per_entry samples.
  @sample_ms 100
  @samples_per_entry 10

  @doc "Starts profiling the jobs `spec` tells apart."
  @spec start(spec()) :: pid()
  def start(spec) do
    parent = self()
    pid = spawn_link(fn -> init(spec, parent) end)

    receive do
      {:profiling, ^pid} -> pid
    end
  end

  @doc """
  Stops `profiler`, logs the whole scenario, and returns its backlog and
  producer figures and the profile, for the scenario's results.
  """
  def stop(profiler) do
    send(profiler, {:stop, self()})

    receive do
      {:profile, ^profiler, summary} -> summary
    end
  end

  ## Telemetry handlers, run in the process that emits the event.

  @doc false
  def handle_event([_engine, :job, :start], _measurements, %{job: job} = metadata, _config) do
    with %{} = spec <- spec(), true <- spec.watches?.(metadata) do
      kind = spec.kind.(job)
      Process.put(@job_key, {kind, 0, 0, 0})
      bump({:started, kind}, [{2, 1}, {3, queued_us(spec.enqueued_at.(job))}])
    end

    :ok
  end

  def handle_event([_engine, :job, event], %{duration: duration}, metadata, _config)
      when event in [:stop, :exception] do
    case Process.get(@job_key) do
      {kind, queries, query_us, pool_us} ->
        # Queries from here on record the job as done.
        Process.put(@job_key, :ack)
        failed = if event == :stop and metadata[:state] == :success, do: 0, else: 1

        bump({:job, kind}, [
          {2, 1},
          {3, us(duration)},
          {4, query_us},
          {5, pool_us},
          {6, queries},
          {7, failed}
        ])

      _other ->
        :ok
    end

    :ok
  end

  def handle_event([:oban_bench, :node, :stop], %{duration: duration}, %{node: node}, _) do
    bump({:node, node_kind(node)}, [{2, 1}, {3, duration}])
    :ok
  end

  # The repo's query event, which the handler is given as its config.
  def handle_event(event, measurements, metadata, event) do
    case spec() do
      %{} = spec -> query(spec, measurements, metadata)
      nil -> :ok
    end
  end

  def handle_event(_event, _measurements, _metadata, _config), do: :ok

  defp query(spec, measurements, metadata) do
    query_us = us(measurements[:query_time]) + us(measurements[:decode_time])
    pool_us = us(measurements[:queue_time])
    statement = statement(metadata[:query], metadata[:source], spec)

    scope =
      case Process.get(@job_key) do
        {kind, queries, job_query_us, job_pool_us} ->
          if spec.ack?.(statement) do
            :ack
          else
            Process.put(
              @job_key,
              {kind, queries + 1, job_query_us + query_us, job_pool_us + pool_us}
            )

            :job
          end

        :ack ->
          :ack

        nil ->
          if self() == spec.producer_pid, do: :claim, else: :other
      end

    bump({:sql, scope, statement}, [{2, 1}, {3, query_us}, {4, pool_us}, {5, rows(metadata)}])
    :ok
  end

  defp spec, do: :persistent_term.get({__MODULE__, :spec}, nil)

  ## The profiler's process.

  defp init(spec, parent) do
    :ets.new(@table, [:named_table, :public, :set, write_concurrency: true])
    :ets.new(@statements, [:named_table, :public, :set, read_concurrency: true])
    spec = Map.put(spec, :producer_pid, spec.producer.())
    :persistent_term.put({__MODULE__, :spec}, spec)
    repo_event = repo_event()

    :telemetry.attach_many(
      {__MODULE__, self()},
      [
        spec.job_event ++ [:start],
        spec.job_event ++ [:stop],
        spec.job_event ++ [:exception],
        [:oban_bench, :node, :stop],
        repo_event
      ],
      &__MODULE__.handle_event/4,
      repo_event
    )

    send(parent, {:profiling, self()})
    now = Recorder.now()
    mark = %{at: now, counters: %{}, cpu: Probe.cpu_us()}

    loop(%{
      spec: spec,
      started: now,
      first: mark,
      last: mark,
      window: new_window(),
      whole: new_window(),
      seconds: []
    })
  end

  defp loop(state) do
    receive do
      {:stop, from} ->
        :telemetry.detach({__MODULE__, self()})
        state = if state.window.samples > 0, do: log_entry(state), else: state
        send(from, {:profile, self(), finish(state)})
    after
      @sample_ms ->
        state = sample(state)

        state =
          if state.window.samples >= @samples_per_entry, do: log_entry(state), else: state

        loop(state)
    end
  end

  defp new_window,
    do: %{samples: 0, running: 0, mailbox: 0, busy: 0, waits: %{}, running_max: 0, mailbox_max: 0}

  # One sample of the producer and of what Postgres's backends wait on.
  defp sample(state) do
    {running, mailbox, busy} = producer(state.spec.producer_pid)
    waits = if Map.get(state.spec, :samples_postgres?, true), do: pg_waits(), else: %{}

    add = fn window ->
      %{
        window
        | samples: window.samples + 1,
          running: window.running + running,
          mailbox: window.mailbox + mailbox,
          busy: window.busy + busy,
          running_max: max(window.running_max, running),
          mailbox_max: max(window.mailbox_max, mailbox),
          waits: Map.merge(window.waits, waits, fn _, a, b -> a + b end)
      }
    end

    %{state | window: add.(state.window), whole: add.(state.whole)}
  end

  # Oban's producer keeps the jobs it runs in `running`.
  defp producer(pid) when is_pid(pid) do
    case Process.info(pid, [:message_queue_len, :status]) do
      [message_queue_len: mailbox, status: status] ->
        busy = if status in [:running, :runnable, :garbage_collecting], do: 1, else: 0
        {map_size(:sys.get_state(pid).running), mailbox, busy}

      nil ->
        {0, 0, 0}
    end
  end

  defp producer(nil), do: {0, 0, 0}

  defp pg_waits do
    %{rows: rows} =
      ObanBench.Repo.query!("""
      SELECT CASE WHEN state = 'active'
                  THEN coalesce(wait_event_type || ':' || wait_event, 'CPU')
                  ELSE state END,
             count(*)
      FROM pg_stat_activity
      WHERE datname = current_database() AND backend_type = 'client backend'
        AND pid <> pg_backend_pid() AND state <> 'idle'
      GROUP BY 1
      """)

    Map.new(rows, fn [wait, count] -> {wait, count} end)
  end

  defp log_entry(state) do
    now = Recorder.now()
    counters = counters()
    cpu = Probe.cpu_us()
    %{tasks: tasks, age: age} = state.spec.backlog.()

    entry =
      entry(
        state.spec,
        diff(counters, state.last.counters),
        state.window,
        now - state.last.at,
        cores(state.last.cpu, cpu, now - state.last.at),
        %{tasks: tasks, age: age}
      )

    t = Float.round((now - state.started) / 1_000_000, 1)
    Logger.info(["profile t=#{t}s\n", format(state.spec, entry)])

    second = %{tasks: tasks, age: age}

    %{
      state
      | last: %{at: now, counters: counters, cpu: cpu},
        window: new_window(),
        seconds: [second | state.seconds]
    }
  end

  defp finish(state) do
    now = Recorder.now()
    elapsed = now - state.started

    entry =
      entry(
        state.spec,
        counters(),
        state.whole,
        elapsed,
        cores(state.first.cpu, Probe.cpu_us(), elapsed),
        nil
      )

    Logger.info(["profile, whole scenario\n", format(state.spec, entry)])

    :persistent_term.erase({__MODULE__, :spec})
    whole = state.whole

    %{
      backlog_max: state.seconds |> Enum.map(& &1.tasks) |> Enum.max(fn -> nil end),
      oldest_age_max_s:
        state.seconds |> Enum.map(& &1.age) |> Enum.reject(&is_nil/1) |> Enum.max(fn -> nil end),
      running_mean: per_sample(whole.running, whole),
      running_max: whole.running_max,
      producer_mailbox_mean: per_sample(whole.mailbox, whole),
      producer_mailbox_max: whole.mailbox_max,
      profile: entry
    }
  end

  ## Working out an entry.

  # What happened over `elapsed_us`: `counters` hold the sums since the
  # last entry, `window` the samples taken since.
  defp entry(spec, counters, window, elapsed_us, cores, backlog) do
    seconds = elapsed_us / 1_000_000
    get = fn key, n -> counters |> Map.get(key, {}) |> field(n) end

    jobs =
      Map.new(spec.kinds, fn kind ->
        count = get.({:job, kind}, 1)
        job_us = get.({:job, kind}, 2)
        query_us = get.({:job, kind}, 3)
        pool_us = get.({:job, kind}, 4)
        node_us = mean(get.({:node, kind}, 2), get.({:node, kind}, 1))
        job = mean(job_us, count)

        {kind,
         %{
           per_s: rate(count, seconds),
           failed: get.({:job, kind}, 6),
           queries: mean(get.({:job, kind}, 5), count) |> round1(),
           queued_ms: ms(mean(get.({:started, kind}, 2), get.({:started, kind}, 1))),
           job_ms: ms(job),
           node_ms: ms(node_us),
           sql_ms: ms(mean(query_us, count)),
           pool_ms: ms(mean(pool_us, count)),
           rest_ms: ms(job && job - (node_us || 0) - mean(query_us, count) - mean(pool_us, count))
         }}
      end)

    jobs_done = Enum.sum(for kind <- spec.kinds, do: get.({:job, kind}, 1))
    job_us = Enum.sum(for kind <- spec.kinds, do: get.({:job, kind}, 2))
    sql = sql(counters)
    ack = Map.get(sql.by_scope, :ack, %{count: 0, us: 0, pool_us: 0})
    producer = Map.get(sql.by_scope, :claim, %{count: 0, us: 0, pool_us: 0})
    claims = sql(counters, fn scope, statement -> scope == :claim and spec.claim?.(statement) end)
    running = per_sample(window.running, window) || 0.0
    jobs_per_s = jobs_done / seconds
    work_us = mean(job_us + ack.us + ack.pool_us, jobs_done)

    %{
      seconds: round1(seconds),
      runs_per_s: rate(get.({:job, List.last(spec.kinds)}, 1), seconds),
      jobs_per_s: round1(jobs_per_s),
      jobs: jobs,
      backlog: backlog,
      cores: cores,
      ack_ms: ms(mean(ack.us + ack.pool_us, jobs_done)),
      slots: %{
        held: running,
        held_ms: if(jobs_per_s > 0, do: round2(running / jobs_per_s * 1000)),
        working_ms: ms(work_us),
        waiting_ms:
          if(jobs_per_s > 0 and work_us, do: round2(running / jobs_per_s * 1000 - work_us / 1000))
      },
      producer: %{
        claims_per_s: rate(claims.count, seconds),
        claimed_per_claim: round2(mean(claims.rows, claims.count) || 0),
        queries_per_claim: round1(mean(producer.count, claims.count)),
        sql_ms_per_claim: ms(mean(producer.us, claims.count)),
        pool_ms_per_claim: ms(mean(producer.pool_us, claims.count)),
        querying_pct: round1(100 * (producer.us + producer.pool_us) / elapsed_us),
        running_pct: round1(100 * window.busy / max(window.samples, 1)),
        mailbox: per_sample(window.mailbox, window)
      },
      postgres:
        window.waits
        |> Enum.map(fn {wait, count} -> {wait, round1(count / max(window.samples, 1))} end)
        |> Enum.sort_by(&elem(&1, 1), :desc)
        |> Map.new(),
      sql: %{
        per_s: rate(sql.count, seconds),
        pool_ms: ms(mean(sql.pool_us, sql.count)),
        top:
          sql.by_statement
          |> Enum.sort_by(fn {_, s} -> s.us + s.pool_us end, :desc)
          |> Enum.take(8)
          |> Enum.map(fn {name, s} ->
            %{
              statement: name,
              per_s: rate(s.count, seconds),
              ms: ms(mean(s.us, s.count)),
              pool_ms: ms(mean(s.pool_us, s.count)),
              total_s: round2((s.us + s.pool_us) / 1_000_000)
            }
          end)
      }
    }
  end

  defp sql(counters, keep? \\ fn _scope, _statement -> true end) do
    rows =
      for {{:sql, scope, statement}, values} <- counters,
          keep?.(scope, statement),
          do: {scope, statement, values}

    sum = fn rows ->
      Enum.reduce(rows, %{count: 0, us: 0, pool_us: 0, rows: 0}, fn {_, _, v}, acc ->
        %{
          count: acc.count + field(v, 1),
          us: acc.us + field(v, 2),
          pool_us: acc.pool_us + field(v, 3),
          rows: acc.rows + field(v, 4)
        }
      end)
    end

    total = sum.(rows)

    Map.merge(total, %{
      by_scope: rows |> Enum.group_by(&elem(&1, 0)) |> Map.new(fn {k, v} -> {k, sum.(v)} end),
      by_statement: rows |> Enum.group_by(&elem(&1, 1)) |> Map.new(fn {k, v} -> {k, sum.(v)} end)
    })
  end

  defp format(spec, e) do
    kinds = fn fun -> Enum.map_join(spec.kinds, ", ", &"#{&1} #{fun.(e.jobs[&1])}") end

    backlog =
      if e.backlog, do: " | backlog #{e.backlog.tasks} tasks, oldest #{e.backlog.age} s", else: ""

    job = fn j ->
      node = if j.node_ms, do: "node #{j.node_ms} + ", else: ""

      "#{j.job_ms} = #{node}sql #{j.sql_ms} (#{j.queries} queries) + pool #{j.pool_ms} + rest #{j.rest_ms}"
    end

    """
      rate      #{e.runs_per_s} runs/s, #{e.jobs_per_s} jobs/s (#{kinds.(& &1.per_s)})#{backlog} | cpu: bench #{e.cores.bench} cores, postgres #{e.cores.pg} cores
      queued    ms before starting: #{kinds.(& &1.queued_ms)}
      job       ms: #{kinds.(job)}
      ack       #{e.ack_ms} ms per job
      slots     #{e.slots.held} held on average; a job holds one #{e.slots.held_ms} ms, works #{e.slots.working_ms} ms (job + ack), waits #{e.slots.waiting_ms} ms for the producer
      producer  #{e.producer.claims_per_s} claims/s taking #{e.producer.claimed_per_claim} jobs each, #{e.producer.queries_per_claim} queries taking #{e.producer.sql_ms_per_claim} ms + pool #{e.producer.pool_ms_per_claim} ms per claim; querying #{e.producer.querying_pct}% of the time, running #{e.producer.running_pct}%; mailbox #{e.producer.mailbox}
      postgres  busy backends on average: #{Enum.map_join(Enum.sort_by(e.postgres, &elem(&1, 1), :desc), ", ", fn {w, n} -> "#{w} #{n}" end)}
      sql       #{e.sql.per_s} queries/s, #{e.sql.pool_ms} ms pool wait on average; most time: #{Enum.map_join(Enum.take(e.sql.top, 6), ", ", &"#{&1.statement} #{&1.per_s}/s x #{&1.ms} ms")}
    """
  end

  ## Counters.

  # Each key holds up to seven counters after it; update_counter/4 adds to
  # several at once.
  defp bump(key, ops) do
    :ets.update_counter(@table, key, ops, {key, 0, 0, 0, 0, 0, 0, 0})
  rescue
    # The profiler stopped, and its table with it, while this event ran.
    ArgumentError -> :ok
  end

  defp counters,
    do:
      @table |> :ets.tab2list() |> Map.new(fn row -> {elem(row, 0), Tuple.delete_at(row, 0)} end)

  defp diff(later, before) do
    Map.new(later, fn {key, values} ->
      case before do
        %{^key => old} ->
          {key,
           List.to_tuple(Enum.zip_with(Tuple.to_list(values), Tuple.to_list(old), &(&1 - &2)))}

        _ ->
          {key, values}
      end
    end)
  end

  # The `n`th counter, from 1, of a key's tuple of counters.
  defp field(values, n) when tuple_size(values) >= n, do: elem(values, n - 1)
  defp field(_values, _n), do: 0

  ## Telling things apart.

  defp node_kind(name) when is_binary(name), do: name
  defp node_kind(_name), do: "other"

  defp queued_us(%DateTime{} = at),
    do: max(System.os_time(:microsecond) - DateTime.to_unix(at, :microsecond), 0)

  defp queued_us(_at), do: 0

  # A query's statement: the workload's name for it, or its verb and table. Names are cached: a statement's text recurs.
  defp statement(query, source, spec) when is_binary(query) do
    case :ets.lookup(@statements, query) do
      [{_, name}] ->
        name

      [] ->
        name = spec.statement_name.(query) || statement_name(query, source)
        :ets.insert(@statements, {query, name})
        name
    end
  rescue
    ArgumentError -> "?"
  end

  defp statement(_query, _source, _spec), do: "?"

  defp statement_name(query, source) do
    verb = query |> String.trim_leading() |> String.split(~r/\s+/, parts: 2) |> hd()
    table = source || table_in(query)
    Enum.join(Enum.reject([String.downcase(verb), table], &is_nil/1), " ")
  end

  defp table_in(query) do
    case Regex.run(~r/(?:FROM|INTO|UPDATE)\s+(?:"?\w+"?\.)?"?(\w+)"?/i, query) do
      [_, table] -> table
      nil -> nil
    end
  end

  defp rows(%{result: {:ok, %{num_rows: rows}}}) when is_integer(rows), do: rows
  defp rows(_metadata), do: 0

  # Ecto's default prefix for a repo's telemetry is its module's name.
  defp repo_event do
    repo = ObanBench.Repo

    prefix =
      Keyword.get_lazy(repo.config(), :telemetry_prefix, fn ->
        repo |> Module.split() |> Enum.map(&(&1 |> Macro.underscore() |> String.to_atom()))
      end)

    prefix ++ [:query]
  end

  ## Arithmetic.

  defp us(nil), do: 0
  defp us(native), do: System.convert_time_unit(native, :native, :microsecond)

  defp mean(_sum, 0), do: nil
  defp mean(sum, count), do: sum / count

  defp per_sample(_sum, %{samples: 0}), do: nil
  defp per_sample(sum, %{samples: samples}), do: round1(sum / samples)

  defp rate(count, seconds) when seconds > 0, do: round1(count / seconds)
  defp rate(_count, _seconds), do: 0.0

  defp cores(before, later, elapsed_us) do
    Map.new([:bench, :pg], fn side ->
      {side,
       if(before[side] && later[side], do: round2((later[side] - before[side]) / elapsed_us))}
    end)
  end

  defp ms(nil), do: nil
  defp ms(us), do: round2(us / 1000)

  defp round1(nil), do: nil
  defp round1(value), do: Float.round(value / 1, 1)

  defp round2(value), do: Float.round(value / 1, 2)
end
