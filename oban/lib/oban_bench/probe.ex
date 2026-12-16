defmodule ObanBench.Probe do
  @moduledoc """
  Reads what a scenario cost: the CPU the benchmark's container and
  Postgres's used, and what Postgres committed and wrote.

  CPU comes from each container's cgroup (`cpu.stat`'s `usage_usec`): this
  node reads its own, and Postgres's through `pg_read_file/1`, which a
  superuser may call. Outside a container, or as another role, they're `nil`.
  """

  @doc "A snapshot to diff against a later one."
  def snapshot do
    repo = ObanBench.Repo

    %{"xact_commit" => commits, "tup_inserted" => inserted, "wal_lsn" => wal} =
      query_one(repo, """
      SELECT xact_commit, tup_inserted, pg_wal_lsn_diff(pg_current_wal_lsn(), '0/0')::bigint AS wal_lsn
      FROM pg_stat_database WHERE datname = current_database()
      """)

    %{
      at: ObanBench.Recorder.now(),
      counts: ObanBench.Recorder.counts(),
      bench_cpu_us: own_cpu_us(),
      pg_cpu_us: pg_cpu_us(repo),
      commits: commits,
      tuples_inserted: inserted,
      wal_bytes: wal
    }
  end

  @doc "What was spent between two snapshots: average cores used, jobs run, and Postgres's work."
  def diff(before, later) do
    wall_us = later.at - before.at
    counts = Map.new(later.counts, fn {name, count} -> {name, count - before.counts[name]} end)

    Map.merge(counts, %{
      seconds: wall_us / 1_000_000,
      bench_cores: cores(before.bench_cpu_us, later.bench_cpu_us, wall_us),
      pg_cores: cores(before.pg_cpu_us, later.pg_cpu_us, wall_us),
      commits: later.commits - before.commits,
      tuples_inserted: later.tuples_inserted - before.tuples_inserted,
      wal_bytes: later.wal_bytes - before.wal_bytes
    })
  end

  @doc "The CPU time, in microseconds, this node's container and Postgres's have used so far."
  def cpu_us, do: %{bench: own_cpu_us(), pg: pg_cpu_us(ObanBench.Repo)}

  @doc "The number of schedulers online and the cores this node's cgroup allows."
  def node_info do
    %{
      schedulers_online: System.schedulers_online(),
      cgroup_cpu_max: read_file("/sys/fs/cgroup/cpu.max"),
      cgroup_cpuset: read_file("/sys/fs/cgroup/cpuset.cpus.effective"),
      otp_release: to_string(:erlang.system_info(:otp_release)),
      elixir: System.version()
    }
  end

  @doc "Postgres's version and the settings that bear on the benchmark."
  def pg_info do
    repo = ObanBench.Repo

    settings =
      ~w(shared_buffers max_connections synchronous_commit max_wal_size wal_level)
      |> Map.new(fn name ->
        {name, query_one(repo, "SELECT current_setting($1) AS v", [name])["v"]}
      end)

    Map.merge(settings, %{
      "version" => query_one(repo, "SELECT version() AS v")["v"],
      "cpu_max" => pg_file(repo, "/sys/fs/cgroup/cpu.max"),
      "cpuset" => pg_file(repo, "/sys/fs/cgroup/cpuset.cpus.effective")
    })
  end

  defp cores(nil, _, _), do: nil
  defp cores(_, nil, _), do: nil
  defp cores(before, later, wall_us), do: Float.round((later - before) / wall_us, 2)

  defp own_cpu_us, do: usage_us(read_file("/sys/fs/cgroup/cpu.stat"))

  defp pg_cpu_us(repo), do: usage_us(pg_file(repo, "/sys/fs/cgroup/cpu.stat"))

  defp usage_us(nil), do: nil

  defp usage_us(stat) do
    case Regex.run(~r/^usage_usec (\d+)$/m, stat) do
      [_, usec] -> String.to_integer(usec)
      nil -> nil
    end
  end

  defp read_file(path) do
    case File.read(path) do
      {:ok, contents} -> String.trim(contents)
      {:error, _} -> nil
    end
  end

  # pg_read_file fails outside a container (no such file) or for a role that
  # may not read server files; either way there's nothing to report.
  defp pg_file(repo, path) do
    case repo.query("SELECT pg_read_file($1)", [path]) do
      {:ok, %{rows: [[contents]]}} -> String.trim(contents)
      {:error, _} -> nil
    end
  end

  defp query_one(repo, sql, params \\ []) do
    %{columns: columns, rows: [row]} = repo.query!(sql, params)
    columns |> Enum.zip(row) |> Map.new()
  end
end
