defmodule Mix.Tasks.ObanBench.Setup do
  @shortdoc "Creates the benchmark's database and runs its migrations"

  @moduledoc """
  Creates the database of `ObanBench.Repo` if it's missing and runs the
  benchmark's migrations, which install Oban's tables and
  `bench_oban_states`, without starting the app.

      mix oban_bench.setup
  """

  use Mix.Task

  @impl true
  def run(_args) do
    Mix.Task.run("app.config")
    repo = ObanBench.Repo

    case repo.__adapter__().storage_up(repo.config()) do
      :ok -> Mix.shell().info("Created the database")
      {:error, :already_up} -> :ok
      {:error, reason} -> Mix.raise("Couldn't create the database: #{inspect(reason)}")
    end

    paths = [Application.app_dir(:oban_bench, "priv/repo/migrations")]

    {:ok, _, _} = Ecto.Migrator.with_repo(repo, &Ecto.Migrator.run(&1, paths, :up, all: true))
  end
end
