defmodule ObanBench.Repo.Migrations.AddObanStatesJoined do
  @moduledoc "How many of a `parallel` run's branches have committed (`ObanBench.Parallel`)."

  use Ecto.Migration

  def change do
    alter table(:bench_oban_states) do
      add :joined, :integer, null: false, default: 0
    end
  end
end
