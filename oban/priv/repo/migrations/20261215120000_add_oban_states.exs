defmodule ObanBench.Repo.Migrations.AddObanStates do
  @moduledoc "The state of each run (`ObanBench.Chain`)."

  use Ecto.Migration

  def change do
    create table(:bench_oban_states, primary_key: false) do
      add :run, :bigint, primary_key: true
      add :state, :map, null: false
    end
  end
end
