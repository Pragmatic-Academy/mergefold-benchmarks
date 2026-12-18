defmodule ObanBench.Repo.Migrations.AddObanJoinArrivals do
  @moduledoc """
  The idempotent join (`ObanBench.Join`): how many arrivals each run's join
  expects, and one row per branch that arrived (or was skipped).
  """

  use Ecto.Migration

  def change do
    alter table(:bench_oban_states) do
      add :expected, :integer
    end

    create table(:bench_oban_arrivals, primary_key: false) do
      add :run, :bigint, primary_key: true
      add :join_node, :text, primary_key: true
      add :branch, :text, primary_key: true
      add :skipped, :boolean, null: false, default: false
      add :output, :map
    end
  end
end
