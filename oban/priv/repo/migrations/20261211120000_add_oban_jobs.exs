defmodule ObanBench.Repo.Migrations.AddObanJobs do
  @moduledoc "Oban's tables."

  use Ecto.Migration

  def up, do: Oban.Migration.up(version: 14)

  def down, do: Oban.Migration.down(version: 1)
end
