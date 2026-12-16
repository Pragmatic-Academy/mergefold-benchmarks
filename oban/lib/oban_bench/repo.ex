defmodule ObanBench.Repo do
  @moduledoc "The benchmark's repo: Oban's jobs and each run's state."

  use Ecto.Repo,
    otp_app: :oban_bench,
    adapter: Ecto.Adapters.Postgres
end
