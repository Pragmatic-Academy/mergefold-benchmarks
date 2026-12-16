# Read when the system starts: each knob is an environment variable, so a
# benchmark can turn it.
import Config

int_env = fn name, default ->
  case System.get_env(name) do
    nil -> default
    value -> String.to_integer(value)
  end
end

# POOL_COUNT pools of POOL_SIZE connections each.
config :oban_bench, ObanBench.Repo,
  url: System.get_env("DATABASE_URL", "ecto://postgres:postgres@localhost/oban_bench"),
  pool_size: int_env.("POOL_SIZE", 10),
  pool_count: int_env.("POOL_COUNT", 1)

# Oban: one queue, `chain`, on the same repo.
config :oban_bench, Oban,
  repo: ObanBench.Repo,
  queues: [chain: int_env.("OBAN_CONCURRENCY", 5)]
