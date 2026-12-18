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

# With LLM_CALLS=1, every step but a workflow's last makes one request to
# llmstub, at LLMSTUB_URL (ObanBench.LLM); with SLEEP_MS=0 no step waits.
config :oban_bench,
  llm_calls: System.get_env("LLM_CALLS", "0") == "1",
  llmstub_url: System.get_env("LLMSTUB_URL", "http://localhost:8080"),
  llmstub_pool_size: int_env.("LLMSTUB_POOL_SIZE", 256),
  sleep_ms: int_env.("SLEEP_MS", 10),
  # The parallel workflow's join: counter (default) or generic (ObanBench.Join).
  join: if(System.get_env("JOIN", "counter") == "generic", do: :generic, else: :counter)
