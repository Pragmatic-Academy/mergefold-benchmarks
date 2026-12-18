import Config

config :oban_bench, ecto_repos: [ObanBench.Repo]

# Each step sleeps this long (SLEEP_MS overrides it, config/runtime.exs).
config :oban_bench, sleep_ms: 10

# The time on every line: the RAM figures (mem.py) find a round's measured
# window by its "profile, whole scenario" line.
config :logger, :default_formatter,
  format: "$time $metadata[$level] $message\n",
  metadata: [:request_id]

config :logger, level: :info
