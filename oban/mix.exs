defmodule ObanBench.MixProject do
  use Mix.Project

  def project do
    [
      app: :oban_bench,
      version: "0.1.0",
      elixir: "~> 1.20",
      elixirc_options: [warnings_as_errors: true],
      start_permanent: Mix.env() == :prod,
      deps: deps()
    ]
  end

  def application do
    [
      mod: {ObanBench.Application, []},
      extra_applications: [:logger]
    ]
  end

  # Public Hex packages only, at the versions mix.lock pins: Oban 2.24.2 on
  # ecto_sql 3.15.0 and postgrex 0.23.0, and Finch for llmstub's requests,
  # the client Mergefold's harness uses.
  defp deps do
    [
      {:oban, "~> 2.24"},
      {:ecto_sql, "~> 3.15"},
      {:postgrex, "~> 0.23"},
      {:telemetry, "~> 1.0"},
      {:jason, "~> 1.4"},
      {:finch, "~> 0.20"}
    ]
  end
end
