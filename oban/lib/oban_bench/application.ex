defmodule ObanBench.Application do
  @moduledoc false

  use Application

  @impl true
  def start(_type, _args) do
    children =
      [
        ObanBench.Repo,
        ObanBench.Recorder,
        ObanBench.LLM,
        {Task.Supervisor, name: ObanBench.TaskSupervisor}
      ] ++ oban()

    Supervisor.start_link(children, strategy: :one_for_one, name: ObanBench.Supervisor)
  end

  # Oban runs only where it's configured (config/runtime.exs).
  defp oban do
    case Application.get_env(:oban_bench, Oban) do
      nil -> []
      config -> [{Oban, config}]
    end
  end
end
