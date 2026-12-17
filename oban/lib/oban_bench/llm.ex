defmodule ObanBench.LLM do
  @moduledoc """
  The stub LLM the steps call: llmstub (`../llmstub`,
  github.com/Pragmatic-Academy/llmstub), at `url/0`. With `enabled?/0`
  (`LLM_CALLS=1`), every step but a workflow's last makes one request to its
  Claude endpoint, `POST /v1/messages`, and reads the reply's text
  (`ObanBench.Step`). llmstub answers at once, so a request costs its round
  trip and what each side spends on it.

  The same client as Mergefold's harness: Finch's pools of kept-alive
  connections, `System.schedulers_online/0` pools of `pool_size/0`
  connections each, opened as they are first needed.
  """

  @finch __MODULE__.Finch

  @doc "Whether steps call llmstub: `LLM_CALLS=1` (`config/runtime.exs`)."
  def enabled?, do: Application.get_env(:oban_bench, :llm_calls, false)

  @doc "Where llmstub listens: `LLMSTUB_URL` (`config/runtime.exs`)."
  def url, do: Application.get_env(:oban_bench, :llmstub_url, "http://localhost:8080")

  @doc "How many connections each pool can open: `LLMSTUB_POOL_SIZE`."
  def pool_size, do: Application.get_env(:oban_bench, :llmstub_pool_size, 256)

  @doc "Finch, for the application's supervisor."
  def child_spec(_opts) do
    Finch.child_spec(
      name: @finch,
      pools: %{default: [size: pool_size(), count: System.schedulers_online()]}
    )
  end

  @doc """
  Asks llmstub about `node`'s step and returns the text of its reply. Raises
  if the request fails or the reply isn't a 200 with a text block.
  """
  def complete(node) do
    body =
      Jason.encode!(%{
        model: "llmstub",
        max_tokens: 256,
        messages: [%{role: "user", content: "Classify the ticket of step #{node}"}]
      })

    request =
      Finch.build(:post, url() <> "/v1/messages", [{"content-type", "application/json"}], body)

    %Finch.Response{status: 200, body: reply} =
      Finch.request!(request, @finch, receive_timeout: 15_000)

    %{"content" => [%{"type" => "text", "text" => text} | _]} = Jason.decode!(reply)
    text
  end
end
