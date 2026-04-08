defmodule LogWatcher.Router do
  use Plug.Router
  require Logger
  alias LogWatcher.Watcher

  plug Plug.Logger
  plug(:match)
  plug(:dispatch)

  get "/logs" do
    conn
    |> put_resp_content_type("text/html")
    |> send_file(200, Path.join(:code.priv_dir(:log_watcher), "/static/logs.html"))
  end

  get "/logs/subscribe" do
    conn =
      conn
      |> put_resp_content_type("text/event-stream")
      |> send_chunked(200)

    {:ok, lines} = Watcher.subscribe()
    payload = Jason.encode!(%{lines: lines})

    case chunk(conn, sse_event("init", payload)) do
      {:ok, conn} ->
        sse_loop(conn)

      {:error, error} ->
        Logger.warning("error while sending chunk: #{error}")
        Watcher.unsubscribe()
    end
  end

  match _ do
    send_resp(conn, 404, "Not found")
  end

  defp sse_loop(conn) do
    receive do
      {:log_lines, lines} ->
        payload = Jason.encode!(%{lines: lines})

        case chunk(conn, sse_event("update", payload)) do
          {:ok, conn} ->
            sse_loop(conn)

          {:error, reason} ->
            Logger.debug("[Router] SSE client disconnected: #{inspect(reason)}")
            Watcher.unsubscribe()
            conn
        end
    after
      10_000 ->
        case chunk(conn, sse_event("heartbeat", "")) do
          {:ok, conn} ->
            sse_loop(conn)

          {:error, _reason} ->
            Watcher.unsubscribe()
            conn
        end
    end
  end

  defp sse_event(event, data), do: "event: #{event}\ndata: #{data}\n\n"
end
