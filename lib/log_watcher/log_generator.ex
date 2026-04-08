defmodule LogWatcher.LogGenerator do
  use GenServer
  require Logger

  @interval 1000

  def start_link(path) do
    GenServer.start_link(__MODULE__, path, name: __MODULE__)
  end

  @impl true
  def init(path) do
    schedule()
    {:ok, %{path: path}}
  end

  @impl true
  def handle_info(:write, %{path: path} = state) do
    ist = NaiveDateTime.utc_now() |> NaiveDateTime.add(19800, :second)
    line = "[#{NaiveDateTime.to_string(ist)} IST] log entry\n"
    File.write!(path, line, [:append])
    schedule()
    {:noreply, state}
  end

  defp schedule do
    Process.send_after(self(), :write, @interval)
  end
end
