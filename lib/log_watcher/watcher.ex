defmodule LogWatcher.Watcher do
  use GenServer
  require Logger

  @poll_interval 100
  @initial_lines 10
  @chunk_size 2048

  # client apis
  def start_link(path) do
    GenServer.start_link(__MODULE__, path, name: __MODULE__)
  end

  def subscribe() do
    GenServer.call(__MODULE__, {:subscribe, self()})
  end

  def unsubscribe() do
    GenServer.cast(__MODULE__, {:unsubscribe, self()})
  end

  # server callbacks

  @impl true
  def init(path) do
    schedule_poll()

    {:ok, %{size: size}} = File.stat(path)

    state = %{
      path: path,
      offset: size,
      clients: %{},
      buffer: ""
    }

    Logger.info("[LogWatcher] watching #{path} from offset #{size}")
    {:ok, state}
  end

  @impl true
  def handle_call({:subscribe, pid}, _from, state) do
    lines = read_last_n_lines(state.path, @initial_lines)
    ref = Process.monitor(pid)
    new_clients = Map.put(state.clients, pid, ref)

    Logger.info("[LogWatcher] Added new client, total clients: #{map_size(new_clients)}")
    {:reply, {:ok, lines}, Map.put(state, :clients, new_clients)}
  end

  @impl true
  def handle_cast({:unsubscribe, pid}, state) do
    {ref, remaining} = Map.pop(state.clients, pid)
    if ref, do: Process.demonitor(ref, [:flush])

    {:noreply, Map.put(state, :clients, remaining)}
  end

  @impl true
  def handle_info(:poll, state) do
    new_state = check_for_updates(state)
    schedule_poll()
    {:noreply, new_state}
  end

  @impl true
  def handle_info({:DOWN, _ref, :process, pid, _reason}, state) do
    Logger.debug("[LogTailer] Client process down: #{inspect(pid)}")
    {:noreply, %{state | clients: Map.delete(state.clients, pid)}}
  end

  # private functions

  defp check_for_updates(%{path: path, offset: offset} = state) do
    case File.stat(path) do
      {:ok, %{size: size}} when size > offset ->
        read_and_publish_new_lines(state, size)

      {:ok, %{size: size}} when size < offset ->
        Logger.warning("[LogWatcher] log file truncated resetting offset")
        %{state | offset: size, buffer: ""}

      {:ok, _} ->
        # no change
        state
    end
  end

  defp read_and_publish_new_lines(
         %{path: path, offset: offset, buffer: buf, clients: clients} = state,
         new_size
       ) do
    {:ok, fd} = File.open(path, [:read, :binary])
    :file.position(fd, offset)
    {:ok, new_bytes} = :file.read(fd, new_size - offset)
    File.close(fd)

    {complete_lines, new_buffer} = split_at_last_newline(buf <> new_bytes)

    if complete_lines != [] do
      broadcast(clients, complete_lines)
    end

    %{state | offset: new_size, buffer: new_buffer}
  end

  defp schedule_poll() do
    Process.send_after(__MODULE__, :poll, @poll_interval)
  end

  defp read_last_n_lines(path, n) do
    case File.stat(path) do
      {:error, _} ->
        []

      {:ok, %{size: 0}} ->
        []

      {:ok, %{size: size}} ->
        {:ok, file_descriptor} = File.open(path, [:read, :binary])
        lines = read_backwards(file_descriptor, size, n)
        File.close(file_descriptor)
        lines
    end
  end

  defp read_backwards(fd, file_size, n) do
    do_read_backwards(fd, file_size, n, _buffer = "")
  end

  defp do_read_backwards(_fd, 0 = _pos, n, buffer) do
    buffer |> parse_lines() |> Enum.take(-n)
  end

  defp do_read_backwards(fd, pos, n, buffer) do
    read_size = min(pos, @chunk_size)
    new_pos = pos - read_size

    :file.position(fd, new_pos)
    {:ok, chunk} = :file.read(fd, read_size)

    new_buffer = chunk <> buffer
    lines = parse_lines(new_buffer)

    if length(lines) >= n do
      Enum.take(lines, -n)
    else
      do_read_backwards(fd, new_pos, n, new_buffer)
    end
  end

  defp parse_lines(buffer) do
    parts = String.split(buffer, "\n")

    case List.last(parts) do
      "" -> List.delete_at(parts, -1)
      _ -> parts
    end
  end

  def split_at_last_newline(data) do
    case String.split(data, "\n") do
      [single] ->
        {[], single}

      parts ->
        complete = Enum.slice(parts, 0, length(parts) - 1)
        incomplete = List.last(parts)
        {complete, incomplete}
    end
  end

  defp broadcast(clients, lines) do
    message = {:log_lines, lines}
    Enum.each(clients, fn {pid, _ref} -> send(pid, message) end)
  end
end
