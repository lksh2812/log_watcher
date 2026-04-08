defmodule LogWatcher.Application do
  # See https://hexdocs.pm/elixir/Application.html
  # for more information on OTP Applications
  @moduledoc false

  use Application
  require Logger

  @impl true
  def start(_type, _args) do
    log_path = System.get_env("LOG_PATH", "/tmp/log_watcher.log")

    unless File.exists?(log_path) do
      Logger.warning("[LogWatcher] #{log_path} does not exist, creating empty file.")
      File.touch!(log_path)
    end

    children = [
      {LogWatcher.Watcher, log_path},
      {LogWatcher.LogGenerator, log_path},
      {Plug.Cowboy,
       scheme: :http,
       plug: LogWatcher.Router,
       options: [port: 4000, protocol_options: [idle_timeout: :infinity]]}
    ]

    # See https://hexdocs.pm/elixir/Supervisor.html
    # for other strategies and supported options
    opts = [strategy: :one_for_one, name: LogWatcher.Supervisor]
    Supervisor.start_link(children, opts)
  end
end
