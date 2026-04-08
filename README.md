# LogWatcher

A real-time log viewer that tails a log file and streams new lines to the browser via Server-Sent Events (SSE).

## Requirements

- Elixir ~> 1.19

## Setup

```bash
mix deps.get
```

## Running

```bash
mix run --no-halt
```

By default it watches `/tmp/log_watcher.log`. To watch a different file, set the `LOG_PATH` environment variable:

```bash
LOG_PATH=/var/log/myapp.log mix run --no-halt
```

Then open [http://localhost:4000/logs](http://localhost:4000/logs) in your browser.

## How it works

- The watcher polls the log file every 100ms and broadcasts new lines to all connected clients
- The browser connects to `/logs/subscribe` via SSE and receives:
  - `init` — the last 10 lines on connect
  - `update` — new lines as they arrive
  - `heartbeat` — a keepalive every 10 seconds
- A built-in log generator writes a timestamped entry to the log file every second (useful for testing)
