# nomad-tui

A terminal UI for [HashiCorp Nomad](https://www.nomadproject.io/), built with [ratatui](https://ratatui.rs/).

It gives a live, keyboard-driven view of jobs, deployments, allocations, and the cluster event stream, without leaving the terminal.

[![asciicast](https://asciinema.org/a/GKuO6MlyTLfqjixQ.svg)](https://asciinema.org/a/GKuO6MlyTLfqjixQ)

## Features

- **Jobs** — browse jobs in a namespace, switch namespaces, drill into a job's allocations.
- **Deployments** — list deployments (filterable to running-only), drill into a deployment's allocations.
- **Allocations** — inspect allocations for a job or deployment, restart an allocation.
- **Events** — live streaming view of the Nomad event stream (jobs, deployments, evaluations, nodes, services, allocations, ACL tokens/policies), with a detail popup showing the full pretty-printed JSON payload.
- Auto-refreshing panes with a configurable refresh interval.

## Installation

Requires a Rust toolchain (edition 2024).

```bash
cargo build --release
```

The binary is produced at `target/release/nomad-tui`.

## Usage

```bash
nomad-tui [--topics <topics>]
```

- `--topics` — comma-separated list of event topics to subscribe to. Each topic can be bare (`Job`) or qualified (`Job:my-job-id`). Available topics: `Job`, `Deployment`, `Evaluation`, `Node`, `Service`, `Allocation`, `ACLToken`, `ACLPolicy`. Defaults to all topics when omitted.

### Configuration

nomad-tui connects using the standard Nomad CLI environment variables:

| Variable             | Description                                          | Default                  |
|----------------------|-------------------------------------------------------|---------------------------|
| `NOMAD_ADDR`         | Base URL of the Nomad HTTP API                        | `http://127.0.0.1:4646`  |
| `NOMAD_TOKEN`        | ACL token                                              | —                         |
| `NOMAD_NAMESPACE`    | Default namespace                                      | `default`                |
| `NOMAD_CACERT`       | Path to PEM CA certificate                             | —                         |
| `NOMAD_CLIENT_CERT`  | Path to PEM client certificate (mTLS)                  | —                         |
| `NOMAD_CLIENT_KEY`   | Path to PEM client private key (mTLS)                  | —                         |
| `NOMAD_SKIP_VERIFY`  | Skip TLS certificate verification (any non-empty value)| —                         |

## Keybindings

| Key            | Action                                             |
|----------------|-----------------------------------------------------|
| `Tab`          | Switch pane (Jobs → Deployments → Events)           |
| `↑`/`k`, `↓`/`j` | Navigate / scroll                                  |
| `PgUp`/`PgDn`  | Page up / down                                      |
| `Enter`        | Drill into allocations, or open event detail        |
| `Esc`          | Go back to the parent pane, or close a popup        |
| `n`            | Open the namespace selector (Jobs pane)             |
| `f`            | Toggle running-only filter (Deployments pane)       |
| `r`            | Force refresh the current pane                      |
| `R`            | Restart the selected allocation (Allocations pane)  |
| `G`            | Jump to the end of the event stream (Events pane)   |
| `+`/`-`        | Increase / decrease the refresh interval            |
| `q`            | Quit (or close a popup / go back)                   |

## License

[WTFPL](LICENSE)
