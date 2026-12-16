# swarmux

A distributed terminal multiplexer and control plane for orchestrating heterogeneous AI CLI agents (e.g., Claude Code, Aider, Codex, Pi agents) running across remote machines and devcontainers.

## Layout

| Crate | Role |
| --- | --- |
| `crates/swarmux-proto` | Wire messages, framing, Ed25519 PKI, mTLS QUIC endpoints |
| `crates/swarmuxd` | Node daemon, runs on each remote host |
| `crates/swarmux` | Orchestrator, runs on your machine |

## Status

All four planned phases are done.

- **Secure transport**: nodes authenticate orchestrators, heartbeat and answer pings.
- **Node daemon**: sessions run in PTYs owned by the daemon and keep running
  when the orchestrator disconnects. Output is numbered, kept in a ring buffer
  (10 MB per session by default) and logged to disk. On reattach the node
  replays what was missed, or sends a screen snapshot if that has left the
  buffer. Sessions that were live when the daemon last stopped are reported
  as `TerminatedHostReboot`.
- **Orchestrator TUI**: one interface over any number of nodes. Sessions on an
  unreachable node are badged `OFFLINE - RECONNECTING`, dimmed, and take no
  input. Panes, their order and the focus are kept in SQLite, so after a
  crash or a quit the next run reattaches to everything still running.
- **Containers**: a profile can run its agent inside a running Docker
  container (`docker exec -it`) or a devcontainer (`devcontainer exec`) on
  the node, with the same capture, replay and exit codes as a local command.
- **Agent state and approvals**: each node classifies its agents as
  `RUNNING`, `WAITING`, `DONE` or `ERROR` from per-profile rules and pushes
  changes to the orchestrator. `Ctrl+a n` jumps to the next agent, on any
  node, that is waiting for you.

Not implemented: the optional SSH-bootstrap mode (launching `swarmuxd` over
`ssh` with ephemeral pinned certificates), split-pane layouts, and
broadcasting input to several sessions.

## Security model

- All traffic is QUIC with TLS 1.3. Both sides must present an Ed25519
  certificate signed by the swarm CA; anything else fails the handshake.
- Node certificates are `serverAuth` only and orchestrator certificates are
  `clientAuth` only, so a stolen node key cannot be used to control other nodes.
- The orchestrator verifies the node id it dialled against the node's certificate.
- Only the orchestrator can open streams or send requests. Nodes only reply and emit events.
- Environment variables and stdin secrets given at spawn go to the process
  only. They are not written to the session record or the daemon log, and
  terminal echo is held off while a stdin secret is typed so it does not land
  in the output log.

## Try it

```sh
cargo build

# One CA per swarm, one certificate per node and per orchestrator.
target/debug/swarmux pki init
target/debug/swarmux pki issue-node node-a
target/debug/swarmux pki issue-client laptop

# On the node (copy node-a.pem, node-a.key and ca.pem there; never ca.key):
target/debug/swarmuxd --node-id node-a --listen 0.0.0.0:7422 \
    --cert pki/node-a.pem --key pki/node-a.key --ca pki/ca.pem \
    --data-dir ./node-a-data

# On your machine: watch the link, then restart the daemon to see it reconnect.
target/debug/swarmux ping --node node-a=127.0.0.1:7422 \
    --cert pki/laptop.pem --key pki/laptop.key --ca pki/ca.pem
```

### The interface

Copy `swarmux.example.toml` to `swarmux.toml`, list your nodes, and run
`swarmux`. Keys go to the focused session; `Ctrl+a` starts a command:

| Key | Action |
| --- | --- |
| `c` | start a session (pick node, then profile) |
| `n` | jump to the next agent waiting for you |
| `j` / `k`, `1`-`9` | move between sessions |
| `PgUp` / `PgDn` | scroll back and forward |
| `x` | kill the session (asks first) |
| `r` | respawn an ended session in place |
| `d` | dismiss an ended session |
| `Ctrl+a` | send a literal `Ctrl+a` |
| `q` | quit; sessions keep running |

State lives in `~/.local/state/swarmux` (or `orchestrator.state_dir`):

- `swarmux.db`: the session registry and layout.
- `audit.log`: one JSON line per spawn, respawn, kill, dismiss and line of
  input, with time, node and session id. Input given to an agent that was
  waiting is recorded as an `approval`. Input text is not recorded unless
  `audit_input = "full"`. If the log cannot be written, the action is refused.
- `swarmux.log`: diagnostics.

### Agent state detection

Rules live in the profile and run on the node against the agent's visible
screen, a few times a second:

1. a `running` pattern anywhere on screen means the agent is working;
2. otherwise a `waiting` pattern near the bottom means it needs you;
3. otherwise an `error` pattern near the bottom means it failed;
4. otherwise `idle_ms` without output means it is waiting.

Profiles named `claude`, `pi`, `aider`, `codex` or `gemini` get a built-in
rule set. Those presets are written from each tool's usual prompts and have
not been verified against the real agents; treat them as a starting point and
override them in `[profile.<name>.detect]`. See `swarmux.example.toml`.

### Containers

With `container = "<name>"` a profile runs through `docker exec -it` in a
container that is already running on the node; with `devcontainer = "<folder>"`
through `devcontainer exec --workspace-folder`. Pass `--docker-bin podman` to
`swarmuxd` to use another client.

Environment variables reach a Docker session by name (`-e NAME`), so their
values do not appear in the node's process list. The devcontainer CLI only
accepts `NAME=VALUE` arguments, so there they are visible to other users on
the node while the session runs.

`deploy/swarmuxd.service` is a systemd unit for running the daemon on a node.

## Tests

```sh
cargo test --workspace
```
