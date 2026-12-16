# swarmux

A distributed terminal multiplexer and control plane for orchestrating heterogeneous AI CLI agents (e.g., Claude Code, Aider, Codex, Pi agents) running across remote machines and devcontainers.

## Layout

| Crate | Role |
| --- | --- |
| `crates/swarmux-proto` | Wire messages, framing, Ed25519 PKI, mTLS QUIC endpoints |
| `crates/swarmuxd` | Node daemon, runs on each remote host |
| `crates/swarmux` | Orchestrator, runs on your machine |

## Status

Phases 1 to 3 of 4 are done.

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

Not implemented yet: container drivers, agent state detection (`WAITING`) and
the approval queue.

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
  input, with time, node and session id. Input text is not recorded unless
  `audit_input = "full"`. If the log cannot be written, the action is refused.
- `swarmux.log`: diagnostics.

`deploy/swarmuxd.service` is a systemd unit for running the daemon on a node.

## Tests

```sh
cargo test --workspace
```
