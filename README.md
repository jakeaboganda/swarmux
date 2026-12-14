# swarmux

A distributed terminal multiplexer and control plane for orchestrating heterogeneous AI CLI agents (e.g., Claude Code, Aider, Codex, Pi agents) running across remote machines and devcontainers.

## Layout

| Crate | Role |
| --- | --- |
| `crates/swarmux-proto` | Wire messages, framing, Ed25519 PKI, mTLS QUIC endpoints |
| `crates/swarmuxd` | Node daemon, runs on each remote host |
| `crates/swarmux` | Orchestrator, runs on your machine |

## Status

Phase 1 of 4 is done: protocol and secure transport. Nodes accept connections,
authenticate orchestrators, heartbeat and answer pings. Sessions (PTYs), the
TUI, and agent profiles are not implemented yet.

## Security model

- All traffic is QUIC with TLS 1.3. Both sides must present an Ed25519
  certificate signed by the swarm CA; anything else fails the handshake.
- Node certificates are `serverAuth` only and orchestrator certificates are
  `clientAuth` only, so a stolen node key cannot be used to control other nodes.
- The orchestrator verifies the node id it dialled against the node's certificate.
- Only the orchestrator can open streams or send requests. Nodes only reply and emit events.

## Try it

```sh
cargo build

# One CA per swarm, one certificate per node and per orchestrator.
target/debug/swarmux pki init
target/debug/swarmux pki issue-node node-a
target/debug/swarmux pki issue-client laptop

# On the node (copy node-a.pem, node-a.key and ca.pem there; never ca.key):
target/debug/swarmuxd --node-id node-a --listen 0.0.0.0:7422 \
    --cert pki/node-a.pem --key pki/node-a.key --ca pki/ca.pem

# On your machine: watch the link, then restart the daemon to see it reconnect.
target/debug/swarmux ping --node node-a=127.0.0.1:7422 \
    --cert pki/laptop.pem --key pki/laptop.key --ca pki/ca.pem
```

## Tests

```sh
cargo test --workspace
```
