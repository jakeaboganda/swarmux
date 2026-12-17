# swarmux

A terminal multiplexer for AI command-line agents (Claude Code, Aider, Codex,
Gemini CLI, Pi) running on several machines at once. One interface on your
machine shows every agent on every node, tells you which ones are waiting for
you, and keeps working through network drops.

![Two agents on two nodes: approving, a node going offline and coming back, and broadcast input](demo/swarmux.gif)

The recording is the real interface talking to two real node daemons. The
agents in it are a scripted stand-in (`demo/agent.sh`), not an AI tool.

## What it does

- **Agents outlive your connection.** Each node runs `swarmuxd`, which owns
  the agents' terminals. Closing your laptop, quitting the interface or losing
  the network does not stop or signal them.
- **Nothing is lost on reconnect.** Output is numbered and kept on the node
  (10 MB per session in memory, plus a log on disk). When the link returns,
  the node replays what you missed, or sends a snapshot of the screen if that
  much has scrolled out of the buffer.
- **You can see what is stale.** Sessions on an unreachable node are dimmed,
  badged `OFFLINE - RECONNECTING`, and take no input.
- **Agents that need you are easy to find.** Each node classifies its agents
  as `RUNNING`, `WAITING`, `DONE` or `ERROR`. `Ctrl+a n` jumps to the next one
  that is waiting, on any node.
- **Split layouts and broadcast.** Show one, two or four sessions at a time,
  and type into several at once.
- **Containers.** An agent can run on the node itself, inside a running
  Docker container, or inside a devcontainer.
- **Restart-proof.** The session list lives in SQLite. After a crash or a
  quit, the next run reattaches to everything still running. Sessions lost to
  a node reboot are marked `TERMINATED_HOST_REBOOT` and can be restarted with
  `Ctrl+a r`.
- **An audit log** of every spawn, kill, line of input, approval and
  broadcast, with time, node and session.

## Quick start

Build both programs:

```sh
cargo build --release
```

`target/release/swarmux` runs on your machine. `target/release/swarmuxd` goes
on every node. The orchestrator talks to each node over UDP (QUIC), port 7422
by default, so that port must be reachable.

### Option 1: set nodes up over SSH

If you can `ssh` to a node and `swarmuxd` is installed there, this is all the
configuration needed:

```toml
# swarmux.toml
[orchestrator]
name = "laptop"

[[node]]
name = "build-box"
addr = "build-box.internal:7422"
ssh = "dev@build-box.internal"

[profile.claude]
command = ["claude"]
cwd = "/home/dev/project"
env_from = ["ANTHROPIC_API_KEY"]
```

```sh
swarmux
```

On every start, `swarmux` connects to each such node over SSH, makes sure a
daemon is running there, and then talks to it directly. `swarmux bootstrap`
does only the SSH step. A daemon that is already running, and its sessions,
are left alone.

A daemon started this way is not a system service: after the node reboots it
stays down until the next `swarmux` start or `swarmux bootstrap`.

### Option 2: provision certificates yourself

Use this for nodes that should run the daemon as a systemd service.

```sh
# One CA per swarm, one certificate per node and per orchestrator.
swarmux pki init
swarmux pki issue-node node-a
swarmux pki issue-client laptop

# On the node. Copy node-a.pem, node-a.key and ca.pem there; never ca.key.
swarmuxd --node-id node-a --listen 0.0.0.0:7422 \
    --cert node-a.pem --key node-a.key --ca ca.pem \
    --data-dir /var/lib/swarmuxd
```

`deploy/swarmuxd.service` is a systemd unit for this. Then list the node in
`swarmux.toml` without an `ssh` line, and point `[orchestrator]` at
`laptop.pem`, `laptop.key` and `ca.pem`. Both kinds of node can be mixed in
one file.

`swarmux ping --node node-a=host:7422 --cert ... --key ... --ca ...` checks a
link without opening the interface.

## The interface

Keys go to the focused session. `Ctrl+a` starts a command:

| Key | Action |
| --- | --- |
| `c` | start a session (pick a node, then a profile) |
| `n` | jump to the next agent waiting for you |
| `j` / `k`, `1`-`9` | move between sessions |
| `s` | cycle the layout: one session, two columns, two rows, a 2x2 grid |
| `m` | mark the session as a broadcast target |
| `b` | turn broadcast on or off |
| `PgUp` / `PgDn` | scroll back and forward |
| `x` | kill the session (asks first) |
| `r` | restart an ended session in place |
| `d` | dismiss an ended session |
| `Ctrl+a` | send a literal `Ctrl+a` |
| `?` | help |
| `q` | quit; sessions keep running |

**Layouts.** Every session is shown at the same size, so switching layout
resizes all of them.

**Broadcast.** While broadcast is on, each key goes to every marked session,
or to every running session if none is marked. The status line and each
target say so in red. Sessions on an unreachable node are skipped and the
keys are not held for them.

**Offline input.** By default, keys typed at an offline session are dropped.
With `offline_input = "queue"` they are held and sent when the session is
back.

## Configuration

`swarmux.example.toml` shows every setting. `swarmux --config <file>` picks
the file; the default is `swarmux.toml` in the current directory.

### Profiles

A profile says how to start one kind of agent:

```toml
[profile.aider]
command = ["aider"]
cwd = "/home/dev/project"       # on the node
env_from = ["OPENAI_API_KEY"]   # copied from your environment at spawn
```

Values named in `env_from` are read from the orchestrator's environment when
the session starts and are sent to the node for that process only. They are
not stored on either side.

### Telling when an agent is waiting

Rules run on the node against the agent's visible screen, about five times a
second. They are regular expressions, matched per line:

1. a `running` pattern anywhere on screen means the agent is working;
2. otherwise a `waiting` pattern near the bottom means it needs you;
3. otherwise an `error` pattern near the bottom means it failed;
4. otherwise `idle_ms` without output means it is waiting.

```toml
[profile.deploy-bot.detect]
waiting = ['Approve this plan\?', '^> $']
running = ['Applying step \d+']
error = ['(?i)fatal:']
idle_ms = 5000
```

Profiles named `claude`, `pi`, `aider`, `codex` or `gemini` get a built-in
rule set, and any profile can ask for one with `preset = "..."`. These presets
were written from each tool's usual prompts and have not been checked against
the real agents. Treat them as a starting point.

### Containers

```toml
[profile.aider-in-container]
command = ["aider"]
container = "project-dev"       # docker exec -it, in a running container
user = "vscode"

[profile.codex-devcontainer]
command = ["codex"]
devcontainer = "/home/dev/project"   # devcontainer exec --workspace-folder
```

Start `swarmuxd` with `--docker-bin podman` to use another client.

Environment variables reach a Docker session by name (`-e NAME`), so their
values do not appear in the node's process list. The devcontainer CLI only
accepts `NAME=VALUE` arguments, so there the values are visible to other
users on the node while the session runs.

## Security

- All traffic is QUIC with TLS 1.3. Both sides must present an Ed25519
  certificate signed by the swarm's CA; anything else fails the handshake.
- Node certificates can only act as servers and orchestrator certificates
  only as clients, so a stolen node key cannot be used to control other nodes.
- The orchestrator checks the node name it dialled against the node's
  certificate.
- Only the orchestrator can spawn, kill or send input. Nodes can only answer
  and report output, heartbeats and state changes.
- Environment variables and secrets given at spawn go to the process only.
  They are not written to the session record, the output log or the daemon
  log.
- With SSH setup, the orchestrator keeps its own CA in its state directory.
  A node receives its certificate and key inside the SSH session and trusts
  only that CA. The CA key never leaves your machine, and a running daemon
  refuses to be re-pointed at a different CA.
- Spawning, killing, dismissing and SSH setup are refused if the audit log
  cannot be written.

## Where things are kept

On your machine, in `~/.local/state/swarmux` (or `orchestrator.state_dir`),
readable only by you:

| File | Contents |
| --- | --- |
| `swarmux.db` | sessions, their order, focus and layout |
| `audit.log` | one JSON line per action |
| `swarmux.log` | diagnostics |
| `bootstrap/` | the CA used for nodes set up over SSH |

The audit log records the size of each line of input but not its text, since
typed input can include passwords. Set `audit_input = "full"` to record the
text too. Input given to an agent that was waiting is recorded as an
`approval`; input sent to several sessions as a `broadcast`, once per session.

On a node, in `--data-dir` (`/var/lib/swarmuxd`, or `~/.local/state/swarmuxd`
when set up over SSH): one directory per session with its record and output
log, plus the daemon's certificates and log when set up over SSH. Only one
daemon can use a data directory at a time.

## Known limits

- The built-in detection presets are unverified against the real agents.
- The devcontainer driver is tested against a stand-in for the `devcontainer`
  CLI, not the real one.
- The node's output log is not flushed to disk on every write, so the last
  moments before a power loss can be missing from it.
- A fully static (musl) build of `swarmuxd` is untested. It needs a musl C
  compiler for the TLS and SQLite dependencies.
- Unix only, and developed and tested on Linux alone.

## Development

| Crate | Role |
| --- | --- |
| `crates/swarmux-proto` | wire messages, framing, certificates, QUIC endpoints |
| `crates/swarmuxd` | the node daemon |
| `crates/swarmux` | the orchestrator and its interface |

```sh
cargo test --workspace
demo/record.sh        # re-record demo/swarmux.gif (needs tmux and Pillow)
```

The tests start real daemons on loopback and run real processes in
terminals. They do not need Docker, SSH or network access.
