#!/bin/sh
# Record the README demo: two real node daemons on this machine, the real
# interface driven through tmux, and a scripted stand-in for the agents.
#
# Needs tmux and Python with Pillow. Run from anywhere: demo/record.sh
set -eu

cd "$(dirname "$0")/.."
repo=$PWD
cols=112 rows=30
work=$(mktemp -d)
bin=$repo/target/debug
t() { tmux -f /dev/null -S "$work/tmux.sock" "$@"; }

cleanup() {
    rm -f "$work/recording"
    t kill-server 2>/dev/null || true
    for pid in ${node_a:-} ${node_b:-}; do
        kill -CONT "$pid" 2>/dev/null || true
        kill "$pid" 2>/dev/null || true
    done
    rm -rf "$work"
}
trap cleanup EXIT INT TERM

cargo build --quiet

# A throwaway CA, two nodes and one orchestrator, all on loopback.
(
    cd "$work"
    "$bin/swarmux" pki init >/dev/null
    "$bin/swarmux" pki issue-node node-a >/dev/null
    "$bin/swarmux" pki issue-node node-b >/dev/null
    "$bin/swarmux" pki issue-client laptop >/dev/null
)
node() {
    "$bin/swarmuxd" --node-id "$1" --listen "127.0.0.1:$2" --data-dir "$work/$1" \
        --cert "$work/pki/$1.pem" --key "$work/pki/$1.key" --ca "$work/pki/ca.pem" \
        2>"$work/$1.log" &
}
node node-a 17431 && node_a=$!
node node-b 17432 && node_b=$!

cat >"$work/swarmux.toml" <<TOML
[orchestrator]
name = "laptop"
cert = "pki/laptop.pem"
key = "pki/laptop.key"
ca = "pki/ca.pem"
state_dir = "state"

[[node]]
name = "node-a"
addr = "127.0.0.1:17431"

[[node]]
name = "node-b"
addr = "127.0.0.1:17432"

[profile.agent]
command = ["$repo/demo/agent.sh"]

[profile.agent.detect]
waiting = ['\(y/n\) ?\$', '^> ?\$']
TOML

t new-session -d -s demo -x "$cols" -y "$rows" "$bin/swarmux --config $work/swarmux.toml"
t set-option -t demo status off
sleep 1.5

# Capture the screen a dozen times a second until told to stop.
mkdir "$work/frames"
touch "$work/recording"
while [ -e "$work/recording" ]; do
    t capture-pane -e -p -t demo >"$work/frames/$(date +%s%N).txt" 2>/dev/null || true
    sleep 0.07
done &
recorder=$!

key() { t send-keys -t demo "$@"; }
prefix() { key C-a; sleep 0.25; key "$@"; }
type_out() {
    for ch in $(printf '%s' "$1" | sed 's/./& /g; s/  / Space /g'); do
        key "$ch"
        sleep 0.07
    done
}

sleep 1
# An agent on each node.
prefix c; sleep 0.9; key Enter; sleep 1.6
prefix c; sleep 0.7; key Down; sleep 0.5; key Enter; sleep 1.2
# Both on screen.
prefix s; sleep 3.2
# Both now ask for permission: answer one, then jump to the other.
key y; sleep 0.4; key Enter; sleep 1.3
prefix n; sleep 1.1
key y; sleep 0.4; key Enter; sleep 1.5
# node-b drops off the network. Its agent keeps working.
kill -STOP "$node_b"
sleep 8.5
kill -CONT "$node_b"
sleep 5.5
# Tell both agents the same thing at once.
prefix b; sleep 1.1
type_out 'open a pull request'; sleep 0.4; key Enter; sleep 1.6
prefix b; sleep 1.8

rm -f "$work/recording"
wait "$recorder"
python3 "$repo/demo/render.py" "$work/frames" "$repo/demo/swarmux.gif" "$cols" "$rows"
