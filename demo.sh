#!/bin/bash
set -u
REPO=$(cd "$(dirname "$0")" && pwd)
BIN=$REPO/linux_project/bin
RUN=$REPO/run_demo
PORT=${PORT:-51707}
S=eventhub

command -v tmux >/dev/null || { echo "Потрібен tmux: sudo dnf install tmux"; exit 1; }
if ss -ltn | grep -q ":$PORT "; then
    echo "Порт $PORT зайнятий. Спробуй: PORT=51717 bash demo.sh"
    exit 1
fi
make -C "$REPO/linux_project" || exit 1

tmux kill-session -t "$S" 2>/dev/null
rm -rf "$RUN"
mkdir -p "$RUN"

P0=$(tmux new-session -d -s "$S" -x "$(tput cols)" -y "$(tput lines)" -P -F '#{pane_id}' \
     "'$BIN/broker' --port $PORT --dir '$RUN'; exec bash")
tmux set-option -t "$S" mouse on
tmux set-option -t "$S" pane-border-status top
tmux set-option -t "$S" pane-border-format ' #{pane_title} '
tmux select-pane -t "$P0" -T "BROKER (сервер)"

for _ in $(seq 50); do
    ss -ltn | grep -q ":$PORT " && [ -f "$RUN/events.csv" ] && break
    sleep 0.1
done

add_pane() {
    local id
    id=$(tmux split-window -t "$S" -P -F '#{pane_id}' "$2; exec bash")
    tmux select-pane -t "$id" -T "$1"
    tmux select-layout -t "$S" tiled >/dev/null
}
add_pane "events.csv (пише archive)" "tail -n +1 -F '$RUN/events.csv'"
for id in A B C; do
    add_pane "КЛІЄНТ $id" "'$BIN/client' --port $PORT --id $id --dir '$RUN'"
done

if [ -n "${TMUX:-}" ]; then tmux switch-client -t "$S"; else tmux attach -t "$S"; fi
