#!/bin/bash

SESSION="kafka-demo"
DIR="$HOME/sharedvolume/code/kafka-java-demo/src/test/resources"

if ! tmux has-session -t "$SESSION" 2>/dev/null; then
  # Maak eerst een 2x2 grid: 0.0 (LB), 0.1 (RB), 0.2 (LO), 0.3 (RO)
  tmux new-session -d -s "$SESSION" -n "Kafka" -c "$DIR" "./start-kafka.sh; exec bash --norc"
  tmux split-window -h -t "$SESSION:0.0" -c "$DIR" "./start-registerapp.sh; exec bash --norc"
  tmux split-window -v -t "$SESSION:0.0" -c "$DIR" "./start-producer.sh; exec bash --norc"
  tmux split-window -v -t "$SESSION:0.1" -c "$DIR" "./trigger-event.sh; exec bash --norc"

  # Forceer een gelijkmatig 2x2 raster
  tmux select-layout -t "$SESSION:0" tiled

  tmux set-option -t "$SESSION" mouse on
  tmux set-option -t "$SESSION" status off
  tmux set-option -t "$SESSION" pane-border-style "fg=#313244"
  tmux set-option -t "$SESSION" pane-active-border-style "fg=#89b4fa"
fi

gnome-terminal --maximize --title="Kafka Demo Dashboard" -- tmux attach-session -t "$SESSION"
