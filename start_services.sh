#!/usr/bin/env bash
# Start elt-lab background services in tmux, skipping any already running.
# Called at logon by start_wsl_services.ps1 (Windows Task Scheduler).
mkdir -p ~/projects/elt-lab/logs
if ! tmux has-session -t airflow 2>/dev/null; then
  tmux new -d -s airflow 'source ~/airflow-venv/bin/activate && airflow standalone; bash'
fi
if ! tmux has-session -t pulse 2>/dev/null; then
  tmux new -d -s pulse 'cd ~/projects/elt-lab/cyd && source ../.venv/bin/activate && python pulse_relay_nyc.py; bash'
fi
echo "$(date): services checked" >> ~/projects/elt-lab/logs/startup.log
