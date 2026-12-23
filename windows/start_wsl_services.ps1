# start_wsl_services.ps1
# Run by Task Scheduler at logon. Starts WSL (hidden) and the elt-lab services:
# Airflow (daily 7 AM pipeline) and the CYD Pulse relay, each in its own tmux session.
# "sleep infinity" keeps this WSL client open, which keeps the distro running.
# Change "Ubuntu" if `wsl -l -v` shows a different distro name.

& wsl.exe -d Ubuntu-26.04 --exec bash -lc "~/projects/elt-lab/start_services.sh; exec sleep infinity"
