# CERRA · Telegram controller

[Pipeline guide](../README.md) · [Manage months](#manage-months) · [Command reference](#command-reference) · [Deployment](#deployment) · [Web monitor](../webvisualizer/README.md)

Use a private chat with the bot to inspect the live queue, check transfer progress and schedule monthly processing. The controller accepts commands and button presses only from the configured Telegram user in their own private chat.

**Start with `/start`.** The overview shows whether scheduling is active, which dates are waiting and how much output has been validated. Tap **Queue** for registered months or **Live details** for the current stage.

## Manage months

| Command | What it does |
| --- | --- |
| `/queue` | Group registered months by status. |
| `/calendar 2026` | Show coverage and unregistered months for a year. |
| `/add 2025` | Register missing months or restore months withdrawn with `/remove`. |
| `/remove 2025-03 2025-06` | Withdraw eligible runs from March through June, keeping files. |
| `/reprocess 2026-04` | Queue an existing completed or failed run again using the same block ID. |

Each change command accepts a month (`YYYY-MM`), a year (`YYYY`), or two inclusive endpoints. The maximum span is 50 years. Adding or rebuilding requires CDS coverage for the entire requested period and the preceding forecast day.

### Example · Rebuild a quarter

```text
/reprocess 2025-01 2025-03
```

1. **Review the preview.** Check the months that would change, skipped periods, existing NetCDF count and GRIB availability. Storage estimates are approximate. A file count only confirms presence.
2. **Confirm or cancel within five minutes.** The buttons are single use. The bot checks the selection again and rejects a stale change.
3. **Check `/queue`.** Confirming leaves scheduling unchanged. An active dispatcher can pick up eligible work on its next check. Use `/dispatch_start` if you want to resume a paused queue.

| Current state | Effect of a change |
| --- | --- |
| Untouched pending month | `/remove` deletes its queue row. |
| Waiting or failed run with history | `/remove` puts it on hold. `/add` restores it. |
| Queued or running Slurm job | Protected. No queue command cancels the job. |
| Completed month | Protected from removal. Use `/reprocess` for a replacement. |
| Partial or overlapping dates | Skipped to avoid competing runs for the same dates. |

A rebuild preserves processing history and records the previous archive digest. The worker verifies local GRIBs, retrieves missing inputs and retries after a bad input. It checks the new NetCDF and its checksum before replacing the previous archive. Queue commands leave source files and historical archive folders alone.

## Command reference

| Question | Commands |
| --- | --- |
| What is running? | `/start`, `/dashboard`, `/cerra`, `/status`, `/jobs` |
| How much is complete? | `/progress`, `/queue`, `/calendar YYYY` |
| Is the download moving? | `/transfers`, `/timeline`, `/bars`, `/bars PAGE` |
| Which files are involved? | `/downloads`, `/download NAME`, `/getfile NAME` |
| What GPU memory did Slurm record? | `/vram` shows JSON for up to five recent CERRA jobs in seven days. Values are per-step `gres/gpumem` peaks in Slurm units. An empty map means no measurement. |
| How much system RAM did jobs use? | `/ram` downloads the current `memory_report.json` after the first monitored job starts. |
| What failed or took longest? | `/errors`, `/stages`, `/report` |
| How much storage is in use? | `/growth`, `/footprint` |
| When will scheduling run? | `/dispatch_status`, `/dispatch_start`, `/dispatch_stop` |
| Is the bot responsive? | `/ping`, `/time`, `/config`, `/help` |

**Pausing submissions** leaves running jobs and in-flight dispatcher checks alone. The Telegram timer continues to run independently.

### Reading the numbers

- **Progress** counts completed days across registered runs. A transfer percentage measures bytes for one file.
- **Transfer speed** comes from partial file growth. Orange marks a file unchanged for over three minutes. The five-minute timeline excludes sampling gaps over 90 seconds.
- **Storage growth** uses up to 61 snapshots sampled about once a minute. Renames preserve file identity. Cleanup changes the net total. Short-lived files can fall between samples.
- **Processing time** includes recorded attempts. The current stage contributes live time only when Slurm confirms an active job.
- **File retrieval** accepts a validated NetCDF basename from a completed block. The bot checks size and checksum, rejects symlinks and caps uploads at 49 MB. Retrieve larger monthly files from the configured archive.

## Deployment

The controller runs a short polling pass on `front02`. Use one dedicated bot token and one consumer. Stop any previous poller and remove active webhooks before deployment.

### 1. Prepare the private environment

From the repository root, use Python 3.11 or newer.

```bash
python3 -m venv ~/venvs/cerra-telegram
~/venvs/cerra-telegram/bin/python -m pip install -r telegram_controller/requirements.txt
test -e telegram_controller/.env || install -m 600 telegram_controller/.env.example telegram_controller/.env
```

Set `TELEGRAM_BOT_TOKEN` and numeric `TELEGRAM_USER_ID` in `telegram_controller/.env`. The file must be private and owned by the account running the bot. The [dispatcher](dispatcher.py) strips Telegram credentials from command subprocesses.

The account needs HTTPS access to Telegram and the CDS catalogue, `squeue` on its path, and access to the [pipeline configuration](../config.json) and PostgreSQL. Read-only views need `SELECT`. Queue changes also require `INSERT`, `UPDATE` and `DELETE` on `blocks`, `INSERT` on `pipeline_events` and `USAGE` on the relevant sequences.

### 2. Verify a single pass

Send `/ping` in the authorized private chat and run the following command before starting the timer.

```bash
~/venvs/cerra-telegram/bin/python telegram_controller/dispatcher.py
```

The controller registers the menu on first use and after registry changes. Use `--register-commands` to refresh it explicitly. The [command registry](commands.py) defines menu descriptions and local handlers.

### 3. Install the user timer

Check the paths in the [service](cerra-telegram.service) and [timer](cerra-telegram.timer) first.

```bash
mkdir -p ~/.config/systemd/user
install -m 644 telegram_controller/cerra-telegram.{service,timer} ~/.config/systemd/user/
systemctl --user daemon-reload
systemctl --user enable --now cerra-telegram.timer
systemctl --user list-timers cerra-telegram.timer
```

The timer waits five seconds after each pass ends. For service diagnostics, run `journalctl --user -u cerra-telegram.service`. To stop polling and the current pass, run `systemctl --user stop cerra-telegram.timer cerra-telegram.service`.

## State and recovery

Keep the private `state/` directory between deployments. It contains the SQLite inbox, confirmation tokens, transfer history, process lock and logs. The bot advances its update offset only after committing received updates. Duplicate update IDs cannot execute twice.

If a command is interrupted, check `/queue` before resending it. A response interrupted during delivery is marked uncertain and is never automatically resent. The [inbox implementation](state.py) and [month operations](months.py) keep confirmation handling separate from the scheduler.

## Tests

```bash
~/venvs/cerra-telegram/bin/python -m unittest discover -s telegram_controller -v
```

The tests use a fake Telegram API. Set `CERRA_QUEUE_TEST_DSN` only for a disposable PostgreSQL instance with the CERRA tables in `public` and permission to create test schemas. Without it, the database integration cases are skipped.
