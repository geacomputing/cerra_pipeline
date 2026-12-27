# CERRA Telegram controller

Run a single Python process periodically on the front node. Each invocation fetches one batch of Telegram updates, records them in a private SQLite inbox, processes a bounded batch of commands, replies, and exits. CERRA itself, including its dispatcher timer and PostgreSQL schema, needs no changes.

## Deployment

1. Create a **dedicated** Telegram bot with BotFather. Use a token that has no other poller, webhook, or deployment. The controller checks for an active webhook on command-menu setup and reports Telegram conflicts. It cannot verify that a token is unused on other hosts. If migrating an existing token, stop the old consumer before starting this one.
2. On the front node, use Python 3.11 or newer. From the repository root:

   ```bash
   python3 -m venv ~/venvs/cerra-telegram
   ~/venvs/cerra-telegram/bin/python -m pip install -r telegram_controller/requirements.txt
   install -m 600 telegram_controller/.env.example telegram_controller/.env
   ```

   Edit `telegram_controller/.env` and set `TELEGRAM_BOT_TOKEN` and `TELEGRAM_USER_ID` (the numeric Telegram user ID, not the handle). The dispatcher requires a private regular file owned by the account running it. It reads only those keys and passes neither credential to command subprocesses. Keep the existing CERRA PostgreSQL settings and `.pgpass` available, or supply libpq connection overrides in the systemd user service environment. Read-only views need SELECT. Confirming queue changes also requires INSERT, UPDATE and DELETE on blocks, INSERT on pipeline_events and USAGE on their ID sequences.

3. Open the bot in a private chat, send `/ping`, and run a single manual pass:

   ```bash
   ~/venvs/cerra-telegram/bin/python telegram_controller/dispatcher.py
   ```

   This registers the native command menu on first use and after registry metadata changes. Use `--register-commands` to refresh it explicitly.
4. Install the [user service](cerra-telegram.service) and [timer](cerra-telegram.timer) on `front02`. Adjust the checkout and Python paths in the service if your layout differs. The front node must have HTTPS access to `api.telegram.org`, and `squeue` must be on the service's `PATH`.

   ```bash
   mkdir -p ~/.config/systemd/user
   install -m 644 telegram_controller/cerra-telegram.service telegram_controller/cerra-telegram.timer ~/.config/systemd/user/
   systemctl --user daemon-reload
   systemctl --user enable --now cerra-telegram.timer
   systemctl --user list-timers cerra-telegram.timer
   ```

   The timer starts the first pass after one second and waits five seconds after each pass exits before starting another. Longer commands naturally extend the interval. Use `journalctl --user -u cerra-telegram.service` for service diagnostics. To stop the timer and any in-flight pass, run `systemctl --user stop cerra-telegram.timer cerra-telegram.service`. Disable the timer as well if you want it to stay off after your user manager restarts. The timer requires an active user systemd manager.

## Commands and data

Use /start for scheduling and queued dates, /status for live details, /transfers for speed, and /errors for recent failures. /dispatch_stop pauses new submissions without cancelling a running job.

`COMMANDS` in [commands.py](commands.py) defines each command's description, accepted arguments, handler, executor, and timeout. `/help` and the Telegram menu use that registry. `/dashboard` uses inline callbacks for the summary, downloads, progress, errors, jobs, storage, PDF report, and refresh. `/status` adds front-node load, free space and the latest event for each highlighted block. Both views group untouched pending blocks and show processing time across retries. The current step counts only when the matching Slurm job is active. Tap Refresh for a fresh snapshot. `/progress` computes the share of registered days that are complete. `/download NAME` accepts a download ID, product key, or GRIB basename. `/downloads` lists the IDs.

### Monitoring

- `/timeline` charts combined GRIB download speed over the five minutes ending at the latest logged sample. Each bar shows an interval average relative to the peak. The average weights intervals by time within the window. Gaps over 90 seconds are excluded and marked.

- `/bars` shows every registered download, eight per page, with unfinished downloads first. Use the navigation buttons or `/bars PAGE`. Partial file sizes come from disk and expected sizes from their transfer metadata.
- `/status` separates jobs with dividers and shows the same size, percentage, speed, ETA and last-write age as `/transfers` for matching active downloads. It checks the configured output folder for nonempty final archives matching registered block dates. It shows the percentage of expected archives present, their combined size, and usage of the entire output filesystem. Final compressed byte totals are unknown in advance.

- `/growth` shows recent disk totals, download and write rates, net change and a one-hour projection when growth is positive. The projection assumes the recent net rate continues.
- `/transfers` shows partial GRIB files, progress, time since the last write and estimated time remaining at the recent average rate. Orange marks a file unchanged for over three minutes.
- `/stages` lists the ten longest average stage times by outcome.

The controller samples about once per minute and keeps 61 snapshots in private `state/growth.json`. Rates use elapsed time between samples. Download measures GRIB growth. Writes include GRIB plus staged and published NetCDF growth. These are logical file sizes, so short-lived files and overwrites can be missed. Renames on the same filesystem preserve file identity. Cleanup affects net change. The sampler runs independently of the old speed-watch log.

Commands run locally and read PostgreSQL in read-only transactions. `/jobs` uses a fixed `squeue` query, and `/footprint` measures configured CERRA folders. `/config` uses a list of permitted settings and omits the database, environment, and path configuration. The PDF report contains current block and stage statistics. A future executor may extend the registry with Slurm resource settings. The current controller only runs local handlers.

`/dispatch_status` shows whether the timer is active, whether the dispatcher is running a check, and the next scheduled check and last result when available. `/dispatch_start` and `/dispatch_stop` start or stop the CERRA user timer, `cerra-dispatch.timer`. These commands accept no arguments. Starting or stopping the timer leaves block holds, in-flight checks, and Slurm jobs untouched. The Telegram bot and any independent validation supervisor continue running.

`/getfile NAME` accepts only the basename of a validated NetCDF registered to a completed block in the configured archive. It checks size and checksum and rejects symlinks. Uploads are capped at 49 MB for the standard Telegram Bot API. Typical monthly CERRA archives exceed that limit. Retrieve larger files from the existing CERRA storage. The controller does not publish or split them.

## State and recovery

The controller creates a private, ignored `state/` directory with a process lock, `inbox.sqlite3`, rotating logs, and temporary report workspaces. The SQLite inbox records update ID, authorized or rejected user ID, command and arguments (only for authorized requests), reception and execution times, execution and response statuses, and errors. The next `getUpdates` offset is calculated only from committed updates. A duplicate update ID does not execute twice. Keep the same inbox across service invocations and use only one consumer for the token.

A stopped execution is marked interrupted and the user is told to resend the command. A response interrupted after delivery began is marked uncertain and is not automatically sent again. This is not an exactly-once delivery guarantee. Telegram retains pending updates for a limited time and may discard stale callback acknowledgments.

Run the focused tests from the repository root:

```bash
~/venvs/cerra-telegram/bin/python -m unittest discover -s telegram_controller -v
```


## Manage months

Use /queue to group registered periods by status or /calendar 2026 for a single year.
Supply an inclusive month, year or range to a change command.

| Example | Effect after confirmation |
| --- | --- |
| `/add 2025` | Register missing months or restore months withdrawn with /remove. |
| `/remove 2025-03 2025-06` | Delete untouched pending rows. Withdraw attempted waiting or failed runs using a hold, keeping their files and history. |
| `/reprocess 2026-04` | Queue an existing completed or failed run again with the same block ID. |

All three commands accept YYYY, YYYY-MM or two endpoints. The preview lists skipped periods. Confirm or cancel within five minutes from the authorized private chat. Each button is single use. A stale selection needs a new preview. Changes do not start or stop scheduling. When scheduling is active, the next dispatcher check can pick up confirmed work.

Add and reprocess check CDS calendar coverage, including the preceding day needed for midnight. A file count in the preview indicates presence only. The worker checks GRIB contents, fetches missing data and retries after a bad input. It validates the replacement and checks its checksum before publishing. The prior output digest is recorded in pipeline_events. Queue commands never delete source or output files, touch historical archive folders, or cancel active Slurm jobs.

For database tests set CERRA_QUEUE_TEST_DSN to an isolated PostgreSQL database with the CERRA tables in public and permission to create temporary test schemas. Run `python -m unittest discover` in this directory. The bot tests use a fake Telegram API.
