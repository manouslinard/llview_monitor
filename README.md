# Job queue watcher

Run `python squeue_watch.py`, enter your OTP once, and leave the window open (minimised is fine). If a job starts running, you will get notified:

```
python squeue_watch.py
```

---

## What it does

`squeue_watch.py` opens **one ssh session** to JUPITER (you type the OTP once, the session stays open). Every 3 minutes:

1. The server runs `squeue -u $USER` and sends the text back.
2. The script saves it as `table.csv`, replacing the previous one.
3. If any job's **ST** is not `PD` (pending), it emails you, once per job.
4. If the ssh connection is lost, it sends one "connection lost" email and asks for the OTP again in its window.

The CSV has the same columns as `squeue -u $USER`:
`JOBID, PARTITION, NAME, USER, ST, TIME, NODES, NODELIST(REASON)`
An empty value is written as `NaN`.

---

## One-time setup

**1. Install:** Python 3.9+ and `ssh` (built into Windows 10/11; check with `ssh -V`). No pip packages needed.

**2. Fill in `.env`** (same folder as the script):

```
SSH_TARGET=<username>@<jupiter login host>
SSH_OPTIONS=
SMTP_HOST=smtp.gmail.com
SMTP_PORT=587
SMTP_USER=you@gmail.com
SMTP_PASSWORD=xxxx xxxx xxxx xxxx
EMAIL_TO=
```

- `SSH_TARGET` is what you normally type after `ssh` (or your alias from `~/.ssh/config`).
- `SSH_OPTIONS` only if you normally pass extra flags, e.g. `-i C:\Users\you\.ssh\id_ed25519`.
- `SMTP_PASSWORD` is a Gmail **App Password**. Enable 2-Step Verification first, then create one at <https://myaccount.google.com/apppasswords> (see [Google's guide](https://support.google.com/accounts/answer/185833)). A [youtube tutorial](https://www.youtube.com/watch?v=hi4PwMoUw2s) on Gmail SMTP setup may also help, but it may be out of date.
- `EMAIL_TO` empty = send to `SMTP_USER`. 

---

## Example output:

```
[2026-12-05 10:25:00] connected. watching the queue (Ctrl+C to stop).
[2026-12-05 10:25:00] all jobids are PD (1 job). not sending email.
[2026-12-05 10:28:00] jobid 3172238 ST=R (not PD) -> sending email
[2026-12-05 10:28:00] email sent for jobid(s): 3172238
[2026-12-05 10:31:00] jobid 3172238 ST=R -> already emailed earlier. not sending again.
```

### Other commands

| What | Command |
|---|---|
| Check every 1 minute | `python squeue_watch.py --every 1` |
| No emails, only print + CSV | `python squeue_watch.py --no-email` |
| Different output file name | `python squeue_watch.py -o myfile.csv` |
| Send a test email | `python squeue_watch.py --test-email` |

