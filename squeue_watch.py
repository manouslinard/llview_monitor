#!/usr/bin/env python3
"""
squeue_watch.py - watch your Slurm jobs on JUPITER over ONE ssh session, no screenshots.

How it works
    The script starts `ssh` itself. You type your OTP once in this window. On the server a small
    loop runs `squeue` every few minutes and prints the result; the script reads that text,
    writes it to a CSV and emails you when a job's ST is not PD (once per job).
    The ssh session stays open, so no new OTP is needed while it runs.

Usage
    python squeue_watch.py                 # every 3 minutes (default)
    python squeue_watch.py --every 1
    python squeue_watch.py --no-email      # just print + CSV
    python squeue_watch.py --test-email

Needs only Python 3.9+ and the `ssh` command (built into Windows 10/11). No pip packages.
Settings (ssh target + email) are read from .env next to this script.
"""
import argparse
import csv
import json
import os
import re
import shlex
import smtplib
import ssl
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

HERE = Path(__file__).resolve().parent
ENV_FILE = HERE / ".env"
NOTIFIED_FILE = HERE / "notified_jobs.json"

# squeue fields: (CSV column name, squeue format code)
FIELDS = [                        # same columns as plain `squeue -u $USER`
    ("JOBID", "%i"),
    ("PARTITION", "%P"),
    ("NAME", "%j"),
    ("USER", "%u"),
    ("ST", "%t"),                 # short state: PD = pending, R = running, CG = completing ...
    ("TIME", "%M"),
    ("NODES", "%D"),
    ("NODELIST(REASON)", "%R"),
]
PENDING = "PD"
SEP = "\x1f"  # field separator that can't appear in job names
START, END = "@@SQW_START", "@@SQW_END"


def log(msg):
    print(f"[{datetime.now():%Y-%m-%d %H:%M:%S}] {msg}", flush=True)


# --------------------------------------------------------------------------- #
# .env + email
# --------------------------------------------------------------------------- #
def load_env():
    if not ENV_FILE.exists():
        return
    for line in ENV_FILE.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        v = v.strip()
        if v[:1] in ("'", '"'):
            v = v[1:].split(v[0])[0]
        else:
            v = re.sub(r"\s+#.*$", "", v).strip()
        os.environ.setdefault(k.strip(), v)


def send_email(subject, body):
    env = os.environ.get
    user = (env("SMTP_USER") or "").strip()
    pw = (env("SMTP_PASSWORD") or "").replace(" ", "")
    to = (env("EMAIL_TO") or "").strip() or user
    if not user or not pw:
        raise RuntimeError(f"Fill in SMTP_USER and SMTP_PASSWORD in {ENV_FILE}")
    from email.message import EmailMessage
    msg = EmailMessage()
    msg["From"], msg["To"], msg["Subject"] = user, to, subject
    msg.set_content(body)
    host = env("SMTP_HOST") or "smtp.gmail.com"
    port = int(env("SMTP_PORT") or "587")
    ctx = ssl.create_default_context()
    if port == 465:
        smtp = smtplib.SMTP_SSL(host, port, context=ctx, timeout=30)
    else:
        smtp = smtplib.SMTP(host, port, timeout=30)
        smtp.starttls(context=ctx)
    with smtp:
        smtp.login(user, pw)
        smtp.send_message(msg)


def load_notified():
    try:
        return json.loads(NOTIFIED_FILE.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}


# --------------------------------------------------------------------------- #
# Checking the jobs
# --------------------------------------------------------------------------- #
class Watcher:
    def __init__(self, email_on, csv_path):
        self.email_on = email_on
        self.csv_path = csv_path
        self.last_pending = set()   # jobs that were PENDING in the previous poll

    def handle(self, stamp, jobs):
        """jobs: list of dicts (one per squeue row)."""
        self.write_csv(jobs)
        log(f"{len(jobs)} job(s) in queue")
        notified = load_notified()
        new = []  # (jobid, description, row)

        for j in jobs:
            jid, state = j["JOBID"], j["ST"].upper()
            if state == PENDING:
                continue
            if jid in notified:
                log(f"jobid {jid} ST={state} -> already emailed earlier. not sending again.")
            else:
                log(f"jobid {jid} ST={state} (not PD) -> sending email")
                new.append((jid, state, j))

        # a pending job that vanished between two polls (started+finished fast, or cancelled)
        current = {j["JOBID"] for j in jobs}
        for jid in sorted(self.last_pending - current):
            if jid not in notified:
                log(f"jobid {jid} was pending and is no longer in the queue")
                new.append((jid, "LEFT THE QUEUE (finished or cancelled; check `sacct -j %s`)" % jid, None))
        self.last_pending = {j["JOBID"] for j in jobs if j["ST"].upper() == PENDING}

        if not new:
            if jobs and all(j["ST"].upper() == PENDING for j in jobs):
                log(f"all jobids are PD ({len(jobs)} job{'s' if len(jobs) != 1 else ''}). not sending email.")
            elif not jobs:
                log("no jobs in the queue. not sending email.")
            else:
                log("nothing new. not sending email.")
            return

        if not self.email_on:
            log("email disabled (--no-email).")
            return

        lines = [f"Job state change detected at {stamp}:", ""]
        for jid, state, row in new:
            lines.append(f"jobid {jid}: {state}")
            if row:
                lines.append("   " + ", ".join(f"{k}={v}" for k, v in row.items()))
        subject = "Job update: " + ", ".join(f"{jid} {st.split(' (')[0]}" for jid, st, _ in new)
        try:
            send_email(subject, "\n".join(lines))
        except Exception as e:
            log(f"EMAIL FAILED ({e}). will retry next poll.")
            # keep vanished jobs so they are retried
            self.last_pending |= {jid for jid, _, row in new if row is None}
            return
        for jid, state, _ in new:
            notified[jid] = {"state": state, "emailed_at": stamp}
        NOTIFIED_FILE.write_text(json.dumps(notified, indent=2), encoding="utf-8")
        log(f"email sent for jobid(s): {', '.join(j for j, _, _ in new)}")

    def write_csv(self, jobs):
        cols = [c for c, _ in FIELDS]
        try:
            with open(self.csv_path, "w", newline="", encoding="utf-8-sig") as f:
                w = csv.writer(f)
                w.writerow(cols)
                for j in jobs:
                    w.writerow([j[c] or "NaN" for c in cols])
        except PermissionError:
            log(f"could not write {self.csv_path} (open in Excel?). skipping CSV this time.")


# --------------------------------------------------------------------------- #
# ssh session
# --------------------------------------------------------------------------- #
def remote_loop(seconds):
    fmt = SEP.join(code for _, code in FIELDS)
    # $'\x1f' is bash syntax for the separator character
    fmt_bash = "$'" + fmt.replace(SEP, "\\x1f") + "'"
    return (
        "while true; do "
        f"echo {START} $(date +%F_%T); "
        f"squeue -u $USER -h -o {fmt_bash}; "
        f"echo {END} $?; "
        f"sleep {int(seconds)}; "
        "done"
    )


def build_cmd(target, seconds):
    extra = shlex.split(os.environ.get("SSH_OPTIONS", ""))
    return ["ssh",
            "-o", "ServerAliveInterval=60",
            "-o", "ServerAliveCountMax=5",
            *extra, target, "bash", "-c", shlex.quote(remote_loop(seconds))]


def parse_block(lines):
    jobs = []
    for line in lines:
        parts = line.split(SEP)
        if len(parts) != len(FIELDS):
            continue
        jobs.append({c: p.strip() for (c, _), p in zip(FIELDS, parts)})
    return jobs


def run_session(cmd, watcher):
    """Run one ssh session until it ends. Returns True if at least one poll succeeded."""
    got_data = False
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, text=True, encoding="utf-8",
                            errors="replace", bufsize=1)  # stdin + stderr stay on this console (OTP prompt)
    block, stamp = None, None
    try:
        for raw in proc.stdout:
            line = raw.rstrip("\r\n")
            if line.startswith(START):
                block, stamp = [], datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                if not got_data:
                    log("connected. watching the queue (Ctrl+C to stop).")
            elif line.startswith(END) and block is not None:
                rc = line[len(END):].strip()
                if rc not in ("", "0"):
                    log(f"squeue failed on the server (exit code {rc}). skipping this poll.")
                else:
                    watcher.handle(stamp, parse_block(block))
                    got_data = True
                block = None
            elif block is not None:
                block.append(line)
    finally:
        if proc.poll() is None:
            proc.terminate()
        proc.wait()
    return got_data


def main():
    ap = argparse.ArgumentParser(description="Watch Slurm jobs over one ssh session; email when not pending")
    ap.add_argument("--every", type=float, default=3, help="minutes between checks (default 3)")
    ap.add_argument("--target", help="ssh target, e.g. linardakis1@host (default: SSH_TARGET in .env)")
    ap.add_argument("-o", "--output", default=str(HERE / "table.csv"), help="CSV file (replaced every poll)")
    ap.add_argument("--no-email", action="store_true", help="don't send emails, just print + CSV")
    ap.add_argument("--test-email", action="store_true", help="send a test email and exit")
    args = ap.parse_args()

    load_env()
    if args.test_email:
        send_email("squeue_watch test", "If you can read this, email alerts work.")
        print("Test email sent.")
        return

    target = args.target or os.environ.get("SSH_TARGET", "").strip()
    if not target:
        sys.exit(f"Set SSH_TARGET in {ENV_FILE} (e.g. SSH_TARGET=linardakis1@<jupiter login host>)")
    seconds = max(10, args.every * 60)
    watcher = Watcher(not args.no_email, Path(args.output))
    cmd = build_cmd(target, seconds)

    log(f"connecting to {target} ... enter your OTP / passphrase below if asked.")
    lost_mail_sent = False
    try:
        while True:
            ok = run_session(cmd, watcher)
            if ok:
                lost_mail_sent = False
            log("ssh session ended (connection lost or login failed).")
            if ok and not lost_mail_sent and not args.no_email:
                try:
                    send_email("squeue_watch: connection lost",
                               f"The ssh session to {target} ended at {datetime.now():%Y-%m-%d %H:%M}.\n"
                               "Monitoring is paused until you log in again (OTP) in the script's window.")
                    lost_mail_sent = True
                    log("sent a 'connection lost' email.")
                except Exception as e:
                    log(f"could not send 'connection lost' email ({e}).")
            log("reconnecting in 30 s (you'll need to enter the OTP again). Ctrl+C to quit.")
            time.sleep(30)
    except KeyboardInterrupt:
        print("\nStopped.")


if __name__ == "__main__":
    main()
