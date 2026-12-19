#!/usr/bin/env python3
"""Update the Daymark holdings file (encrypted) and push it.

Run on your PC, from the repo folder C:/Users/joey1/finviz_screener
(or give the full path to this script - it works from any directory):

    python tools/update_holdings.py            # interactive: paste positions, set passphrase
    python tools/update_holdings.py --file positions.json
    python tools/update_holdings.py --decrypt  # verify the current blob with your passphrase
    python tools/update_holdings.py --no-push  # write files but don't git push

Positions (interactive, one per line, blank line to finish):

    VTI 12 @ 220.50
    QQQ 5 @ 410
    BRK.B 2          <- cost optional; shows as P&L "--"

Encryption: PBKDF2-SHA256 (310,000 iterations) + AES-256-GCM. The plaintext
never touches disk or the repo; only holdings.enc.json (ciphertext) is pushed.
The passphrase is never stored anywhere - if you lose it, re-run this tool
with a new passphrase (holdings are re-encrypted from scratch).

Symbols outside the FinSight universe (S&P 500 + curated ETFs) are added to
watchlist.txt automatically so the build can fetch their live prices.
"""
import argparse
import base64
import getpass
import hashlib
import json
import os
import re
import subprocess
import sys

try:
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM
except ImportError:
    sys.exit("The 'cryptography' package is required:  pip install cryptography")

BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))  # repo root
ITER = 310_000
MIN_PASS = 8

LINE_RE = re.compile(
    r"^([A-Za-z][A-Za-z0-9.\-^]*)\s+([0-9]*\.?[0-9]+)(?:\s*@\s*([0-9]*\.?[0-9]+))?$"
)


def die(msg):
    print("ERROR: " + msg)
    sys.exit(1)


def parse_line(line):
    m = LINE_RE.match(line.strip())
    if not m:
        return None
    sym = m.group(1).upper()
    shares = float(m.group(2))
    cost = float(m.group(3)) if m.group(3) else None
    return {"sym": sym, "shares": shares, "cost": cost}


def parse_positions(text):
    positions = []
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        p = parse_line(line)
        if p is None:
            die(f"cannot parse position line: {raw!r}\n"
                f"  expected e.g.  VTI 12 @ 220.50   (cost optional)")
        if p["shares"] <= 0:
            die(f"shares must be positive for {p['sym']}")
        if p["cost"] is not None and p["cost"] <= 0:
            die(f"cost must be positive for {p['sym']}")
        positions.append(p)
    if not positions:
        die("no positions entered")
    seen = {}
    for p in positions:
        if p["sym"] in seen:
            die(f"duplicate symbol {p['sym']} - merge the two lines into one")
        seen[p["sym"]] = True
    positions.sort(key=lambda p: str(p["sym"]))
    return positions


def read_positions_file(path):
    try:
        with open(path, encoding="utf-8") as f:
            obj = json.load(f)
    except (OSError, ValueError) as e:
        die(f"cannot read {path}: {e}")
    items = obj.get("positions") if isinstance(obj, dict) else obj
    if not isinstance(items, list):
        die("JSON must be a list of positions or {\"positions\": [...]}")
    positions = []
    for it in items:
        if not isinstance(it, dict) or "sym" not in it or "shares" not in it:
            die(f"bad position entry: {it!r}")
        sym = str(it["sym"]).upper()
        shares = float(it["shares"])
        cost = it.get("cost")
        cost = float(cost) if cost is not None else None
        if shares <= 0:
            die(f"shares must be positive for {sym}")
        positions.append({"sym": sym, "shares": shares, "cost": cost})
    positions.sort(key=lambda p: str(p["sym"]))
    return positions, float((obj.get("cash") or 0)) if isinstance(obj, dict) else 0.0


def interactive_positions():
    print("Enter positions, one per line:  SYM shares @ cost   (cost optional)")
    print("Blank line when done.\n")
    lines = []
    while True:
        try:
            line = input("> ")
        except EOFError:
            break
        if not line.strip():
            break
        lines.append(line)
    return "\n".join(lines)


def ask_passphrase(confirm=True):
    pw = getpass.getpass("New passphrase (min %d chars, input hidden): " % MIN_PASS)
    if len(pw) < MIN_PASS:
        die(f"passphrase too short (min {MIN_PASS} characters)")
    if confirm:
        pw2 = getpass.getpass("Repeat passphrase: ")
        if pw != pw2:
            die("passphrases do not match")
    return pw.encode("utf-8")


def encrypt(positions, cash, pw):
    salt = os.urandom(16)
    iv = os.urandom(12)
    key = hashlib.pbkdf2_hmac("sha256", pw, salt, ITER, dklen=32)
    plaintext = json.dumps({"positions": positions, "cash": cash},
                           separators=(",", ":")).encode("utf-8")
    ct = AESGCM(key).encrypt(iv, plaintext, None)
    b64 = lambda b: base64.b64encode(b).decode("ascii")  # noqa: E731
    return {"v": 1, "kdf": "PBKDF2-SHA256", "iter": ITER,
            "salt": b64(salt), "iv": b64(iv), "ct": b64(ct)}


def decrypt_blob(blob, pw):
    b64d = base64.b64decode
    key = hashlib.pbkdf2_hmac("sha256", pw, b64d(blob["salt"]),
                              int(blob.get("iter", ITER)), dklen=32)
    pt = AESGCM(key).decrypt(b64d(blob["iv"]), b64d(blob["ct"]), None)
    return json.loads(pt.decode("utf-8"))


def universe_symbols():
    syms = set()
    for fname in ("constituents.csv", "etfs.csv"):
        path = os.path.join(BASE, fname)
        if not os.path.exists(path):
            continue
        with open(path, encoding="utf-8") as f:
            header = f.readline()
            cols = [c.strip().lower() for c in header.split(",")]
            idx = 0 if "symbol" not in cols else cols.index("symbol")
            for line in f:
                parts = line.split(",")
                if len(parts) > idx and parts[idx].strip():
                    syms.add(parts[idx].strip().upper())
    return syms


def sync_watchlist(symbols):
    """Add held symbols not covered by the FinSight universe to watchlist.txt."""
    wl_path = os.path.join(BASE, "watchlist.txt")
    existing = []
    if os.path.exists(wl_path):
        with open(wl_path, encoding="utf-8") as f:
            for line in f:
                s = line.split("#", 1)[0].strip().upper()
                if s and s not in existing:
                    existing.append(s)
    uni = universe_symbols()
    if not uni:
        print("NOTE: constituents.csv/etfs.csv not found - watchlist not synced "
              "(out-of-universe symbols may show 'quote unavailable').")
        return []
    added = [s for s in symbols if s not in uni and s not in existing]
    final = existing + added
    with open(wl_path, "w", encoding="utf-8") as f:
        f.write("# Symbols to fetch live quotes for (held positions outside the\n"
                "# FinSight universe). Managed by tools/update_holdings.py.\n")
        for s in final:
            f.write(s + "\n")
    return added


def git_step(*args):
    try:
        r = subprocess.run(["git", *args], cwd=BASE, capture_output=True, text=True)
        return r.returncode, (r.stdout + r.stderr).strip()
    except OSError as e:
        return 1, str(e)


def dispatch_deploy():
    """Best-effort: kick the Pages deploy workflow so the update goes live
    immediately instead of waiting for the next scheduled run (weekdays
    during market hours only)."""
    import shutil
    gh = shutil.which("gh")
    if not gh:
        print("NOTE: gh CLI not found on PATH - the next scheduled run")
        print("      (weekdays 9:30-16:00 ET, every 15 min) will pick this up.")
        return False
    try:
        r = subprocess.run([gh, "workflow", "run", "update.yml", "--ref", "main"],
                           cwd=BASE, capture_output=True, text=True, timeout=60)
    except (OSError, subprocess.TimeoutExpired) as e:
        print(f"NOTE: deploy dispatch failed ({e}) - the next scheduled run will pick this up.")
        return False
    if r.returncode == 0:
        print("deploy: workflow dispatched - changes go live in ~2 minutes")
        return True
    lines = (r.stderr or r.stdout or "").strip().splitlines()
    print(f"NOTE: could not dispatch deploy ({lines[-1] if lines else r.returncode})"
          " - the next scheduled run will pick this up.")
    return False


def main():
    ap = argparse.ArgumentParser(description="Update encrypted Daymark holdings")
    ap.add_argument("--file", help="read positions from a JSON file instead of prompting")
    ap.add_argument("--decrypt", action="store_true",
                    help="decrypt the current holdings.enc.json locally (verification)")
    ap.add_argument("--no-push", action="store_true", help="do not git push")
    ap.add_argument("--no-commit", action="store_true", help="do not git commit")
    args = ap.parse_args()

    blob_path = os.path.join(BASE, "holdings.enc.json")

    # ---- verify mode ----
    if args.decrypt:
        if not os.path.exists(blob_path):
            die("holdings.enc.json not found - nothing to decrypt")
        with open(blob_path, encoding="utf-8") as f:
            blob = json.load(f)
        pw = ask_passphrase(confirm=False)
        try:
            obj = decrypt_blob(blob, pw)
        except Exception:
            die("wrong passphrase (or corrupted file)")
        print("\nDecrypted OK:")
        print(json.dumps(obj, indent=2))
        return

    # ---- collect positions ----
    if args.file:
        positions, cash = read_positions_file(args.file)
    else:
        text = interactive_positions()
        positions = parse_positions(text)
        cash = 0.0
        try:
            ans = input("Cash balance (Enter for 0): ").strip()
            cash = float(ans) if ans else 0.0
        except (EOFError, ValueError):
            cash = 0.0

    total_cost = sum(p["shares"] * p["cost"] for p in positions if p["cost"] is not None)
    print(f"\n{len(positions)} position(s), cost basis ~${total_cost:,.2f}, cash ${cash:,.2f}")
    for p in positions:
        print(f"  {p['sym']:8s} {p['shares']:>12g} @ {p['cost'] if p['cost'] is not None else '-'}")

    pw = ask_passphrase()
    blob = encrypt(positions, cash, pw)
    with open(blob_path, "w", encoding="utf-8") as f:
        json.dump(blob, f, separators=(",", ":"))
    print(f"\nwrote {blob_path}")

    added = sync_watchlist([p["sym"] for p in positions])
    wl_path = os.path.join(BASE, "watchlist.txt")
    if added:
        print(f"watchlist.txt: added {', '.join(added)}")
    elif os.path.exists(wl_path):
        print("watchlist.txt: unchanged")

    # ---- git ----
    if not os.path.isdir(os.path.join(BASE, ".git")):
        print("NOTE: not inside a git repo - files written locally only.")
        return
    files = ["holdings.enc.json"]
    if os.path.exists(wl_path):
        files.append("watchlist.txt")
    rc, out = git_step("add", *files)
    if rc != 0:
        die(f"git add failed: {out}")
    if not args.no_commit:
        rc, out = git_step("commit", "-m",
                           f"Daymark: update holdings ({len(positions)} positions, encrypted)")
        if rc != 0:
            if "nothing to commit" in out.lower():
                print("git: nothing to commit (no changes)")
            else:
                print(f"git commit failed: {out}")
        else:
            print("git: committed " + out.splitlines()[-1] if out else "git: committed")
    if not args.no_push and not args.no_commit:
        rc, out = git_step("push")
        if rc != 0:
            print(f"git push FAILED (commit is local - push later): {out}")
        else:
            print("git: pushed to origin")
            dispatch_deploy()

    print("\nDone. Daymark page:")
    print("  https://diamondbuild.github.io/finsight-screener/daymark.html")
    print("Reminder: the passphrase is not stored anywhere. If you lose it,")
    print("re-run this tool with a new passphrase to re-encrypt your holdings.")


if __name__ == "__main__":
    main()