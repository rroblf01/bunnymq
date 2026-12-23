"""Prints, for each MISMATCH in a differential log, where its A and B lines
first differ: the log lines are long and a CI annotation cannot hold them."""
import re
import sys

lines = open(sys.argv[1], errors="replace").read().split("\n")
for i, line in enumerate(lines):
    m = re.match(r"MISMATCH\s+(\S+): A=(.*)$", line)
    if not m or i + 1 >= len(lines):
        continue
    a = m.group(2)
    b = re.sub(r"^\s*B=", "", lines[i + 1])
    k = next((j for j in range(min(len(a), len(b))) if a[j] != b[j]), min(len(a), len(b)))
    lo = max(0, k - 250)
    print(f"MISMATCH {m.group(1)} (first difference at character {k} of {len(a)} and {len(b)})")
    print("  A: ..." + a[lo:k + 250])
    print("  B: ..." + b[lo:k + 250])
