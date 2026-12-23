"""Reports each node's peak memory per round of run.sh and fails if the last
round's peak is far above the second round's: the first round starts cold,
so it is not the baseline. Memory samples are in MiB, GiB or kB, as
`docker stats` prints them.

The stream keeps no messages in memory but one record of its index per chunk,
and the test never trims it, so what it grew by since the second round is
allowed on top (STREAM_BYTES a message: its chunks are one message each)."""
import csv
import re
import sys

STREAM_BYTES = 450
UNITS = {"B": 1 / 1048576, "KiB": 1 / 1024, "MiB": 1, "GiB": 1024, "kB": 1 / 1048.576, "MB": 1 / 1.048576, "GB": 1024 / 1.073741824}


def mib(text):
    m = re.match(r"([\d.]+)\s*([A-Za-z]+)", text.strip())
    return float(m.group(1)) * UNITS[m.group(2)] if m else None


samples = [(int(r["time"]), r["node"], mib(r["mem_mib"])) for r in csv.DictReader(open(sys.argv[1]))]
rounds = [(int(r["round"]), int(r["start"])) for r in csv.DictReader(open(sys.argv[2]))]
bounds = [(n, t, rounds[i + 1][1] if i + 1 < len(rounds) else 1 << 62) for i, (n, t) in enumerate(rounds)]
peaks = {}
for t, node, m in samples:
    if m is None:
        continue
    for n, lo, hi in bounds:
        if lo <= t < hi:
            peaks[(node, n)] = max(peaks.get((node, n), 0), m)
# The stream's messages at the end of each round, from depth.csv.
stream = {}
if len(sys.argv) > 3:
    for r in csv.DictReader(open(sys.argv[3])):
        try:
            t, n = int(r["time"]), int(r["st_messages"])
        except (KeyError, ValueError):
            continue
        for rn, lo, hi in bounds:
            if lo <= t < hi:
                stream[rn] = max(stream.get(rn, 0), n)
nodes = sorted({k[0] for k in peaks})
print("peak memory (MiB) per round:")
print("round " + " ".join(f"{n:>8}" for n in nodes))
for n, _, _ in bounds:
    print(f"{n:>5} " + " ".join(f"{peaks.get((node, n), 0):8.0f}" for node in nodes))
bad = []
last = bounds[-1][0]
for node in nodes:
    base, final = peaks.get((node, 2), 0), peaks.get((node, last), 0)
    grown = max(0, stream.get(last, 0) - stream.get(2, 0)) * STREAM_BYTES / 1048576
    if base and final > base * 1.5 + 64 + grown:
        bad.append(f"{node}: {final:.0f} MiB in round {last} against {base:.0f} MiB in round 2 (+{grown:.0f} allowed for the stream)")
if bad:
    print("MEMORY GROWS: " + "; ".join(bad))
    sys.exit(1)
print("memory is flat: the last round's peaks are within 1.5x + 64 MiB (+ the stream's index) of round 2's")
