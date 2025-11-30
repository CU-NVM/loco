#!/usr/bin/env python3
#
#
# (c) 2025 Regents of the University of Colorado
#
#
import sys

def read_file(path):
    rows = []
    with open(path) as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#") or line.startswith("Batch"):
                continue
            rows.append(line.split())
    return rows

if __name__ == "__main__":
    if len(sys.argv) != 4:
        print(f"Usage: {sys.argv[0]} <input1> <input2> <output>")
        sys.exit(1)

    input1, input2, output = sys.argv[1], sys.argv[2], sys.argv[3]
    rows = read_file(input1) + read_file(input2)
    rows.sort(key=lambda r: (
        float(r[4]),  # write/read ratio
        int(r[2]),    # node count
        r[0],         # name
        int(r[3])     # thread count
    ))
    with open(output, "w") as f:
        for row in rows:
            f.write(" ".join(row) + "\n")

