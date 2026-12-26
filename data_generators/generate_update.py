"""Creates a second, smaller extract (6 January 2025) to show incremental loading.

Changed customers, new customers, and records sent again without changes. Writes to ../data/updates.
Reads the first extract, so run generate_data.py before it."""
import csv
import os
import random
from datetime import date

import common
from common import address, company, person, rand_date, write_csv

EXTRACT = "2025-01-06"
CHANGED, NEW, UNCHANGED = 25, 10, 15          # customers
NEW_TXNS, REPEATED_TXNS = 200, 50

def read(name):
    with open(os.path.join(common.OUT, name), newline="", encoding="utf-8") as f:
        return list(csv.reader(f))

def main():
    r = random.Random(common.SEED + 1)
    header, *customers = read("customers.csv")
    txn_header, *txns = read("transactions.csv")
    owner_header = read("beneficial_owners.csv")[0]

    picked = r.sample([c for c in customers if c[0] < "CUS-009000"], CHANGED + UNCHANGED)
    changed = [c.copy() for c in picked[:CHANGED]]
    for i, c in enumerate(changed):
        if i < 10:                                                       # reviewed since the first extract
            c[9] = rand_date(r, date(2024, 12, 1), date(2025, 1, 3)).isoformat()
        elif i < 20:                                                     # risk rating changed
            c[8] = r.choice([x for x in ("Low", "Medium", "High") if x != c[8]])
        else:                                                            # moved
            c[5], c[6], c[7] = address(r)

    new, owners = [], []
    for i in range(1, NEW + 1):
        cid, (line1, town, pc) = f"CUS-{20_000+i:06d}", address(r)
        if i % 2:
            fn, ln = person(r)
            dob = rand_date(r, date(1950, 1, 1), date(2004, 12, 31)).isoformat()
            new.append([cid, "Individual", f"{fn} {ln}", dob, "", line1, town, pc, "Low", "2025-01-02"])
        else:
            fn, ln = person(r)
            new.append([cid, "Company", company(r), "", f"{r.randint(10_000_000, 99_999_999)}", line1, town, pc,
                        "Medium", "2025-01-02"])
            owners.append([cid, f"{fn} {ln}", 100])

    ids = [c[0] for c in changed + new]
    new_txns = [[f"TXN-{len(txns)+i:08d}", r.choice(ids), rand_date(r, date(2025, 1, 1), date(2025, 1, 5)).isoformat(),
                 f"{r.uniform(10, 5_000):.2f}", r.choice(["IN", "OUT"]), "United Kingdom"] for i in range(1, NEW_TXNS + 1)]

    write_csv(os.path.join("updates", f"customers_{EXTRACT}.csv"), header, changed + picked[CHANGED:] + new)
    write_csv(os.path.join("updates", f"beneficial_owners_{EXTRACT}.csv"), owner_header, owners)
    write_csv(os.path.join("updates", f"transactions_{EXTRACT}.csv"), txn_header, new_txns + r.sample(txns, REPEATED_TXNS))

if __name__ == "__main__":
    main()
