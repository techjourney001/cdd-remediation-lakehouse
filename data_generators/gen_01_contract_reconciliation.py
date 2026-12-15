"""Project 1 – Contract reconciliation (Databricks).
Creates contracts.csv and system_payments.csv with deliberate problems:
amount mismatches, rounding differences, missing records on each side,
messy contract IDs, mixed currencies and inconsistent date formats."""
from datetime import date
from common import rng, company, rand_date, write_csv

N = 5000
def main():
    r = rng()
    counterparties = [company(r) for _ in range(60)]
    contracts, system = [], []
    for i in range(1, N + 1):
        cid = f"CTR-{i:06d}"
        cp = r.choice(counterparties)
        amt = round(r.uniform(5_000, 2_000_000), 2)
        cur = r.choices(["GBP", "USD", "EUR"], [0.7, 0.2, 0.1])[0]
        signed = rand_date(r, date(2023, 1, 1), date(2024, 6, 30))
        contracts.append([cid, cp, f"{amt:.2f}", cur, signed.isoformat()])

        roll = r.random()
        if roll < 0.05:            # missing in system
            continue
        sys_amt, sys_id = amt, cid
        if roll < 0.13:            # real amount mismatch
            sys_amt = round(amt * r.uniform(0.85, 0.98), 2)
        elif roll < 0.20:          # small rounding difference (within tolerance)
            sys_amt = round(amt + r.choice([-0.01, 0.01, 0.02]), 2)
        fmt = r.random()           # messy IDs and dates in the system extract
        if fmt < 0.10: sys_id = cid.lower()
        elif fmt < 0.18: sys_id = f" {cid.replace('-', '')} "
        posted = rand_date(r, signed, date(2024, 9, 30))
        posted_s = posted.strftime("%d/%m/%Y") if r.random() < 0.3 else posted.isoformat()
        system.append([f"PAY-{len(system)+1:07d}", sys_id, cp.upper() if r.random() < 0.1 else cp,
                       f"{sys_amt:.2f}", cur, posted_s])
    for j in range(int(N * 0.02)):  # missing contract: in system only
        system.append([f"PAY-{len(system)+1:07d}", f"CTR-{N+1+j:06d}", r.choice(counterparties),
                       f"{round(r.uniform(5_000, 500_000), 2):.2f}", "GBP",
                       rand_date(r, date(2023, 1, 1), date(2024, 9, 30)).isoformat()])
    r.shuffle(system)
    write_csv("01_contract_reconciliation", "contracts.csv",
              ["contract_id", "counterparty", "contract_amount", "currency", "signed_date"], contracts)
    write_csv("01_contract_reconciliation", "system_payments.csv",
              ["payment_id", "contract_ref", "counterparty", "amount", "currency", "posted_date"], system)
    write_csv("01_contract_reconciliation", "fx_rates.csv", ["currency", "rate_to_gbp"],
              [["GBP", "1.0"], ["USD", "0.79"], ["EUR", "0.86"]])

if __name__ == "__main__":
    main()
