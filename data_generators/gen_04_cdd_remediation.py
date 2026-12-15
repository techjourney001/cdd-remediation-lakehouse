"""Project 4 – CDD remediation (Fabric / Power BI).
Creates customers (individuals and companies), beneficial owners and transactions,
with missing KYC fields, messy addresses, duplicates and some suspicious patterns."""
from datetime import date, timedelta
from common import rng, person, company, address, rand_date, write_csv

HIGH_RISK = ["Country A", "Country B", "Country C"]   # placeholders, not real assessments
def main():
    r = rng()
    customers, owners, txns = [], [], []
    for i in range(1, 3001):
        cid = f"CUS-{i:06d}"
        is_company = r.random() < 0.35
        line1, town, pc = address(r)
        if r.random() < 0.15: line1 = line1.upper().replace("ROAD", "RD").replace("STREET", "ST")
        if r.random() < 0.06: pc = ""                                   # missing postcode
        risk = r.choices(["Low", "Medium", "High"], [0.7, 0.22, 0.08])[0]
        last_review = rand_date(r, date(2019, 6, 1), date(2024, 9, 30))
        if is_company:
            name = company(r)
            reg_no = "" if r.random() < 0.08 else f"{r.randint(10_000_000, 99_999_999)}"
            customers.append([cid, "Company", name, "", reg_no, line1, town, pc, risk, last_review.isoformat()])
            for _ in range(r.randint(0, 3)):                             # 0 owners = an MDR gap
                fn, ln = person(r)
                owners.append([cid, f"{fn} {ln}", r.choice([25, 30, 40, 50, 75, 100])])
        else:
            fn, ln = person(r)
            dob = "" if r.random() < 0.07 else rand_date(r, date(1950, 1, 1), date(2004, 12, 31)).isoformat()
            customers.append([cid, "Individual", f"{fn} {ln}", dob, "", line1, town, pc, risk, last_review.isoformat()])
        if r.random() < 0.02:                                          # duplicate customer record
            dup = customers[-1].copy(); dup[0] = f"CUS-{9000+i:06d}"; customers.append(dup)
    for c in customers:
        base = 500 if c[1] == "Individual" else 20_000
        for _ in range(r.randint(2, 25)):
            amt = round(r.lognormvariate(0, 1) * base, 2)
            cp_country = r.choices(["United Kingdom", "France", "Germany", "United States"] + HIGH_RISK,
                                   [0.842, 0.05, 0.05, 0.05, 0.003, 0.003, 0.002])[0]
            txns.append([f"TXN-{len(txns)+1:08d}", c[0], rand_date(r, date(2024, 1, 1), date(2024, 12, 31)).isoformat(),
                         f"{amt:.2f}", r.choice(["IN", "OUT"]), cp_country])
        if r.random() < 0.03:                                          # structuring-like pattern
            d = rand_date(r, date(2024, 1, 1), date(2024, 12, 1))
            for k in range(r.randint(4, 8)):
                txns.append([f"TXN-{len(txns)+1:08d}", c[0], (d + timedelta(days=k)).isoformat(),
                             f"{r.uniform(9_000, 9_950):.2f}", "IN", "United Kingdom"])
    write_csv("04_cdd_remediation", "customers.csv",
              ["customer_id", "customer_type", "name", "date_of_birth", "company_reg_no",
               "address_line1", "town", "postcode", "risk_rating", "last_review_date"], customers)
    write_csv("04_cdd_remediation", "beneficial_owners.csv", ["customer_id", "owner_name", "ownership_pct"], owners)
    write_csv("04_cdd_remediation", "transactions.csv",
              ["transaction_id", "customer_id", "txn_date", "amount_gbp", "direction", "counterparty_country"], txns)

if __name__ == "__main__":
    main()
