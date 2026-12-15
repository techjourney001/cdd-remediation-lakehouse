"""Project 6 – Energy data quality agent.
Creates energy-company financial data (accounts, invoices, meter readings) with
data quality problems for the agent's rules to find, plus plain-English rules."""
from datetime import date, timedelta
from common import rng, company, rand_date, write_csv

def main():
    r = rng()
    accounts, invoices, readings = [], [], []
    for i in range(1, 1501):
        aid = f"ACC-{i:06d}"
        accounts.append([aid, company(r), r.choice(["Electricity", "Gas", "Dual fuel"]),
                         r.choice(["Active", "Active", "Active", "Closed", "active"]),      # inconsistent casing
                         rand_date(r, date(2015, 1, 1), date(2024, 1, 1)).isoformat()])
    for i in range(1, 12001):
        acc = r.choice(accounts)
        inv_date = rand_date(r, date(2024, 1, 1), date(2024, 12, 31))
        amt = round(r.uniform(200, 80_000), 2)
        row = [f"INV-{i:07d}", acc[0], inv_date.isoformat(), (inv_date + timedelta(days=30)).isoformat(), f"{amt:.2f}", "GBP"]
        p = r.random()
        if p < 0.03: row[1] = ""                                        # completeness: missing account
        elif p < 0.05: row[4] = f"{-amt:.2f}"                           # validity: negative amount
        elif p < 0.07: row[3] = (inv_date - timedelta(days=5)).isoformat()  # due before invoice date
        elif p < 0.08: row[1] = f"ACC-{900000 + i}"                     # consistency: unknown account
        elif p < 0.09: row[5] = "gbp"                                   # validity: bad currency code
        invoices.append(row)
        if r.random() < 0.01: invoices.append(row.copy())               # uniqueness: duplicate invoice
    for i in range(1, 8001):
        acc = r.choice(accounts)
        val = round(r.uniform(100, 50_000), 1)
        if r.random() < 0.02: val = ""                                  # missing reading
        readings.append([f"MR-{i:07d}", acc[0], rand_date(r, date(2024, 1, 1), date(2024, 12, 31)).isoformat(), val, "kWh"])
    write_csv("06_energy_data_quality", "accounts.csv", ["account_id", "customer_name", "fuel_type", "status", "opened_date"], accounts)
    write_csv("06_energy_data_quality", "invoices.csv", ["invoice_id", "account_id", "invoice_date", "due_date", "amount", "currency"], invoices)
    write_csv("06_energy_data_quality", "meter_readings.csv", ["reading_id", "account_id", "reading_date", "reading_value", "unit"], readings)
    rules = [
        ["R01", "completeness", "invoices", "Every invoice must have an account ID."],
        ["R02", "validity", "invoices", "Invoice amounts must be greater than zero."],
        ["R03", "validity", "invoices", "The due date must be on or after the invoice date."],
        ["R04", "consistency", "invoices", "Every invoice account ID must exist in the accounts table."],
        ["R05", "validity", "invoices", "Currency must be the three-letter upper-case code GBP."],
        ["R06", "uniqueness", "invoices", "Invoice IDs must be unique."],
        ["R07", "completeness", "meter_readings", "Every meter reading must have a reading value."],
        ["R08", "validity", "accounts", "Account status must be exactly 'Active' or 'Closed'."],
    ]
    write_csv("06_energy_data_quality", "dq_rules_plain_english.csv", ["rule_id", "dimension", "table", "rule"], rules)

if __name__ == "__main__":
    main()
