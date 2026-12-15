# Expected results (check your Databricks output against these)

Computed independently with pandas from the same simulated data (fixed seed). If your numbers differ,
look at the step where they first differ: that's where the logic or the data load differs.

| Check | Notebook | Expected |
|---|---|---|
| Customer records loaded (silver_customers) | 01 | 3,065 |
| Duplicate customer records | 01 | 65 |
| Unique customers: individuals / companies | 02 | 1,922 / 1,078 |
| Reviews overdue at 31 Dec 2024 | 02 – Population | 1,689 |
| Missing date of birth (individuals, incl. duplicates) | 02 – Data quality | 155 |
| Missing registration number (companies, incl. duplicates) | 02 – Data quality | 89 |
| Missing postcode (all records) | 02 – Data quality | 192 |
| Customers with at least one MDR gap | 02 – MDR | 616 |
| Companies with no beneficial owner | 02 – MDR | 251 |
| Customers with structuring-like activity | 02 – Transactions | 81 |
| Customers with high-risk country payments | 02 – Transactions | 294 |
| Customers with unusually large payments | 02 – Transactions | 198 |
| Priority tiers: Urgent / High / Standard / Low | 02 – Gold | 40 / 524 / 1,396 / 1,040 |
