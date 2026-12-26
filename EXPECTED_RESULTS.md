# Expected results

The figures below come from the Databricks run on 15 December 2026 (screenshots in `evidence/`).
`validation/validate_results.py` recalculates each one from the raw CSV files in pandas and fails if any differs.
The data generator uses a fixed seed, so the figures do not change between runs.

| Check | Notebook | Result |
|---|---|---|
| Customer records loaded | 01 | 3,065 |
| Duplicate customer records | 01 | 65 |
| Missing date of birth | 02 Data quality (individuals, incl. duplicates) | 155 |
| Missing registration number | 02 Data quality (companies, incl. duplicates) | 89 |
| Missing postcode | 02 Data quality (all records) | 192 |
| Unique individuals | 02 | 1,922 |
| Unique companies | 02 | 1,078 |
| Reviews overdue | 02 Population (at 31 Dec 2024) | 1,689 |
| Customers with an MDR gap | 02 MDR | 616 |
| Companies with no beneficial owner | 02 MDR | 251 |
| Customers with structuring-like activity | 02 Transactions | 81 |
| Customers with high-risk country payments | 02 Transactions | 294 |
| Customers with unusually large payments | 02 Transactions | 198 |
| Tier 1 - Urgent | 02 Gold | 40 |
| Tier 2 - High | 02 Gold | 524 |
| Tier 3 - Standard | 02 Gold | 1,396 |
| Tier 4 - Low | 02 Gold | 1,040 |
