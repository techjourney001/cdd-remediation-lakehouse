# Simulated data generator

`generate_data.py` creates the three input files in `../data/`. It uses the Python standard library only.

    python data_generators/generate_data.py

| File | Content |
|---|---|
| `customers.csv` | 3,065 customer records, including 65 duplicates |
| `beneficial_owners.csv` | Owners of the company customers |
| `transactions.csv` | 41,750 payments |

`generate_update.py` creates a second, smaller extract in `../data/updates/`, dated 6 January 2025, to show incremental loading:

| File | Content |
|---|---|
| `customers_2025-01-06.csv` | 25 changed customers, 10 new ones and 15 sent again without changes |
| `beneficial_owners_2025-01-06.csv` | Owners of the new companies |
| `transactions_2025-01-06.csv` | 200 new payments and 50 sent again |

The random seed is fixed, so every run gives the same data. Duplicates, missing fields, inconsistent addresses and
suspicious payment patterns are included on purpose. All names, companies and figures are fictional.
