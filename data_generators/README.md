# Simulated data generator

`generate_data.py` creates the three input files in `../data/`. It uses the Python standard library only.

    python data_generators/generate_data.py

| File | Content |
|---|---|
| `customers.csv` | 3,065 customer records, including 65 duplicates |
| `beneficial_owners.csv` | Owners of the company customers |
| `transactions.csv` | 41,750 payments |

The random seed is fixed, so every run gives the same data. Duplicates, missing fields, inconsistent addresses and
suspicious payment patterns are included on purpose. All names, companies and figures are fictional.
