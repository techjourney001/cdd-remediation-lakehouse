"""Run every generator. Usage: python run_all.py   (writes CSVs to ../data)"""
import gen_01_contract_reconciliation as p1
import gen_03_teradata_migration as p3
import gen_04_cdd_remediation as p4
import gen_06_energy_data_quality as p6
for name, mod in [("Project 1", p1), ("Project 3", p3), ("Project 4", p4), ("Project 6", p6)]:
    print(name); mod.main()
print("Done.")
