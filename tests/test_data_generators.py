"""The simulated data must be reproducible and contain the problems the pipeline is meant to catch."""
import csv

import common
import gen_04_cdd_remediation as gen


def _read(path):
    with open(path, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def _generate(tmp_path, monkeypatch):
    monkeypatch.setattr(common, "OUT", str(tmp_path))
    gen.main()
    folder = tmp_path / "04_cdd_remediation"
    return (_read(folder / "customers.csv"), _read(folder / "beneficial_owners.csv"),
            _read(folder / "transactions.csv"))


def test_generator_is_deterministic(tmp_path, monkeypatch):
    first = _generate(tmp_path / "a", monkeypatch)
    second = _generate(tmp_path / "b", monkeypatch)
    assert first == second


def test_expected_volumes(tmp_path, monkeypatch):
    customers, owners, txns = _generate(tmp_path, monkeypatch)
    assert len(customers) == 3065
    assert len(owners) > 0
    assert len(txns) > 30000


def test_data_contains_deliberate_problems(tmp_path, monkeypatch):
    customers, _, _ = _generate(tmp_path, monkeypatch)
    assert any(c["postcode"] == "" for c in customers)                       # missing postcodes
    assert any(c["customer_type"] == "Individual" and c["date_of_birth"] == "" for c in customers)
    ids = [c["customer_id"] for c in customers]
    assert len(ids) == len(set(ids))                                         # IDs unique...
    keys = [(c["name"], c["date_of_birth"], c["address_line1"]) for c in customers]
    assert len(keys) > len(set(keys))                                        # ...but duplicate people exist
