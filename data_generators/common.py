"""Shared helpers for the simulated data generators (standard library only)."""
import csv
import os
import random
from datetime import timedelta

SEED = 42
OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "data")

FIRST = ["Oliver","Amelia","George","Isla","Harry","Ava","Noah","Mia","Jack","Ivy","Leo","Grace","Arthur","Freya","Muhammad","Lily","Oscar","Emily","Charlie","Sophia","Wei","Priya","Aisha","Tom","Zara"]
LAST = ["Smith","Jones","Taylor","Brown","Williams","Wilson","Johnson","Davies","Patel","Wright","Robinson","Thompson","Evans","Walker","Khan","Chen","Wang","Hughes","Green","Hall"]
STREETS = ["High Street","Station Road","Church Lane","Victoria Road","Park Avenue","Mill Lane","King Street","Queens Road","London Road","Green Lane"]
TOWNS = [("London","EC1A"),("Manchester","M1"),("Birmingham","B1"),("Leeds","LS1"),("Bristol","BS1"),("Glasgow","G1"),("Liverpool","L1"),("Edinburgh","EH1")]
COMPANY_WORDS = ["Northern","Atlas","Summit","Riverside","Pioneer","Crown","Harbour","Apex","Meridian","Oak","Granite","Beacon"]
COMPANY_TYPES = ["Energy","Logistics","Trading","Services","Holdings","Engineering","Supplies","Partners"]

def rng():
    return random.Random(SEED)

def person(r):
    return r.choice(FIRST), r.choice(LAST)

def company(r):
    return f"{r.choice(COMPANY_WORDS)} {r.choice(COMPANY_TYPES)} Ltd"

def address(r):
    town, pc = r.choice(TOWNS)
    return f"{r.randint(1,250)} {r.choice(STREETS)}", town, f"{pc} {r.randint(1,9)}{r.choice('ABDEFGHJLNPQRSTUWXYZ')}{r.choice('ABDEFGHJLNPQRSTUWXYZ')}"

def rand_date(r, start, end):
    return start + timedelta(days=r.randint(0, (end - start).days))

def write_csv(folder, name, header, rows):
    path = os.path.join(OUT, folder)
    os.makedirs(path, exist_ok=True)
    fp = os.path.join(path, name)
    with open(fp, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f); w.writerow(header); w.writerows(rows)
    print(f"  wrote {fp} ({len(rows)} rows)")
