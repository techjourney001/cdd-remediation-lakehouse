"""Project 3 – Teradata to Snowflake migration.
Creates advertising data (campaigns, daily ad performance) plus a 'legacy_results.csv'
standing in for the old Teradata report output, to reconcile against."""
from datetime import date, timedelta
from collections import defaultdict
from common import rng, write_csv

def main():
    r = rng()
    advertisers = [f"ADV-{i:04d}" for i in range(1, 81)]
    channels = ["display", "search", "programmatic", "email"]
    campaigns = []
    for i in range(1, 401):
        start = date(2024, 1, 1) + timedelta(days=r.randint(0, 300))
        campaigns.append([f"CMP-{i:05d}", r.choice(advertisers), r.choice(channels),
                          start.isoformat(), (start + timedelta(days=r.randint(7, 60))).isoformat()])
    perf, legacy = [], defaultdict(lambda: [0, 0, 0.0])
    for c in campaigns:
        d0, d1 = date.fromisoformat(c[3]), date.fromisoformat(c[4])
        d = d0
        while d <= d1:
            imp = r.randint(1_000, 200_000)
            clk = int(imp * r.uniform(0.002, 0.04))
            rev = round(imp / 1000 * r.uniform(1.5, 12.0), 2)
            perf.append([c[0], d.isoformat(), imp, clk, f"{rev:.2f}"])
            if r.random() < 0.003:   # duplicate delivery row (a real-world issue to handle)
                perf.append([c[0], d.isoformat(), imp, clk, f"{rev:.2f}"])
            k = (d.isoformat(), c[2]); legacy[k][0] += imp; legacy[k][1] += clk; legacy[k][2] += rev
            d += timedelta(days=1)
    write_csv("03_teradata_migration", "campaigns.csv",
              ["campaign_id", "advertiser_id", "channel", "start_date", "end_date"], campaigns)
    write_csv("03_teradata_migration", "ad_performance_daily.csv",
              ["campaign_id", "event_date", "impressions", "clicks", "revenue_gbp"], perf)
    write_csv("03_teradata_migration", "legacy_results.csv",
              ["event_date", "channel", "impressions", "clicks", "revenue_gbp"],
              [[k[0], k[1], v[0], v[1], f"{v[2]:.2f}"] for k, v in sorted(legacy.items())])

if __name__ == "__main__":
    main()
