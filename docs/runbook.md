# Runbook

How to operate the `cdd_remediation` job. It runs in prod on weekdays at 06:00 London time and sends an email if it fails.

## The job failed

Open the run in Databricks (**Jobs & Pipelines → cdd_remediation**) and look at the first red task.

| Task | Likely cause | What to do |
|---|---|---|
| `ingest_and_clean` | A new file is damaged or has other columns | The error names the file. Delete its rows from the bronze table, upload a corrected file under a **new name** (Auto Loader reads each file once), then repair the run |
| `quality_gate` | A rule on the silver tables failed | The error names the rule. Gold still has the last good results. Correct the data in a new extract, then run the job again |
| `cdd_analysis`, `entity_links` | A code error, or the workspace was not available | If the code changed, see *Undo a release*. Otherwise repair the run |
| `governance` | Missing privileges for tags or the masked view | The results are complete. Check the privileges of the job's user, then repair the run |

**Repair run** starts again from the failed task. Repeating a run is safe: a file is marked as loaded only after its merge, and a repeated payment is stored once.

## Load a new extract

```bash
databricks fs cp data/updates/customers_2025-01-06.csv dbfs:/Volumes/workspace/cdd_dev/raw/
databricks bundle run cdd_remediation -t dev
```

The date in the file name is the date of the extract. Try it in dev first. For prod, use `/Volumes/workspace/cdd/raw/` and `-t prod`.

## Undo a release

Revert the merge commit in a pull request. After CI passes on `main`, CD deploys the previous code. To see or restore earlier data, Delta keeps the old versions of each table:

```sql
DESCRIBE HISTORY workspace.cdd.gold_customer_review_priority;
RESTORE TABLE workspace.cdd.gold_customer_review_priority TO VERSION AS OF <version>;
```

## Change the token

Create a new Databricks token, update the GitHub secret `DATABRICKS_TOKEN`, start the **CD** workflow by hand to test it, then delete the old token.
