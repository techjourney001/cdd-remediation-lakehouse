# Lessons learned: issues found and how they were fixed

A log of the real problems hit while building this project, what caused them and how they were fixed.
Each one also has the lesson I'd apply on a real project.

## Part A – Pipeline, data and code

### 1. Simulated data was unrealistic
- **Symptom:** the first version of the data flagged about 70% of customers for high-risk country payments, and 75% of reviews were overdue. Almost everyone landed in the high-priority queue.
- **Cause:** the generator gave high-risk countries too much weight and spread last-review dates over too many years.
- **Fix:** re-tuned the generator (high-risk countries ~0.8% of payments, review dates 2019–2024). Now ~10% of customers have high-risk payments and ~56% are overdue.
- **Lesson:** sanity-check test data against what a real portfolio would look like before building on it. Unrealistic data hides whether the logic is useful.

### 2. Verifying results independently
- **Symptom:** no way to know if the Spark output was right.
- **Fix:** re-implemented the key checks in pandas and recorded them in `EXPECTED_RESULTS.md` (e.g. 65 duplicates, 1,689 overdue, 81 structuring customers). The Databricks run matched.
- **Lesson:** reconcile against an independent calculation, the same principle as a parallel run in a migration.

### 3. A broken edit to a notebook
- **Symptom:** after a quick text edit, notebook 02 had a line starting with `.withColumn(...)` and no variable before it.
- **Cause:** a find-and-delete removed the line that started the expression.
- **Fix:** restored the line and re-compiled the file before uploading.
- **Lesson:** run a syntax and lint check on every change. This is exactly what the CI pipeline (GitHub Actions) automates.

### 4. Dashboard dataset failed with `PARSE_SYNTAX_ERROR`
- **Symptom:** `Syntax error at or near ';': missing ')'` when creating a dashboard dataset.
- **Cause:** the whole SQL file (several queries, comments and semicolons) was pasted into one dataset.
- **Fix:** one query per dataset, with no trailing semicolon.
- **Lesson:** each tool has its own contract for SQL input. Store dashboard queries as separate, ready-to-paste blocks.

### 5. `check` is a reserved word
- **Symptom:** the data quality query failed on the column name `check`.
- **Fix:** quoted it with backticks and gave it an alias: `` `check` AS dq_check ``.
- **Lesson:** avoid reserved words as column names. In the next version the column is called `dq_check` from the start.

### 6. `LATERAL VIEW` without a table alias
- **Symptom:** the MDR gaps query failed.
- **Cause:** `LATERAL VIEW explode(...) AS gap` is missing the table alias.
- **Fix:** `LATERAL VIEW explode(split(mdr_gaps, ', ')) g AS gap`.
- **Lesson:** test every query in the SQL editor before using it in a dashboard.

### 7. A notebook reported a missing file because of the working folder
- **Symptom:** `databricks workspace import ... --file .\notebooks\03_entity_links.py` → `The system cannot find the path specified`.
- **Cause:** the terminal was already inside `notebooks`, so the relative path pointed to `notebooks\notebooks\...`.
- **Fix:** `cd ..` back to the project root, then re-ran the command.
- **Lesson:** always check the current folder before using relative paths; in scripts, build paths from the project root.

## Part B – Environment and tooling

### 8. `databricks` not recognised after installing the CLI
- **Symptom:** `The term 'databricks' is not recognized` right after `winget install`.
- **Cause:** the open PowerShell window still had the old PATH.
- **Fix:** opened a new terminal (or refreshed `$env:Path` from the machine and user settings).
- **Lesson:** after installing a command-line tool, restart the terminal before using it.

### 9. Files not found in Downloads
- **Symptom:** `Copy-Item` / `Expand-Archive` could not find `03_entity_links.py` or `data_generators.zip`.
- **Cause:** the files hadn't been downloaded yet, or the browser saved them as `name (1).ext`.
- **Fix:** `Get-ChildItem $HOME\Downloads -Filter "name*"` to find the exact name, then used it in quotes.
- **Lesson:** keep project files in Git as the single source of truth instead of passing zip files around.

### 10. Working from an old version of the project
- **Symptom:** the unzipped project had no `airflow` folder.
- **Cause:** an older zip had been unzipped.
- **Fix:** deleted the old folder and unzipped the latest version.
- **Lesson:** version control (Git) prevents "which version is this?" problems.

### 11. Screenshots mixed with other images
- **Symptom:** Downloads also contained unrelated PNG files.
- **Fix:** filtered by name (`Screenshot 2026-12-15*.png`), moved them to `evidence/`, and renamed them without spaces (spaces break Markdown image links).
- **Lesson:** decide on an evidence naming convention before collecting evidence.

### 12. Snowflake trial account wasn't created
- **Symptom:** `Something went wrong: Your account hasn't been created yet`.
- **Fix in progress:** waited for the activation email, then retried with a different cloud provider and region. A Databricks SQL version of the migration project is the fallback.
- **Lesson:** have a fallback plan so one blocked tool doesn't stop the whole project.

### 13. Microsoft Fabric trial needs a work account
- **Symptom:** Fabric trials normally require a work or school email.
- **Fix:** created a free Azure account, which creates a Microsoft Entra tenant, then created an `@...onmicrosoft.com` user in it and started the Fabric trial with that user.
- **Lesson:** understand how identity and tenants work in Microsoft cloud services; it's a common blocker in real projects too.

### 14. The GitHub repo didn't exist yet
- **Symptom:** `git clone` failed for `data-portfolio`.
- **Fix:** created the repo, and chose a name that describes the project: `cdd-remediation-lakehouse`, one repo per project.
- **Lesson:** one repo per project keeps CI/CD and deployment simple, and a descriptive name helps people understand the project at a glance.

### 15. Merge conflict in README.md
- **Symptom:** GitHub showed "2 conflicts" in `README.md` when merging a pull request.
- **Cause:** the README was edited on GitHub (on `main`) while the branch also had README changes made on my PC.
- **Fix:** resolved the conflict in GitHub's editor by keeping the newest full version and removing the conflict markers, then merged.
- **Lesson:** always `git checkout main` and `git pull` before creating a branch, and edit a file in one place only (website or PC).

### 16. The default branch wasn't `main`
- **Symptom:** `git pull origin main` → `fatal: couldn't find remote ref main`, and the README changes didn't appear on the repo page.
- **Cause:** the first branch pushed to the new, empty repo (`feature/cdd-pipeline-v1`) became the default branch, so there was no `main`, and merges went into the feature branch.
- **Fix:** created `main` from that branch, pushed it, set it as the default branch in GitHub Settings, ran `git remote set-head origin -a`, and committed the latest README and evidence to `main`.
- **Lesson:** when creating a repo, initialise it with a README so `main` exists from the start; check `git remote show origin` if branches behave unexpectedly.

### 17. The linter failed on existing code
- **Symptom:** the first `ruff check .` reported 8 errors: several imports on one line, unsorted imports and an unused import in the Airflow DAG.
- **Cause:** the earlier files were written before any lint rules existed.
- **Fix:** `ruff check . --fix` fixed all 8 automatically; `ruff check .` then passed, and CI went green.
- **Lesson:** add linting and CI at the start of a project, so style issues are caught one at a time instead of all at once.

### 18. The CD workflow didn't appear in GitHub Actions
- **Symptom:** after adding the GitHub secrets, the Actions tab listed only **CI**, so there was no CD workflow to run.
- **Cause:** `cd.yml` was only on my PC. GitHub only shows and triggers workflows whose files are on the default branch (`main`).
- **Fix:** pushed `cd.yml` on a branch, opened a pull request, merged it after CI passed; CD then ran automatically and deployed the job to prod.
- **Lesson:** a workflow that triggers on `workflow_run` or `workflow_dispatch` must be merged to `main` before it can run; check the Actions sidebar after adding a new workflow.

### 19. Unpausing the DAG started an extra run
- **Symptom:** after unpausing `cdd_remediation` in Airflow and clicking Trigger, two runs appeared: one for 06:00 and one for the manual trigger.
- **Cause:** with a cron schedule, the scheduler creates a run for the most recent scheduled time (06:00 that morning) as soon as the DAG is unpaused, even with `catchup=False`.
- **Fix:** nothing needed: Databricks queued the second job run behind the first, and both Airflow runs finished green (2 min 25 s and 3 min 56 s for the Databricks task).
- **Lesson:** expect one immediate run when unpausing a scheduled DAG; trigger manually only if you need an extra run, and keep the Databricks job's queueing on so overlapping runs wait instead of being skipped.

### 20. The SQL warehouse setting didn't accept a template
- **Symptom:** while preparing the run, the SQL checks used `sql_endpoint_name="{{ var.value.cdd_sql_warehouse }}"`.
- **Cause:** that argument is not a templated field in `DatabricksSqlOperator`, so Airflow would have looked for a warehouse literally named `{{ var.value.cdd_sql_warehouse }}`.
- **Fix:** removed the argument and set `{"http_path": "..."}` in the Extra field of the `databricks_default` connection, which the operator reads by default.
- **Lesson:** check an operator's `template_fields` before using `{{ }}` in an argument; keep connection details in the Airflow connection, not in the DAG.
