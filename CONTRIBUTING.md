# Contributing

1. Create a branch: `feature/…`, `fix/…`, `docs/…` or `chore/…`.
2. Run the checks. They need Python 3.11 and Java 17; the Spark tests are skipped without Java:
   ```bash
   pip install -r requirements-dev.txt
   ruff check .
   pytest
   python validation/validate_results.py
   ```
3. Try it in dev: `databricks bundle deploy -t dev`, then `databricks bundle run cdd_remediation -t dev`.
4. Open a pull request and merge when CI is green. A merge to `main` deploys to prod.

A business rule is changed in `src/cdd/rules.py` first, then in the dbt model that repeats it. The parity test compares both.

## Diagrams

The diagrams in the README are PNG files, so they load quickly. To change one, edit its `.mmd` source in `docs/diagrams/` and export it again:

```bash
npx -p @mermaid-js/mermaid-cli mmdc -i docs/diagrams/architecture.mmd -o docs/diagrams/architecture.png -s 2
```
