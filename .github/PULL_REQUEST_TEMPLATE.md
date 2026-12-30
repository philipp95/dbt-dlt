## What changes and why

<!-- One or two sentences. Link the issue if there is one. -->

## Checklist

- [ ] `make check` passes locally
- [ ] New or changed models have a description, column descriptions and a tested key
- [ ] A gold model that changed still honours its contract, or the contract change is called out above
- [ ] An incremental model that gained or lost a column was rebuilt with `--full-refresh`, or the PR says how production gets there
- [ ] A change to a source contract (`variables.py`) comes with its raw table migration
- [ ] Documentation in `docs/` still matches the behaviour
