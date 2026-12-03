# Planned release before journal submission

The journal extension (*Computers & Security*, Elsevier) will reference this repository as the standalone, domain-agnostic implementation of DEAD v2.0, kept separate from the research artefact repository that reproduces the paper's experiments.

Before the journal manuscript is submitted, cut the first tagged release (e.g. `v0.1.0`) so the paper cites a fixed snapshot instead of a moving `main` branch (`0.1.0.dev0`).

## Checklist

- Confirm any final DEAD v2.0 behaviour changes from the journal work are ported and `tests/test_golden.py` plus the full test suite pass across Python 3.11--3.14.
- Bump `version` in `pyproject.toml` from `0.1.0.dev0` to the release version (e.g. `0.1.0`), update the status note in `README.md`, and add `CHANGELOG.md`.
- Run the pre-flight scans on `src/`, `examples/`, `docs/`, and `README.md` (no unpublished paper references or stray secrets), and check CI + the Compose fault demo are green on `main`.
- Ensure the GitHub repository (`zachsaunders88/dead-entropy-service`) is public.
- Create and push the annotated git tag (e.g. `v0.1.0`) and publish a matching GitHub Release (optionally archived on Zenodo for a persistent DOI to cite in the paper's Software Availability statement).
