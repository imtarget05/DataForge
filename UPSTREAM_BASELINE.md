# Upstream Baseline

Primary upstream Mage AI checkout: workspace `.upstream/mage-ai`, commit `b60e69d3ab458802ec177511c70c0a961516970e`, Apache-2.0. The extension environment installed `mage-ai==0.9.81` under Python 3.12.13. Mage server and scheduler were observed running with local Redis at `127.0.0.1:6379`; the standalone pipeline CLI also executed in the installed Mage runtime.

No claim is made that this is an unmodified Mage deployment from the source checkout; the deliverable is an independent Mage-based pipeline project. This baseline does not include CDC, Kafka, warehouse DB or MLflow yet.

## Tracked file attribution against Mage 0.9.81

The official Mage AI `0.9.81` tag resolves to commit `06ace39fc2db6726a02bb09b342042f30e05a559`. Run `python3 scripts/compare_mage_template.py --mage-checkout /path/to/mage-ai --project-commit 39d5faa5b91b450f5d993cc6121edbb64d4a2e44` against a checkout at that exact commit to reproduce the [historical manifest](docs/provenance/mage-0.9.81-file-matches.json). At review, five nonempty DataForge files were byte-identical to Mage's generated project template: `data_loaders/load_titanic.py`, `data_exporters/export_titanic_clean.py`, `transformers/fill_in_missing_values.py`, `io_config.yaml` and `pipelines/example_pipeline/metadata.yaml`. Twelve empty `__init__.py` files also shared the empty Git blob. Three paths occurred at the same relative path in both repositories (`.gitignore`, `README.md`, `requirements.txt`), but none were byte-identical.

This comparison covers 239 tracked DataForge files against 5,979 tracked Mage files at this tag. A missing exact blob match does not establish original authorship: a modified template file, copied fragment, generated file, or source from another version would not appear in this manifest. The original Mage startup revision remains unverified, and this is not a line-level license audit or runtime compatibility test.

A fresh checkout of the same Mage tag was compared with DataForge `4913453`
on 2026-12-27. The [current manifest](docs/provenance/mage-0.9.81-current-file-matches.json)
covers 262 tracked project files and retains the same five nonempty template
matches, 12 empty blob matches, and three differing same-path files. The script
defaults to `HEAD` and records the resolved project commit. This does not
establish authorship or distribution permission for other dependencies.
