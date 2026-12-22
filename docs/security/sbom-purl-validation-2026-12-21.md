# DataForge SBOM package identity validation

## Finding

The prior `SBOM.cdx.json` contained 230 name/version components but no
Package URLs (PURLs). Trivy 0.74.0 accepted the document but created zero scan
targets, so its empty result did not provide vulnerability evidence.

## Change

Added `scripts/enrich_cyclonedx_purls.py`, which derives canonical PyPI PURLs
from each component's existing name/version and fails on missing or conflicting
identity. It also copies license expressions or names only when the installed
distribution metadata declares them; it does not infer a license. The DataForge
CI security step runs it after successful CycloneDX generation. The current
230-component SBOM has 230 PyPI PURLs and declared license metadata for 178
components (138 SPDX expressions and 40 declared names); 52 have no usable
declaration in the installed distribution metadata.

## Local scan evidence

The enriched SBOM was scanned with the preinstalled Trivy 0.74.0 using its
local vulnerability database and `--skip-db-update --skip-java-db-update`.
The database metadata reported an update timestamp of 2026-12-20 19:07 UTC and
next update 2026-12-21 19:07 UTC; the scan ran at 2026-12-21 15:59 UTC. No
database or software was downloaded for the scan.

Trivy detected one Python package target, 178 advisory matches across 13
packages: 6 critical, 73 high, 73 medium and 26 low. Package counts were
PyJWT 13, Werkzeug 6, aiohttp 52, cryptography 6, jupyter_server 6, notebook
1, paramiko 1, pillow 54, pip 6, requests 3, setuptools 3, starlette 7 and
tornado 20. The scanner report was written under `/tmp` and was not committed.
Trivy warned that third-party SBOM input can produce inaccurate vulnerability
detection, so these counts are local corroborating evidence, not a replacement
for the pip-audit report.

The earlier pip-audit report and Trivy both identify the same 13 package names,
but their advisory counts are not interchangeable:

| Package | pip-audit records | Trivy matches |
| --- | ---: | ---: |
| aiohttp | 87 | 52 |
| cryptography | 11 | 6 |
| jupyter-server | 13 | 6 |
| notebook | 1 | 1 |
| paramiko | 2 | 1 |
| pillow | 69 | 54 |
| pip | 12 | 6 |
| pyjwt | 17 | 13 |
| requests | 6 | 3 |
| setuptools | 5 | 3 |
| starlette | 14 | 7 |
| tornado | 29 | 20 |
| werkzeug | 11 | 6 |
| **Total records/matches** | **277** | **178** |

These runs used different scanners, advisory sources and scan times, and
Trivy warns about third-party SBOM accuracy. The repository does not retain the
raw pip-audit JSON needed to compare advisory IDs directly. A lower Trivy count
is therefore not evidence that the other records were remediated or are false
positives; the dependency-security gate remains open.

After adding declared license metadata, the same offline Trivy invocation
reported one Python target, the same 178 vulnerability matches, and 178 license
findings (5 high, 3 medium, 163 low and 7 without a severity). These are
scanner findings requiring license review, not a compliance determination.
The final report was written to `/tmp/dataforge-sbom-purl-license-scan.json`.
The enrichment CLI was also run against a temporary copy of the checked-in
SBOM from the existing `.venv`; parsed output was identical (230 components,
230 PURLs, 178 license declarations). No source SBOM file was changed by this
reproducibility check.

The CLI now writes enriched JSON to a same-directory temporary file, flushes
and fsyncs it, preserves the destination mode, and uses atomic `os.replace`.
An in-process replace-failure test verifies the original SBOM bytes remain
unchanged and the temporary file is removed. The focused SBOM suite passes
6/6; this does not change scanner findings or license completeness.

## Exact-version license provenance guard (2026-12-22)

Review found that enrichment looked up the currently installed distribution by
name but did not compare its version to the CycloneDX component version before
copying license metadata. `_license_declaration` now returns no license data
when the installed version differs; PURL generation still uses the SBOM's
own name/version. A synthetic mismatch regression test passes. The focused SBOM
suite passes 7/7 and the complete DataForge unit suite passes 316/316;
`compileall` and `git diff --check` pass.

The checked-in SBOM was left unchanged. A read-only comparison found 190 of its
230 components absent from or version-mismatched with the current `.venv`.
Running the updated in-process enrichment against that document added no
licenses to its 52 undeclared components, because their exact distribution
versions are unavailable locally. This is an intentional fail-closed result;
it does not improve license coverage or establish a current SBOM. A matching
dependency environment and a fresh SBOM generation are still required to
refresh inventory metadata safely.

Reproduce the local scan without updating Trivy databases:

```sh
trivy sbom --scanners vuln,license --skip-db-update --skip-java-db-update --skip-version-check --no-progress --exit-code 0 --format json --output /tmp/dataforge-sbom-purl-license-scan.json SBOM.cdx.json
```

## Limits

- This scan uses the local Trivy database and is not a replacement for a fresh
  online `pip-audit`; that service did not return during the later audit
  attempt. The earlier pip-audit report remains the last completed pip-audit
  run.
- The finding counts are not compatibility-tested fix recommendations. No
  dependency was changed or installed.
- The SBOM has incomplete declared license metadata and unresolved scanner
  findings. The Trivy license result must not be read as a license compliance
  pass.

## Cached-database recheck (2026-12-22 16:30 +07)

Repeated the offline scan with the existing Trivy 0.74.0 cache using
`--skip-db-update --skip-java-db-update`. The cached vulnerability DB reports
`UpdatedAt=2026-12-20 19:07 UTC` and `NextUpdate=2026-12-21 19:07 UTC`, so it was
stale at this run. It again reported 178 vulnerability matches (6 critical,
73 high, 73 medium, 26 low) and 178 license findings (5 high, 3 medium, 163 low,
7 without severity) against the checked-in 230-component SBOM. Raw output was
kept at `/tmp/dataforge-sbom-purl-license-scan-current.json`. The repeat
confirms the earlier cached-scan result; it is not a fresh advisory scan,
license review, or remediation and does not close G06.

## Exact-version license metadata recheck (2026-12-22 16:34 +07)

The installed `.venv` was rechecked against the 230 SBOM component name/version
pairs. All 230 currently resolve to an installed distribution with the exact
SBOM version; this supersedes the earlier 190-absent-or-mismatched snapshot
recorded above, which described a different environment state. Among the 52
components with no SBOM license entry, 29 exact-version distributions declare
no usable short license value (`UNKNOWN`, empty, or equivalent), and 23 expose
full license text in the metadata `License` field with a corresponding local
license file. The enrichment helper intentionally does not infer a normalized
SPDX identifier from full text; applying it to a copy added zero entries and
left the source SBOM unchanged. The available license files provide review
material, but classification (especially multi-license NumPy/SciPy bundles)
still requires explicit license review. No SBOM edit or license conclusion was
made by this inventory check.

## Later bounded license-field preview (2026-12-22)

The license-text enrichment helper was subsequently extended to recognize a
small allowlist of standard grant signatures in exact-version distribution
license files, plus a version-specific PyGithub source-header exception. A
later adversarial review found that files can list bundled third-party grants;
the helper now fails closed if a file or multiple distribution license files
yield distinct grants, or if bundled/vendor markers are present. Its current
in-memory preview identifies 48 additional primary declarations and brings
the field count from 178 to 226/230. Four remain ambiguous because their
exact-version license files contain bundled or distinct grants:
`jupyterlab_widgets`, `numpy`, `pandas`, and `scipy`.
The checked-in SBOM still has 178 license-bearing components; it was not
rewritten. NumPy/SciPy and other bundled or multi-license distributions require
explicit review. This preview is not a complete license inventory or a
compliance pass; G06 license review remains open.
