# Dependency advisory provenance

This maps the vulnerable distributions reported by the local `pip-audit`
inventory to their shortest declared dependency path from a top-level runtime
requirement. Paths were derived from installed distribution metadata in the
repo-local Python 3.12 environment; optional dependency declarations may also
appear in those paths. This is provenance evidence, not proof that an upgrade
is compatible or that every declared optional integration is active.

| Vulnerable distribution | Declared path from top-level requirement |
| --- | --- |
| `aiohttp` | `mage-ai==0.9.81` |
| `cryptography` | `mage-ai==0.9.81` |
| `jupyter-server` | `mage-ai==0.9.81` |
| `notebook` | `mage-ai==0.9.81` → `great-expectations` |
| `paramiko` | `mage-ai==0.9.81` |
| `pillow` | `mage-ai==0.9.81` |
| `pip` | `mage-ai==0.9.81` → `setuptools` |
| `pyjwt` | `mage-ai==0.9.81` |
| `requests` | `mage-ai==0.9.81` |
| `setuptools` | `mage-ai==0.9.81` |
| `starlette` | `fastapi==0.115.12` |
| `tornado` | `mage-ai==0.9.81` |
| `werkzeug` | `mage-ai==0.9.81` |

The 2026-12-22 06:51 UTC advisory recheck recorded 278 findings across these 13
distributions, with one additional Pillow advisory relative to the 00:28 UTC
recheck. Most affected packages enter through the exact Mage pin; `starlette` enters
through the exact FastAPI pin. No constraints or installed versions were
changed from this mapping. A remediation still needs candidate version
selection, compatibility tests for Mage and the API, a fresh audit and a
regenerated SBOM.
