# Upstream Baseline

Primary upstream Mage AI checkout: workspace `.upstream/mage-ai`, commit `b60e69d3ab458802ec177511c70c0a961516970e`, Apache-2.0. The extension environment installed `mage-ai==0.9.81` under Python 3.12.13. Mage server and scheduler were observed running with local Redis at `127.0.0.1:6379`; the standalone pipeline CLI also executed in the installed Mage runtime.

No claim is made that this is an unmodified Mage deployment from the source checkout; the deliverable is an independent Mage-based pipeline project. This baseline does not include CDC, Kafka, warehouse DB or MLflow yet.
