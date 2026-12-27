# AWS API evaluation

**Status: `NOT_APPLICABLE` (checked 27 Dec 2026).**

DataForge's application and pipeline code do not call AWS APIs. A repository
search found no direct AWS SDK/client imports, S3 client construction, AWS endpoint
requests, or direct AWS SDK dependencies in the runtime requirements, scripts,
pipelines, loaders, exporters, transformers, or analytics server.

`io_config.yaml` is the Mage-generated IO profile template and contains
placeholder AWS/Redshift variables. `metadata.yaml` contains a commented
example `remote_variables_dir: s3://...`. Neither is referenced by the current
DataForge pipeline code as an active AWS operation. A test-only AWS secret
string in `tests/test_retraining_exporter_contract.py` verifies redaction; it
does not create a client or make a request.

No AWS credentials, endpoint, emulator, or AWS integration was configured or
used. The local AWS emulator evaluation instructions therefore do not apply;
this status is not evidence of AWS compatibility, security, persistence, or
production behavior.
