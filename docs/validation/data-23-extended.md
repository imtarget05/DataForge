# DATA-23 extended: block bad model, approver identity, independent process

This note records the open DATA-23 acceptance work.

## Block bad model quality

Model promotion must block low-quality models:

1. Temporal split: 156 training / 40 validation (observed)
2. Compare candidate against baseline using PR-AUC or equivalent metric
3. Promote only if candidate exceeds baseline by a defined margin
4. Rollback v2 → v1 if the promoted model fails production checks

Open work:
- Test blocking a model below quality threshold
- Verify approver identity before promotion
- Serving through an independent process (not the training process)

## Approver identity

Trusted approval identity is not yet established:
- API WSGI approval passed locally
- Real approver identity and authentication remain open
- Approval rotation and revocation remain open

## Independent process serving

The model must serve through an independent process:
- Separate from training
- With its own health checks
- With rollback capability
- With version pinning
