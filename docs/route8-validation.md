# Route 8 research validation, Revision 24

This branch is for isolated Python verification. It does not change download times, collectors, forecasts, production jobs or trading permissions.

## Selecting original inputs

* Only two simultaneous version 1 NSE packages can qualify for the duplicate check. Both must pass normal archive validation. Every required byte must match, and only one copy may add the verified corporate action feed. A maximum of eight extra paired reads is permitted. Any unresolved conflict blocks that session. No retry loop is added.
* At most one unambiguous, cutoff-eligible core supplement supplies the saved index, delivery and special-session evidence. The ordinary window excludes the special session. Any price discontinuity needs both legs of the previous-close chain or an independently verified adjustment.
* The BSE action window can establish the absence of a relevant event within the review window. A missing, affected or unverifiable record cannot supply an adjustment by inference. A browser delivery receipt without HTTP status requires the correct acquisition method, date, source, timestamp, archive and member lengths, checksum and validated contents. Explicit non-200 responses fail. Volumes are reconciled by scrip.
* The one reviewed exception, the original 16 December delivery ZIP, is optional. In an isolated copy only, supply the pinned recovery receipt as processed/sop_v3_route8_delivery_2026-12-16.json. The loader checks its availability and digest, rejects conflicts and never publishes this input. This branch supplies no issuer data or production lookup.

## Incremental review

The audit context separates unique ISINs with changed or conflicting paths, those outside the accepted reference, and existing paths awaiting confirmation. Only the first two groups need new or changed classifications investigated. Reconcile the last group against a dated verified source. Keep every approved resolution and alternative path in the original master. Do not promote a historical lookup to current evidence.

Use the existing Python test environment and run `python -m pytest -q`. A replay must use exchange records available by the actual cutoff, a separate scratch root, and the appropriate historical reference pin. The reference completed after the 18 December evening cutoff is retrospective only for those scans. Earlier references in the private validation package are test fixtures. The frozen digest, production sessions and other routes remain independent.

A complete price screen alone cannot close Route 8. Confirm company and peer results, comparability, sector leadership and external cues up to the scheduled cutoff. Keep unresolved identities and withheld cases visible. Do not carry a prior session’s withholdings into a new session automatically.
