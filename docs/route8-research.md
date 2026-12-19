# Route 8 research integration

The morning and evening discovery paths call the same Python adapter. It uses the signal session selected by the existing calendar and validated EOD loader. Indicator formulas, schedules, permissions and ranking logic are unchanged. There is no model invocation, collector, network fetch or additional job in this adapter.

## Evidence contract

Place the approved private lookup in `processed/sop_v3_route8_reference.json` in a research workspace. Its SHA-256 and evidence timestamp are checked before use. This pinned reference is historical. Its contents alone cannot establish current validity. Unmapped ISINs, conflicting codes and unverified adjustments remain visible as gaps. Keep revisions immutable. Review any replacement master and update the expected hash in version control.

The optional `processed/sop_v3_route8_inputs.json` is an upstream reviewed evidence export. The code checks receipt structure, times, source domains for classifications, dates and relationships. The upstream reviewer must verify the cited source bytes and substance. A self-checksum alone cannot certify a third party. Use `route8_state.write(path, payload)` to create the SHA-256 envelope. The unit test's review fixture illustrates the schema with synthetic values.

- Include ISO `day` for the completed price session, offset-aware `as_of` and `retrospective_only`. Current scans reject retrospective feeds. Each receipt needs an HTTPS `url`, lower-case hex `sha256`, `published` and completed `available` timestamp.
- `classifications[isin]` contains the receipt, `exchange`, `isin`, `day`, `verified` and the eight code/name fields in `path`. The path must match the accepted lookup. The research engine also supports validated staged issuer profiles. A changed path requires review.
- `indices[day][UPPERCASE_NAME]` holds a receipt with the exact `day` and positive `close`. The adapter prefers checked exchange prices and withholds conflicts. Index selection is independent of index membership. The Forest Materials group is a labelled median excluding the issuer.
- `reviews[isin]` binds to that row's `key` in the context, `isin` and `day`. Include a receipt and `reason`. A `withhold` decision needs a `reopen_on` condition. For `reviewed`, supply `company_vs_sector`, `period_confirmed`, `quarter_end` and `results` for the subject and each selected peer. Each result includes a receipt, `isin`, `fit`, `quarter_end`, `currency_unit` of INR crore, numeric `sales` and `net`, and a standalone or consolidated `basis` with initial capital. A reviewer confirms period relevance and comparability. A price screen cannot establish causality.
- `cues` holds receipts for policy, commodity, fx, overseas, peer_results and sector_leadership. Each needs `from`, `through`, `continuous`, `scope` and `finding`. The common watermark is the earliest verified end. Gaps and early cutoffs remain explicit.

## Outputs and checks

The compact digest's `route8` field holds status, counts, coverage, market context and a checksum pointer. Verify the entire referenced file before using `route8_state.read(path)` to access rows by ISIN. The latest context is a research output. Retain immutable copies for audit. Context from a different session never supplies a new review. Existing event or access holds still govern the decision record.

Use `python -m unittest discover -s tests -p 'test_route8_incremental.py'` in the project environment. The fixtures cover an ordinary scan, morning repeat, calendar rollover, correction, unverified and positive controls. A synthetic complete case tests the gate only. Run the full repository suite and a scheduled-input shadow check before considering deployment.
