# TITAN research implementation, Revision 25

The controlling manual is TITAN_MOMENTUM_Master_SOP_V3_0_Revision1_ProjectSource_2026_11_05.pdf, dated 5 November 2026. It supersedes older scoring contracts. Any change to a research rule requires separate evidence and approval. This work leaves schedules and previously issued decisions unchanged.

## Scan and archive

The morning job uses the last trading session for prices and today's effective instrument evidence. Evening prices belong to the current session. Evening permissions are for the next trading session. A REUSED morning record can use the previous EOD copy only when its receipt time, SHA-256, date and file validation agree. A local mismatch blocks that substitution.

Keep the full archive. The Python calculation engine evaluates a trailing 60-session window. It may recompute that window in the morning. Its output and Route 8 use the same adjusted observations within a scan. There is no model request or scheduled task in this implementation. The archive lookup, scan date and recorded source availability must all be consistent. Replays are retrospective.

## Evidence boundary

Use the existing private processed store. Do not publish review data or commit the issuer inputs. The dated R19 reference and dated 16 December BSE delivery evidence are checked against their approved file hashes. Each is withheld before its own availability. A missing input leaves a visible gap. The reference is an industry taxonomy. Index membership, benchmark, price comparisons, operating fit and trading permission are separate facts.

The optional files sop_v3_route8_inputs.json and sop_v3_coverage_inputs.json use the payload and sha256 envelope written by titan.pipeline.route8_state.write. A hash verifies consistency. Source authenticity, permissions and distribution rights must be verified independently by the producer. Every timestamp requires a UTC offset. Reject retrospective or future items on the live path.

* The Route 8 feed identifies day and as_of, with retrospective_only false. Dated classifications bind each ISIN to its complete accepted path. An optional classification_delta requires both exchange change reports, matching the approved reference hash and covering the entire interval. A change opens a review. Absence of either report never establishes continuity. Never assume these feeds are available.
* Optional peer_profiles identify session, ISIN, basic_industry code, product, business_model, customer and driver. The issuer facts carry a separate hash and a source URL, publication and availability receipts. If used, comparable sales must share the same quarter, currency, reporting unit and basis. Profile fit precedes scale. The dated BSE Mktcap and reported turnover are proxies for screening. These tie-breaks are implementation choices. They cannot establish business fit or direction. An incompatible product or business model disqualifies a documented pair. Keep distinct issuer identities.
* Compare aligned 1-, 3- and 5-session changes, retaining 20-session context when available. For serious cases, review one to three closest peers, results, company versus sector, competing explanations and relevant events. A reviewed operating comparison requires the exact input key and dated result receipts. Reopen after a change. Withholds require reasons and reopening conditions. Conservative operational gates may keep additional names on hold.
* The coverage feed accepts streams for company events, ownership, broker research and structural events. Each report needs publisher, time range, count, entries, source URL, retrieval time and report hash. Include the previous successful end and an overlapping window when available. The tests provide example records. Supplements alone cannot certify market-wide completion. Broker notes require an authorised source. Only research excerpts and references should be retained.
* Deal sides are separate by exchange. Never infer direction from a transaction side or divide a BSE trade by NSE volume. Instrument lookup is advisory only. Verify trade eligibility, ISIN, series, restrictions and effective dates separately. Missing evidence remains Unknown.
* Keep the full filing queue. Current collection uses bounded body retrieval. Avoid backfilling historical filings. The pipeline produces research observations. No automatic directional calls, ranked slots or capacity rejections are permitted.

## Handoff and validation

Start with sop_v3_review_index.json. Verify the retrieval map, all pages and the full digest with titan.pipeline.evidence_lookup. The independent evidence schema is 1.1.0 with typed Route 8 fields and evidence pins. The controlling SOP remains V3.0 Revision 1. Final ledger schema 1.0.0 remains separate. Never promote preliminary evidence to a final decision. Confirm effective permissions, parent links, reviews and cutoffs.

Reconcile raw, duplicate, unique, routine, assessed and pending counts independently of candidate counts. A missing pre-open publication keeps independent movers while performance is N/A. Separate unissued, late and retrospective cohorts. Freeze baselines before outcomes. Leave unknowns explicit in weekly review.

Run python -m pytest -q. Additional private tests require TITAN_IDENTITY_FIXTURES and TITAN_REPLAY_ROOT. Verify manifests, dated inputs, output JSON, archive readback and accessible PDF links in isolation. Only a separately authorised release may change production. Do not change schedules or existing forecasts as part of validation.
