# Public P0 Ingestion

This runbook starts the approved public-source collection slice for the CarVox/Otoscope gate matrix.
It covers the launch seed ingestion for:

- NHTSA vPIC vehicle identity
- NHTSA recalls and complaints
- FuelEconomy.gov vehicle options/details
- EPA/FuelEconomy vehicle test-data CSV, filtered to the launch seed set

Run it from the project root:

```sh
npm run ingest:public-p0
```

The ingester writes auditable artifacts under `data/public-p0/`:

- `raw/` contains one source snapshot per request.
- `normalized/vehicle_identity_seed.json` contains the launch vehicle identity records.
- `normalized/safety_signals_seed.json` contains recall and complaint summaries.
- `normalized/epa_vehicle_test_data_seed.json` contains filtered EPA test-data rows.
- `source_manifest.json` records URLs, timestamps, counts, and hashes.
- `evidence/public_p0_gate_evidence.json` records the gate status for this ingestion slice.

## Product Gate Scope

This is a `PASS-LIMITED` public P0 slice. It is suitable for internal/admin validation and source-backed demos.
It is not yet a full customer-facing vehicle master or safety-signal product.

Before broader product use, complete:

- Model-name normalization checks across vPIC, NHTSA safety endpoints, FuelEconomy.gov, and EPA labels.
- Accuracy sampling against source responses.
- Scheduled refresh cadence and stale-data suppression.
- Expansion beyond the launch seed set.
