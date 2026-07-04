# CarVox P0 Data Mining

Public-source P0 data mining artifacts for the CarVox/Otoscope data collection model.

This repository currently contains the approved `PASS-LIMITED` launch seed ingestion for:

- NHTSA vPIC vehicle identity
- NHTSA recalls and complaints
- FuelEconomy.gov vehicle options/details
- EPA/FuelEconomy vehicle test-data CSV, filtered to the launch seed set

Run ingestion:

```sh
npm run ingest:public-p0
```

Generated outputs land in `data/public-p0/`:

- `raw/` source snapshots
- `normalized/` source-lined normalized seed files
- `evidence/public_p0_gate_evidence.json`
- `source_manifest.json`

This is not a full production vehicle master yet. It is a source-backed launch seed suitable for internal/admin validation and demos while G4 accuracy sampling, G5 refresh automation, and release signoff remain pending.
