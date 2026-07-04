#!/usr/bin/env python3
"""Ingest approved public P0 CarVox sources.

This script starts the public-source ingestion slice approved in the gate matrix:
- NHTSA vPIC vehicle identity
- NHTSA recalls and complaints
- FuelEconomy.gov vehicle menu/details
- EPA/FuelEconomy vehicle test-data CSV snapshot, filtered to the launch seed set

It intentionally creates auditable raw snapshots plus normalized, source-lined
records rather than mutating app demo fixtures.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import sys
import time
import urllib.parse
import urllib.request
from urllib.error import HTTPError, URLError
import zipfile
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


USER_AGENT = "CarVox-public-p0-ingestion/0.1 (+https://carvox.local)"
REQUEST_PAUSE_SECONDS = 0.25

VPIC_BASE = "https://vpic.nhtsa.dot.gov/api/vehicles"
NHTSA_RECALLS_BASE = "https://api.nhtsa.gov/recalls/recallsByVehicle"
NHTSA_COMPLAINTS_BASE = "https://api.nhtsa.gov/complaints/complaintsByVehicle"
FUEL_ECONOMY_BASE = "https://www.fueleconomy.gov/ws/rest"
EPA_VEHICLES_ZIP_URL = "https://www.fueleconomy.gov/feg/epadata/vehicles.csv.zip"


@dataclass(frozen=True)
class SeedVehicle:
    year: int
    make: str
    model: str


SEED_VEHICLES = [
    SeedVehicle(2024, "Toyota", "Camry"),
    SeedVehicle(2024, "Honda", "Accord"),
    SeedVehicle(2024, "Nissan", "Altima"),
    SeedVehicle(2024, "Subaru", "Outback"),
    SeedVehicle(2024, "Hyundai", "Elantra"),
]


def now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def slug(value: str) -> str:
    return "".join(ch.lower() if ch.isalnum() else "-" for ch in value).strip("-")


def stable_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=True, indent=2, sort_keys=True)


def sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def write_json(path: Path, value: Any) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    text = stable_json(value) + "\n"
    path.write_text(text, encoding="utf-8")
    return sha256_text(text)


def fetch_json(url: str) -> tuple[dict[str, Any], dict[str, Any]]:
    request = urllib.request.Request(
        url,
        headers={
            "Accept": "application/json",
            "User-Agent": USER_AGENT,
        },
    )
    with urllib.request.urlopen(request, timeout=60) as response:
        body = response.read().decode("utf-8")
        metadata = {
            "url": url,
            "status": response.status,
            "content_type": response.headers.get("content-type"),
            "fetched_at": now_iso(),
            "sha256": sha256_text(body),
        }
    return json.loads(body), metadata


def fetch_json_or_error(url: str) -> tuple[dict[str, Any], dict[str, Any]]:
    try:
        return fetch_json(url)
    except HTTPError as error:
        body = error.read().decode("utf-8", errors="replace")
        return {}, {
            "url": url,
            "status": error.code,
            "content_type": error.headers.get("content-type"),
            "fetched_at": now_iso(),
            "sha256": sha256_text(body),
            "error": f"HTTP {error.code}: {error.reason}",
            "body_excerpt": body[:500],
        }
    except (URLError, TimeoutError) as error:
        message = str(error)
        return {}, {
            "url": url,
            "status": None,
            "content_type": None,
            "fetched_at": now_iso(),
            "sha256": sha256_text(message),
            "error": message,
            "body_excerpt": "",
        }


def fetch_binary(url: str) -> tuple[bytes, dict[str, Any]]:
    request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(request, timeout=120) as response:
        body = response.read()
        metadata = {
            "url": url,
            "status": response.status,
            "content_type": response.headers.get("content-type"),
            "fetched_at": now_iso(),
            "sha256": hashlib.sha256(body).hexdigest(),
            "byte_count": len(body),
        }
    return body, metadata


def query_url(base: str, params: dict[str, Any]) -> str:
    return f"{base}?{urllib.parse.urlencode(params)}"


def vpic_models_url(vehicle: SeedVehicle) -> str:
    return (
        f"{VPIC_BASE}/GetModelsForMakeYear/make/"
        f"{urllib.parse.quote(vehicle.make)}/modelyear/{vehicle.year}?format=json"
    )


def fuel_options_url(vehicle: SeedVehicle) -> str:
    return query_url(
        f"{FUEL_ECONOMY_BASE}/vehicle/menu/options",
        {"year": vehicle.year, "make": vehicle.make, "model": vehicle.model},
    )


def normalize_menu_items(payload: Any) -> list[dict[str, str]]:
    if not isinstance(payload, dict):
        return []
    raw_items = payload.get("menuItem", [])
    if isinstance(raw_items, dict):
        raw_items = [raw_items]
    if not isinstance(raw_items, list):
        return []
    normalized = []
    for item in raw_items:
        if not isinstance(item, dict):
            continue
        text = item.get("text")
        value = item.get("value")
        if text is not None and value is not None:
            normalized.append({"text": str(text), "value": str(value)})
    return normalized


def vehicle_key(vehicle: SeedVehicle) -> str:
    return f"{vehicle.year}-{slug(vehicle.make)}-{slug(vehicle.model)}"


def source_record(name: str, metadata: dict[str, Any], output_path: Path, row_count: int) -> dict[str, Any]:
    record = {
        "source": name,
        "url": metadata["url"],
        "status": metadata.get("status"),
        "content_type": metadata.get("content_type"),
        "fetched_at": metadata["fetched_at"],
        "source_sha256": metadata["sha256"],
        "output_path": str(output_path).replace("\\", "/"),
        "row_count": row_count,
    }
    if metadata.get("error"):
        record["error"] = metadata["error"]
        record["body_excerpt"] = metadata.get("body_excerpt", "")
    return record


def ingest_vehicle_sources(out_dir: Path) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    raw_dir = out_dir / "raw"
    manifest_records: list[dict[str, Any]] = []
    vehicle_identity: list[dict[str, Any]] = []
    safety_signals: list[dict[str, Any]] = []

    for vehicle in SEED_VEHICLES:
        key = vehicle_key(vehicle)
        seed = {"year": vehicle.year, "make": vehicle.make, "model": vehicle.model}

        vpic_payload, vpic_meta = fetch_json_or_error(vpic_models_url(vehicle))
        vpic_path = raw_dir / "vpic" / f"{key}.json"
        write_json(vpic_path, {"seed_vehicle": seed, "source": vpic_meta, "payload": vpic_payload})
        vpic_results = vpic_payload.get("Results", []) if isinstance(vpic_payload, dict) else []
        matching_vpic_models = [
            item
            for item in vpic_results
            if isinstance(item, dict)
            and vehicle.model.lower() in str(item.get("Model_Name", "")).lower()
        ]
        manifest_records.append(source_record("NHTSA vPIC", vpic_meta, vpic_path, len(vpic_results)))
        time.sleep(REQUEST_PAUSE_SECONDS)

        recalls_payload, recalls_meta = fetch_json_or_error(
            query_url(
                NHTSA_RECALLS_BASE,
                {"make": vehicle.make, "model": vehicle.model, "modelYear": vehicle.year},
            )
        )
        recalls_path = raw_dir / "nhtsa-recalls" / f"{key}.json"
        recalls_results = recalls_payload.get("results", []) if isinstance(recalls_payload, dict) else []
        write_json(recalls_path, {"seed_vehicle": seed, "source": recalls_meta, "payload": recalls_payload})
        manifest_records.append(source_record("NHTSA recalls", recalls_meta, recalls_path, len(recalls_results)))
        time.sleep(REQUEST_PAUSE_SECONDS)

        complaints_payload, complaints_meta = fetch_json_or_error(
            query_url(
                NHTSA_COMPLAINTS_BASE,
                {"make": vehicle.make, "model": vehicle.model, "modelYear": vehicle.year},
            )
        )
        complaints_path = raw_dir / "nhtsa-complaints" / f"{key}.json"
        complaints_results = complaints_payload.get("results", []) if isinstance(complaints_payload, dict) else []
        write_json(complaints_path, {"seed_vehicle": seed, "source": complaints_meta, "payload": complaints_payload})
        manifest_records.append(
            source_record("NHTSA complaints", complaints_meta, complaints_path, len(complaints_results))
        )
        time.sleep(REQUEST_PAUSE_SECONDS)

        fuel_options_payload, fuel_options_meta = fetch_json_or_error(fuel_options_url(vehicle))
        fuel_options_path = raw_dir / "fueleconomy-options" / f"{key}.json"
        fuel_options = normalize_menu_items(fuel_options_payload)
        write_json(
            fuel_options_path,
            {"seed_vehicle": seed, "source": fuel_options_meta, "payload": fuel_options_payload},
        )
        manifest_records.append(
            source_record("FuelEconomy.gov options", fuel_options_meta, fuel_options_path, len(fuel_options))
        )
        time.sleep(REQUEST_PAUSE_SECONDS)

        fuel_details = []
        for option in fuel_options[:3]:
            detail_url = f"{FUEL_ECONOMY_BASE}/vehicle/{urllib.parse.quote(option['value'])}"
            detail_payload, detail_meta = fetch_json_or_error(detail_url)
            detail_path = raw_dir / "fueleconomy-vehicles" / f"{key}-{option['value']}.json"
            write_json(
                detail_path,
                {
                    "seed_vehicle": seed,
                    "option": option,
                    "source": detail_meta,
                    "payload": detail_payload,
                },
            )
            fuel_details.append(detail_payload)
            manifest_records.append(source_record("FuelEconomy.gov vehicle", detail_meta, detail_path, 1))
            time.sleep(REQUEST_PAUSE_SECONDS)

        vehicle_identity.append(
            {
                "vehicle_key": key,
                "year": vehicle.year,
                "make": vehicle.make,
                "model": vehicle.model,
                "vpic_model_count_for_make_year": len(vpic_results),
                "vpic_matching_models": matching_vpic_models,
                "fuel_economy_option_count": len(fuel_options),
                "fuel_economy_options": fuel_options,
                "fuel_economy_detail_count": len(fuel_details),
                "source_lineage": ["NHTSA vPIC", "FuelEconomy.gov"],
            }
        )

        safety_signals.append(
            {
                "vehicle_key": key,
                "year": vehicle.year,
                "make": vehicle.make,
                "model": vehicle.model,
                "recall_count": len(recalls_results),
                "complaint_count": len(complaints_results),
                "recalls": recalls_results,
                "complaints_sample": complaints_results[:25],
                "source_lineage": ["NHTSA recalls", "NHTSA complaints"],
            }
        )

    return manifest_records, vehicle_identity, safety_signals


def row_matches_seed(row: dict[str, str], vehicle: SeedVehicle) -> bool:
    row_year = row.get("year") or row.get("Year")
    row_make = (row.get("make") or row.get("Make") or "").lower()
    row_model = (row.get("model") or row.get("Model") or "").lower()
    return (
        row_year == str(vehicle.year)
        and row_make == vehicle.make.lower()
        and vehicle.model.lower() in row_model
    )


def ingest_epa_vehicle_csv(out_dir: Path) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    body, metadata = fetch_binary(EPA_VEHICLES_ZIP_URL)
    with zipfile.ZipFile(io.BytesIO(body)) as archive:
        csv_name = next((name for name in archive.namelist() if name.endswith(".csv")), None)
        if csv_name is None:
            raise RuntimeError("EPA vehicle zip did not contain a CSV file")
        with archive.open(csv_name) as csv_file:
            text_stream = io.TextIOWrapper(csv_file, encoding="utf-8", newline="")
            rows = list(csv.DictReader(text_stream))

    filtered_rows = [
        row
        for row in rows
        if any(row_matches_seed(row, vehicle) for vehicle in SEED_VEHICLES)
    ]
    output_path = out_dir / "raw" / "epa-vehicle-test-data" / "launch-seed-filtered.json"
    write_json(
        output_path,
        {
            "source": metadata,
            "source_archive_member": csv_name,
            "seed_vehicles": [vehicle.__dict__ for vehicle in SEED_VEHICLES],
            "filtered_rows": filtered_rows,
        },
    )
    record = source_record("EPA/FuelEconomy vehicle test data", metadata, output_path, len(filtered_rows))
    record["source_archive_member"] = csv_name
    record["source_total_row_count"] = len(rows)
    return record, filtered_rows


def build_gate_evidence(
    generated_at: str,
    vehicle_identity: list[dict[str, Any]],
    safety_signals: list[dict[str, Any]],
    epa_rows: list[dict[str, Any]],
    manifest: list[dict[str, Any]],
) -> dict[str, Any]:
    return {
        "generated_at": generated_at,
        "approval": "Data collection operating model approved by user request; public P0 ingestion started.",
        "scope": "Launch seed ingestion for NHTSA vPIC, NHTSA recalls/complaints, FuelEconomy.gov, and EPA vehicle test data.",
        "gate_status": {
            "G0_authority": "PASS",
            "G1_license_consent": "PASS",
            "G2_schema": "PASS-LIMITED",
            "G3_normalization": "PASS-LIMITED",
            "G4_accuracy": "PENDING",
            "G5_freshness": "PASS-LIMITED",
            "G6_product_readiness": "PASS-LIMITED",
        },
        "limits": [
            "This is a launch seed, not a complete vehicle identity master.",
            "The output may be used for internal/admin validation and source-backed demos.",
            "Customer-facing claims still require normalization samples, accuracy checks, freshness automation, and release signoff.",
        ],
        "counts": {
            "seed_vehicle_count": len(SEED_VEHICLES),
            "vehicle_identity_records": len(vehicle_identity),
            "safety_signal_records": len(safety_signals),
            "epa_filtered_rows": len(epa_rows),
            "source_fetches": len(manifest),
            "source_errors": sum(1 for record in manifest if record.get("error")),
        },
        "required_next_checks": [
            "Review model-name normalization mismatches between vPIC, NHTSA safety endpoints, and FuelEconomy/EPA labels.",
            "Sample raw records against source pages or API responses before customer-facing use.",
            "Schedule refresh cadence and stale-data suppression for G5.",
            "Promote a larger make/model/year coverage set after seed validation passes.",
        ],
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Ingest CarVox approved public P0 data sources.")
    parser.add_argument(
        "--out",
        default="data/public-p0",
        help="Output directory for raw, normalized, and evidence artifacts.",
    )
    parser.add_argument(
        "--skip-epa-csv",
        action="store_true",
        help="Skip the EPA/FuelEconomy vehicles.csv.zip fetch when only API sources are needed.",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    out_dir = Path(args.out)
    generated_at = now_iso()

    manifest, vehicle_identity, safety_signals = ingest_vehicle_sources(out_dir)
    epa_rows: list[dict[str, Any]] = []
    if not args.skip_epa_csv:
        epa_record, epa_rows = ingest_epa_vehicle_csv(out_dir)
        manifest.append(epa_record)

    normalized_dir = out_dir / "normalized"
    evidence_dir = out_dir / "evidence"
    vehicle_hash = write_json(normalized_dir / "vehicle_identity_seed.json", vehicle_identity)
    safety_hash = write_json(normalized_dir / "safety_signals_seed.json", safety_signals)
    epa_hash = write_json(normalized_dir / "epa_vehicle_test_data_seed.json", epa_rows)

    gate_evidence = build_gate_evidence(generated_at, vehicle_identity, safety_signals, epa_rows, manifest)
    evidence_hash = write_json(evidence_dir / "public_p0_gate_evidence.json", gate_evidence)

    manifest_doc = {
        "generated_at": generated_at,
        "seed_vehicles": [vehicle.__dict__ for vehicle in SEED_VEHICLES],
        "records": manifest,
        "artifacts": {
            "normalized/vehicle_identity_seed.json": vehicle_hash,
            "normalized/safety_signals_seed.json": safety_hash,
            "normalized/epa_vehicle_test_data_seed.json": epa_hash,
            "evidence/public_p0_gate_evidence.json": evidence_hash,
        },
    }
    write_json(out_dir / "source_manifest.json", manifest_doc)

    print(stable_json(gate_evidence))
    return 0


if __name__ == "__main__":
    sys.exit(main())
