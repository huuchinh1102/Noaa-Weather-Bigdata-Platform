# Contributing

Thank you for contributing to the **NOAA Global Weather & Extreme-Event Lakehouse Platform**. Please follow the workflow and engineering standards below so changes stay consistent across Kubernetes manifests, Spark jobs, and Trino serving queries.

## Branching Workflow

- Do **not** push directly to `main`.
- Create a focused branch from `main` using one of the prefixes below:
  - `feat/<short-description>` — new pipeline jobs, serving queries, or infrastructure manifests
  - `fix/<short-description>` — bug fixes or resource tuning
  - `docs/<short-description>` — documentation, diagrams, or benchmark reports

## Engineering Contracts

All pipeline changes must adhere to the repository specifications:

- [docs/INTERFACE_CONTRACT.md](docs/INTERFACE_CONTRACT.md) — software versions, S3A bucket paths, Iceberg table schemas, and anomaly/extreme-event formulas
- [docs/data_cleaning_policy.md](docs/data_cleaning_policy.md) — NOAA composite field parsing, missing sentinels, QC flags, and physical sanity bounds

## Validation Before Opening a Pull Request

Run unit tests and lightweight smoke benchmarks locally before requesting a review:

```bash
# Unit tests for NOAA parsers, QC rules & spatial helpers
pytest tests/

# End-to-end smoke validation on the Kind cluster (no full 50 GB scan required)
bash benchmarks/01_storage_comparison.sh --smoke
bash benchmarks/05_fault_tolerance_test.sh --smoke
```

## Pull Request Checklist

- [ ] Changes are scoped to a single concern and follow existing naming and directory conventions.
- [ ] All schema, bucket path, or query updates match [docs/INTERFACE_CONTRACT.md](docs/INTERFACE_CONTRACT.md).
- [ ] Relative links and chart paths in documentation resolve cleanly.
- [ ] At least one teammate has reviewed and approved the Pull Request before merging into `main`.
