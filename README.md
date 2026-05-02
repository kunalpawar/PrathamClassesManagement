# Pratham Classes Management - Databricks Asset Bundle

This repository contains a sample Databricks asset bundle for a Python wheel package that provides a genetic logic transformation and injection workflow.

## What is included

- `pyproject.toml`: package metadata and build configuration
- `src/pratham_classes_transform/`: Python package source
- `databricks/asset_bundle/manifest.json`: asset bundle metadata
- `databricks/deploy_asset.py`: upload/build helper for Databricks

## Usage

1. Build the wheel:
   ```bash
   python -m pip install --upgrade build
   python -m build
   ```
2. Upload the wheel to Databricks DBFS or install it in a cluster.
3. Use `pratham_classes_transform.inject_transformation` from Databricks notebooks.
