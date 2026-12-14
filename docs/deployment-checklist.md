# Workspace deployment checklist

- Confirm Free Edition limits and access to Unity Catalog, serverless notebooks, Jobs and Lakeflow pipelines.
- Create isolated shopstream catalog/core schema and managed raw/events volumes. Upload seed CSVs. Do not use a shared production catalog.
- Import notebook source files with SQL/Python language matching each extension. Run setup, then notebooks 01–03. Verify Bronze rerun inserts zero new rows. Validate 13,228 valid Silver and 11,061 non-cancelled rows. Reconcile Gold revenue to local result 1,957,482.07.
- Inspect and publish a dashboard only with appropriate permissions. The combined dashboard requires notebook 06 and combined tables.
- Run event generator and Auto Loader using distinct checkpoint and schema locations. Run again after feed completes. On a fresh input directory and target, 1,500 rows expected; rerun without new files should not grow count. Test duplicate events in separate files and rescued data before trusting combined metrics.
- Create independent Lakeflow pipeline; validate stream and materialized views. Never count both ingestion demonstrations as separate inputs to the same metric.
- Create paused daily job; run manually before enabling schedule. Test a failed dependency and repair run.
- Keep the source data and checkpoint retention policy aligned with recovery goals. Do not delete checkpoints for routine retries. For cleanup, delete only the isolated demo job, pipeline and dashboard; drop the demo catalog only after checking it contains no needed data and explicitly confirming destructive deletion.

## Not tested locally

Databricks notebook SQL execution, managed volume creation, real Auto Loader ingestion, Delta version history, Lakeflow API and pipeline execution, Jobs API deployment, dashboard publishing, performance and latency. See local-validation.json for actual local checks.
