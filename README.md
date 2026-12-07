# PPDB Cloud Functions

This repository contains [Google Cloud Run](https://cloud.google.com/functions) functions for the Rubin Observatory's Prompt Products Database (PPDB) along with related scripts and configuration files.

## GitHub Actions deployments

To deploy all workloads, select **Dev - Deploy All Workloads**, **Int - Deploy All Workloads**, or **Prod - Deploy All Workloads** in the Actions tab and choose **Run workflow** with the desired branch or tag.

Each workflow runs all of the workload deployment jobs in parallel, subject to runner availability and the existing GitHub environment approval rules. A failed deployment does not cancel the other deployments; check every job before retrying any failed workloads individually.

The [stage_chunk](./stage_chunk) function stages a replica chunk in BigQuery when a message for it arrives on the `stage-chunk-topic` Pub/Sub topic. It uses `ChunkStager` from [dax_ppdb](https://github.com/lsst/dax_ppdb), which loads the chunk's Parquet files from Google Cloud Storage (GCS) with BigQuery load jobs and copies them into the staging tables in one transaction.

## Locking Python dependencies

Every function contains a `pyproject.toml` file that specifies dependencies and version constraints for that function.
Specific versions of all of these dependencies and all of their transitive dependencies are locked by [uv](https://docs.astral.sh/uv/) and written to a `uv.lock` file in each function's directory.
Google Cloud Function knows about `uv` and this lockfile and will install the versions of all deps specified in this file.
These lockfiles should always be committed and pushed to the repo.

Any time you want to upgrade dependencies to their latest compatible versions, or if you want to change a dependency's version (like when you point `dax_ppdb` at a different ref), make sure you have `uv` installed, and run `make update` from the root of this repo.
This will run `uv` to update and lock all dependencies.
It will also update the version of `uv` itself anywhere it is specified, like in `Dockerfile`s and `pyproject.toml`s.
