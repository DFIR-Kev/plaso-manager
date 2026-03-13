# OSDFIR / Timesketch PoC

## Source Of Truth Scope

This repository is the source of truth for data processing and ingestion workflows.

- `processing/` pipeline code and automation
- Ingestion/parsing workflow docs
- Pipeline-specific scripts and execution patterns

Infrastructure/Fleet/Helm source of truth lives in `https://github.com/DFIR-Kev/osdfir-fci`.

## Working Branch

- `prod-prep-20260313`

## Integration With osdfir-fci

How pipeline and infrastructure must stay in sync is defined in:

- `docs/osdfir-fci-integration-contract.md`

Use this contract to keep data delivery to Timesketch/OpenSearch aligned with deployment expectations.

This project deploys a complete **Open Source Digital Forensics and Incident Response (OSDFIR)** infrastructure on a local Kubernetes (K3s) cluster. It integrates Timesketch, OpenRelik, and Hashr, powered by a GPU-accelerated Ollama instance for LLM capabilities.

## Architecture Overview

The deployment is distributed across 3 nodes to optimize performance and resource usage:

* **Orchestrator Node (`dal1fr-timesketch0`)**:
  * Hosts the databases (Postgres, Redis).
  * Runs the Timesketch Frontend and Nginx.
  * **Ollama (GPU)**: Runs natively on Docker (outside K8s) to utilize the RTX 5090, linked back to the cluster via a Service.
* **Core Node (`dal1fr-timesketch1`)**:
  * Dedicated to the **OpenSearch** cluster (heavy I/O and memory).
* **Support Node (`dal1fr-timesketch2`)**:
  * Runs the scalable OpenRelik workers (Plaso, Hayabusa, Yara, etc.).
  * Runs the OpenRelik API and Frontend.

## Access Points

| Service | URL | Description |
|---------|-----|-------------|
| **Timesketch** | <https://timesketch.fcilabs.com/> | Collaborative forensic timeline analysis. |
| **OpenRelik** | <https://openrelik.fcilabs.com/> | Artifact processing pipeline and workflow manager. |
| **Rancher** | <https://rancher.fcilabs.com/> | Kubernetes cluster management dashboard. |

*Note: Services are accessible via SSL-enabled domain names.*

## Deployment

For detailed installation instructions, setup steps, and configuration guides, please refer to:

👉 **[DEPLOYMENT GUIDE](deploy.md)**

## Quick Tools

* **Credentials**: Run `./timesketch/k8s/get-osdfir-creds.sh` to reveal default passwords.
* **Config Updates**: Run `./timesketch/k8s/render-timesketch-configmap.sh` to apply changes to `timesketch.conf` and restart services.

## Artifact Sync & Coordination

All acquisition data is mirrored locally before processing. Run the `sync-s3` command (or let the cron jobs on `timesketch0` do it) to synchronize `s3://fcishare/users/kaseya/incoming/velo/` into `/mnt/timesketch_data/aws_sync`:

```bash
python -m processing.cli sync-s3 \
  --env-file .timesketch_env \
  --bucket fcishare \
  --prefix users/kaseya/incoming/velo \
  --destination /mnt/timesketch_data/aws_sync \
  --prune
```

The pipelines now read from the mirrored paths (`/mnt/timesketch_data/aws_sync/p2acquisitions` and `/mnt/timesketch_data/aws_sync/uacacquisitions`). Processing state/locks live under `/mnt/timesketch_data/state`, so multiple worker nodes can run concurrently without duplicating work.

## Manual Linux log2timeline fallback

The Linux pipeline exclusively uses `ptt.sh`. If PTT fails for a specific archive, rerun it manually with plain `log2timeline`:

```bash
python -m processing.cli linux-log2timeline /path/to/archive.zip --env-file .timesketch_env
```

This helper claims the archive, runs `log2timeline`, and uploads the resulting timeline via OpenSearch while keeping the same shared tracker.
