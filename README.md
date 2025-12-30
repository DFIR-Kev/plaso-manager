# OSDFIR / Timesketch PoC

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

## S3 Artifact Mirroring

Use the `sync-s3` command to mirror the Velociraptor acquisition bucket locally before running the pipelines:

```bash
python -m processing.cli sync-s3 \
  --env-file .timesketch_env \
  --bucket fcishare \
  --prefix users/kaseya/incoming/velo \
  --destination /mnt/timesketch_data/aws_sync
```

The watcher preserves the full prefix structure (e.g., `users/kaseya/incoming/velo/p2acquisitions`) under `/mnt/timesketch_data/aws_sync`, so the Linux and Windows pipelines can operate entirely from the local filesystem. Rerun the sync periodically (e.g., a few times per day) to pull down new acquisitions. Use `--prune` to remove files that no longer exist in S3 if desired.
