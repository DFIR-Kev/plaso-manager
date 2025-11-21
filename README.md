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
| **Timesketch** | <http://timesketch.10.19.160.54.sslip.io/> | Collaborative forensic timeline analysis. |
| **OpenRelik** | <https://openrelik.10.19.160.63.sslip.io/> | Artifact processing pipeline and workflow manager. |
| **Rancher** | <https://rancher.10.19.160.54.sslip.io/> | Kubernetes cluster management dashboard. |

*Note: URLs are based on `sslip.io` wildcard DNS resolving to the specific node IPs.*

## Deployment

For detailed installation instructions, setup steps, and configuration guides, please refer to:

👉 **[DEPLOYMENT GUIDE](deploy.md)**

## Quick Tools

* **Credentials**: Run `./timesketch/k8s/get-osdfir-creds.sh` to reveal default passwords.
* **Config Updates**: Run `./timesketch/k8s/render-timesketch-configmap.sh` to apply changes to `timesketch.conf` and restart services.
