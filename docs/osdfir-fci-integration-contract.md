# Integration Contract (plaso-manager <-> osdfir-fci)

This document defines how the pipeline repo integrates with the infrastructure repo.
It is the source of truth from the pipeline side.

## Repositories and responsibility

- Pipeline source of truth: `https://github.com/DFIR-Kev/plaso-manager`
- Infrastructure source of truth: `https://github.com/DFIR-Kev/osdfir-fci`

Pipeline owns:

- `processing/` code and ingestion workflows
- Pipeline execution behavior and upload flow
- Pipeline runtime documentation

Infrastructure owns:

- Fleet/Helm deployment topology
- SealedSecrets and cluster auth wiring
- Release/namespace naming and service exposure

## Integration boundary (no rogue coupling)

Pipeline must integrate through environment and API contracts only.
Do not hardcode infrastructure repository paths or Kubernetes resource assumptions in pipeline logic.

### Platform values pipeline depends on

- Timesketch:
  - `TS_TIMESKETCH_URL`
  - `TS_TIMESKETCH_TOKEN` (or supported auth alternatives)
- Secret injection guidance:
  - Set `TS_ENV_FILE=/secure/path/.timesketch_env` (or `.timesketch_env.local`) to load credentials from a restricted file.
  - Or inject `TS_TIMESKETCH_TOKEN` / `TS_TIMESKETCH_USERNAME` + `TS_TIMESKETCH_PASSWORD` / OpenSearch creds directly in process env.
- OpenSearch:
  - `TS_OPENSEARCH_HOST`, `TS_OPENSEARCH_PORT`
  - `TS_OPENSEARCH_USER`, `TS_OPENSEARCH_PASSWORD`
  - Optional SSL/cert vars as needed
- Redis (if queue/result features enabled):
  - Host/secret/key values passed via env config
- Custom mapping files (optional):
  - `TS_OPENSEARCH_MAPPINGS` (Plaso parser/output mapping, default resolves to repo-installed shared mapping)
  - `TS_LINUX_CUSTOM_UPLOAD_MAP` / `TS_LINUX_CUSTOM_INGEST_PREPROCESSOR`
  - `TS_WINDOWS_CUSTOM_UPLOAD_MAP` / `TS_WINDOWS_CUSTOM_INGEST_PREPROCESSOR`
  - `TS_MACOS_CUSTOM_UPLOAD_MAP` / `TS_MACOS_CUSTOM_INGEST_PREPROCESSOR`
  - `TS_HAYABUSA_CUSTOM_UPLOAD_MAP` / `TS_HAYABUSA_CUSTOM_INGEST_PREPROCESSOR`

Canonical repo paths referenced by infrastructure should be:

- `processing/scripts/ts_upload/mappings/shared/opensearch.mappings` (plaso field mapping template source)
- `processing/scripts/ts_upload/mappings/shared/plaso.mappings` (plaso parser mapping source)
- `processing/scripts/ts_upload/mappings/linux/custom_mapping.json`
- `processing/scripts/ts_upload/mappings/linux/ingest_preprocessor.json`
- `processing/scripts/ts_upload/mappings/windows/custom_mapping.json` (optional mirror)
- `processing/scripts/ts_upload/mappings/windows/ingest_preprocessor.json` (optional mirror)
- `processing/scripts/ts_upload/mappings/hayabusa/hayabusa_custom_mapping.json`

### Naming and namespace source of truth

- Use infrastructure docs for release/namespace naming:
  - `osdfir-fci/deployment/docs/osdfir-test-naming.md`
- Pipeline should treat those as external configuration, not embedded constants.

## Upgrade alignment policy

- Keep pipeline logic compatible with upstream Timesketch/OpenSearch integration behavior.
- Keep infrastructure aligned with upstream `timesketch` and `osdfir-infrastructure`.
- If integration variables, auth mode, or upload behavior changes, update both repos' contract docs together.

## Validation checklist

1. Validate in `osdfir-test` first.
2. Confirm pipeline upload success and timeline visibility in Timesketch.
3. Confirm no direct file-path coupling to `osdfir-fci` exists in pipeline code.
4. In GitHub Actions (or automation), render a temporary env file with repo-provided secret refs or inject env vars directly; never write long-lived credentials to repository files.
