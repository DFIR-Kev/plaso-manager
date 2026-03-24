# Timesketch Processing Pipeline

This package contains CLI helpers and pipeline runners for ingesting artifacts
into Timesketch. Use `python -m processing.cli` to access commands.

## TeamCity log parsing

Parse TeamCity `teamcity-server.log*` files into JSONL for direct upload:

```bash
python -m processing.cli teamcity-parse \
  --input /path/to/logs \
  --glob "teamcity-server.log*" \
  --out /tmp/teamcity.jsonl
```

Optional flags:

- `--no-chronological` to emit current logs first.
- `--no-assume-local-tz` to treat timestamps as UTC.
- `--log-source` to override the `log_source` field.

## Linux custom parser runs

You can run custom parsers during the Linux pipeline and optionally continue with
Plaso limited to those parsers only.

Environment controls (see `.timesketch_env`):

- `TS_LINUX_CUSTOM_PARSERS` (comma list, e.g. `teamcity`)
- `TS_LINUX_CUSTOM_ONLY=true` to skip Plaso and just write JSONL outputs
- `TS_LINUX_CUSTOM_CONTINUE=true` to run Plaso with custom parser filters only
- `TS_LINUX_CUSTOM_UPLOAD=true` to upload custom JSONL outputs
- `TS_LINUX_CUSTOM_PARSER_FILTER` to explicitly set the Plaso parser filter

## Secret and environment injection contract

Prefer injecting credentials through environment variables or `TS_ENV_FILE`.

- Use `.timesketch_env` for local testing only and keep secrets out of VCS.
- Copy `.timesketch_env.example` to a secure runtime path (for example:
  `.timesketch_env.local`) and export `TS_ENV_FILE=/path/to/that/file`.
- For CI and orchestrators, inject required values as env vars and keep secret material in
  GitHub Actions secrets or platform secret managers.

Example GitHub Actions injection pattern:

```bash
cat > /tmp/timesketch.env <<'EOF'
TS_TIMESKETCH_URL="https://timesketch.example"
TS_TIMESKETCH_TOKEN="${{ secrets.TIMESKETCH_TOKEN }}"
TS_OPENSEARCH_HOST="opensearch.internal"
TS_OPENSEARCH_USER="${{ secrets.OPENSEARCH_USER }}"
TS_OPENSEARCH_PASSWORD="${{ secrets.OPENSEARCH_PASSWORD }}"
EOF
chmod 600 /tmp/timesketch.env
TS_ENV_FILE=/tmp/timesketch.env python -m processing.cli ...watch...
rm -f /tmp/timesketch.env
```

## GitHub Actions dry-run check

`plaso-upload-dry-run.yml` renders a temporary `TS_ENV_FILE` from repository secrets and runs a `--dry-run` upload for quick validation.

Required secrets for the workflow:

- `TIMESKETCH_URL`
- `TIMESKETCH_TOKEN`
- `OPENSEARCH_HOST`
- `OPENSEARCH_USER`
- `OPENSEARCH_PASSWORD`
- `TIMESKETCH_DRYRUN_SKETCH_ID`

Quick pre-flight checks:

- Confirm `.github/workflows/plaso-upload-dry-run.yml` exists.
- Ensure required secrets are configured in repo settings before running the workflow.
- Ensure the workflow has explicit permissions set to read content (added in the workflow as `contents: read`).
- In GitHub UI, verify these under:
  - **Settings → Secrets and variables → Actions → Secrets**.

## Mapping files used by upload

Canonical mapping sources for the upload script live under
`processing/scripts/ts_upload/mappings/`:

- `shared/plaso.mappings` maps Plaso fields for `--opensearch-mappings` (installed to `/etc/timesketch/plaso.mappings`).
- `linux/custom_mapping.json` and `linux/ingest_preprocessor.json` are the current Linux defaults.
- `windows/custom_mapping.json` and `windows/ingest_preprocessor.json` are optional overrides that currently mirror Linux files.
- `macos/custom_mapping.json` and `macos/ingest_preprocessor.json` are currently placeholders and can be used once macOS-specific mappings are added.
- `hayabusa/hayabusa_custom_mapping.json` applies to Hayabusa CSV ingestion.

At runtime, these are copied by `install_prereqs` to `/mnt/timesketch_data/` with stable
filenames that existing automation expects:
`linux_plaso_custom_mapping.json`, `linux_plaso_ingest_preprocessor.json`,
`hayabusa_custom_mapping.json` (and optional Windows equivalents).

CLI overrides for a single run:

```bash
python -m processing.cli process /path/to/archive.tar.gz --type linux \
  --custom-parsers teamcity \
  --custom-only
```

## Test state directory

Use the test state folder to avoid clobbering production lock/state files. This
keeps all state files under `TS_STATE_DIR/test`.

CLI:

```bash
python -m processing.cli watch-linux --test-state --once
```

Environment (default false):

```text
TS_USE_TEST_STATE="true"
```

## Test profile (.timesketch_env.test)

Use `.timesketch_env.test` to keep output, state, and uploads isolated from prod.
It points `TS_DATA_ROOT` and `TS_STATE_DIR` into `/mnt/timesketch_data/test` and
uses the test Timesketch/OpenSearch endpoints.

Example:

```bash
python -m processing.cli watch-linux --env-file .timesketch_env.test --once
```
