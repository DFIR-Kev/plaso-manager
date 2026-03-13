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
