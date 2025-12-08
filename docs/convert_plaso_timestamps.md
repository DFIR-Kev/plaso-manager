## Plaso JSONL Timestamp Converter

Still keeping the Timesketch/OpenRelik stack healthy on Rancher/K3s means making sure ingest data lands in the right format. Use this helper to normalize Plaso JSONL timestamps before feeding them through the NAS ingest chart or direct Timesketch uploads.

### Overview

`tools/convert_plaso_timestamps.py` streams `.jsonl.gz` files produced by `log2timeline`, fixes their `timestamp` values, and emits uncompressed `*-iso.jsonl` files ready for Timesketch. It never loads the entire file into memory, so it’s safe for 10 GB+ timelines.

| Rule | Behavior |
|------|----------|
| Positive 16-digit microsecond epoch | Convert to ISO8601 `yyyy-mm-ddTHH:MM:SS.mmmZ` (UTC) and store in the `datetime` field. `timestamp_desc` stays untouched. |
| Exactly `0` | Keep the value (now under `datetime`) and leave `timestamp_desc` alone. |
| Negative or invalid | Set `datetime` to `0` and `timestamp_desc` to `Not a time`. |

The script tracks already processed files in `tools/converted.log` so reruns only touch new sources unless `--overwrite` is passed.

### Usage

```bash
# Single file: emits test-iso.jsonl next to the source
python tools/convert_plaso_timestamps.py test_data/test.jsonl.gz

# Write into a separate directory (must exist or will be created)
python tools/convert_plaso_timestamps.py /evidence/case01 -o /exports/case01_iso

# Re-process even if listed in converted.log and destination exists
python tools/convert_plaso_timestamps.py /evidence/case01 --overwrite

# Verbose debugging
python tools/convert_plaso_timestamps.py /evidence/case01 --verbose
```

Arguments:

- `SOURCE_PATH`: `.jsonl.gz` file or directory tree containing such files.
- `-o/--output-dir`: Optional destination directory. Defaults to each source file’s directory.
- `--log`: Override path for the conversion log. Default is `tools/converted.log`.
- `--overwrite`: Force regeneration even if the log/destination says it’s done.
- `--verbose`: Emit debug-level logs.

### Output Layout

For a source `foo.jsonl.gz`, the output is `foo-iso.jsonl` (note the forced `.jsonl` extension). All timestamp data now lives in the `datetime` field, so downstream tools no longer need to read the old `timestamp` key.

### Log File

`tools/converted.log` contains absolute paths for every processed `.jsonl.gz`. Delete entries or the entire file if you want to re-run conversions without the `--overwrite` flag. Keep this file under source control ignore rules (already covered by the repo’s `.gitignore`).

### Integration Tips

- After generating ISO files, point Timesketch/OpenRelik ingestion jobs to the `*-iso.jsonl` artifacts—no additional conversion needed.
- If you modify timestamp handling rules, re-render any dependent ConfigMaps (`timesketch/k8s/render-timesketch-configmap.sh`) so worker pods pick up the new ingest expectations.
- The new `processing/cli.py` wrapper automatically feeds psort output (`*.jsonl`) into this converter for both Windows and Linux pipelines, then copies the gzipped `*-iso.jsonl.gz` into `/mnt/timesketch_data/{windows,linux}_10_iso_jsonl` before uploading to Timesketch.

### Testing with mock data

1. Drop sample `.jsonl.gz` files under `test_data/`.
2. Run a dry-run processing loop to ensure S3 access is skipped and commands are logged only:
   ```bash
   python -m processing.cli watch-windows --dry-run --once
   python -m processing.cli watch-linux --dry-run --once
   ```
3. Execute a targeted conversion round-trip without touching real NAS paths:
   ```bash
   python tools/convert_plaso_timestamps.py test_data/test.jsonl.gz -o test_data/out
   gzip test_data/out/test-iso.jsonl
   ```
4. When deploying to Ubuntu servers, source `.timesketch_env`, run `processing/install_prereqs.sh`, then rerun the CLI without `--dry-run` so Hayabusa/MFTECmd/PTT tooling integrates with the Rancher-hosted Timesketch stack.

