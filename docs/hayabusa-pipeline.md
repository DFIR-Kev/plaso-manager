# Hayabusa Pipeline (IZE / Velociraptor ZIP)

This pipeline runs Hayabusa against Windows event logs contained in IZE triage packages (standalone `.ize` files or Velociraptor ZIPs with IZE inside), normalizes timestamps, and can optionally upload the results to Timesketch.

## Prerequisites
- Environment variables in `.timesketch_env`:
  - `TS_HAYABUSA_ZIP` / `TS_HAYABUSA_PATH`: Hayabusa install path.
  - `TS_DATA_ROOT` / `TS_TEMP_ROOT`: data root and temp root.
  - `TS_HAYABUSA_SKETCH_ID`: target sketch ID (for uploads).
  - Timesketch auth variables (URL, username/password or token).
- Inputs: a single `.ize` file, or a directory containing `.ize` or Velociraptor `.zip` archives.
- Optional: set `TS_TIMESKETCH_CLI_EXTRA_ARGS` for extra importer flags (e.g., format).

## What It Does
1) Stages/mounts IZE (or extracts from Velociraptor zip) using the existing Windows helpers.
2) Runs Hayabusa:
   ```
   hayabusa csv-timeline -d <extract_dir> -o <artifact>_hayabusa.csv -p timesketch-verbose --ISO-8601
   ```
3) Normalizes the CSV `datetime` column to `YYYY-MM-DDTHH:MM:SS.mmmmmmZ` in-place.
4) Optional upload to Timesketch (via `TimesketchUploader`) with a per-file index name derived from the CSV stem (strips `_hayabusa`).
5) Tracks processed archives in `data_root/state/hayabusa_pipeline.json`.

## CLI Usage
Run from repo root:
```bash
# Process a dir of archives, normalize, and upload (if TS_HAYABUSA_SKETCH_ID set)
python3 -m processing.hayabusa_pipeline /path/to/izes-or-zips

# Single IZE
python3 -m processing.hayabusa_pipeline /path/to/file.ize

# Dry-run (no mounts, no Hayabusa, no upload)
python3 -m processing.hayabusa_pipeline /path/to/izes-or-zips --dry-run

# Process but skip upload
python3 -m processing.hayabusa_pipeline /path/to/izes-or-zips --no-upload

# Clear tracker then run
python3 -m processing.hayabusa_pipeline /path/to/izes-or-zips --reset-state

# Force reprocess even if already marked processed
python3 -m processing.hayabusa_pipeline /path/to/izes-or-zips --force-reprocess
```

## Notes & Tips
- Processed tracker: `data_root/state/hayabusa_pipeline.json`. Use `--reset-state` to clear, `--force-reprocess` to ignore.
- Ensure `TS_TEMP_ROOT` and `TS_DATA_ROOT` exist and have space.
- The per-file index name is derived from the CSV filename without the `_hayabusa` suffix, lowercased, non-alphanumerics -> `-`.
- If you need custom importer flags, export `TS_TIMESKETCH_CLI_EXTRA_ARGS` (e.g., `--format_string ISO8601` or `mixed`) before running.

