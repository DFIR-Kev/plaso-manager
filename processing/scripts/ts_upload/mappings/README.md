## ts_upload mappings layout

This directory is the canonical home for mapping inputs used by the
Timesketch/Plaso upload path.

### Runtime contract

- `shared/plaso.mappings` -> installed to `/etc/timesketch/plaso.mappings` for `TS_OPENSEARCH_MAPPINGS`.
- `shared/opensearch.mappings` -> optional index template reference for
  local review or future tooling.

- `linux/custom_mapping.json` -> `/mnt/timesketch_data/linux_plaso_custom_mapping.json`
- `linux/ingest_preprocessor.json` -> `/mnt/timesketch_data/linux_plaso_ingest_preprocessor.json`

- `windows/custom_mapping.json` -> `/mnt/timesketch_data/windows_plaso_custom_mapping.json`
- `windows/ingest_preprocessor.json` -> `/mnt/timesketch_data/windows_plaso_ingest_preprocessor.json`

- `macos/custom_mapping.json` -> `/mnt/timesketch_data/macos_plaso_custom_mapping.json` (optional)
- `macos/ingest_preprocessor.json` -> `/mnt/timesketch_data/macos_plaso_ingest_preprocessor.json` (optional)

- `hayabusa/hayabusa_custom_mapping.json` -> `/mnt/timesketch_data/hayabusa_custom_mapping.json`
  and `/etc/timesketch/hayabusa_custom_mapping.json`

`install_prereqs` keeps the destination filenames on disk stable so existing
`TS_*` values that point to `/mnt/timesketch_data/...` continue to work.

## Recommended environment values

- `TS_OPENSEARCH_MAPPINGS=processing/scripts/ts_upload/mappings/shared/plaso.mappings`
- `TS_LINUX_CUSTOM_UPLOAD_MAP=processing/scripts/ts_upload/mappings/linux/custom_mapping.json`
- `TS_LINUX_CUSTOM_INGEST_PREPROCESSOR=processing/scripts/ts_upload/mappings/linux/ingest_preprocessor.json`
- `TS_WINDOWS_CUSTOM_UPLOAD_MAP=processing/scripts/ts_upload/mappings/windows/custom_mapping.json`
- `TS_WINDOWS_CUSTOM_INGEST_PREPROCESSOR=processing/scripts/ts_upload/mappings/windows/ingest_preprocessor.json`
- `TS_MACOS_CUSTOM_UPLOAD_MAP=processing/scripts/ts_upload/mappings/macos/custom_mapping.json`
- `TS_MACOS_CUSTOM_INGEST_PREPROCESSOR=processing/scripts/ts_upload/mappings/macos/ingest_preprocessor.json`
- `TS_HAYABUSA_CUSTOM_UPLOAD_MAP=processing/scripts/ts_upload/mappings/hayabusa/hayabusa_custom_mapping.json`
