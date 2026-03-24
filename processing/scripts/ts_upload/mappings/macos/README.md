## macOS mappings

macOS ingest is currently a placeholder. Keep this directory even when unused so
the layout remains stable across OS families.

- Add `custom_mapping.json` and `ingest_preprocessor.json` when native macOS
  ingest mappings are available.
- Point these via:
  - `TS_MACOS_CUSTOM_UPLOAD_MAP`
  - `TS_MACOS_CUSTOM_INGEST_PREPROCESSOR`
- Until then, keep macOS uploads on Linux defaults by omitting the
  `--use-macos-mappings` flag.
