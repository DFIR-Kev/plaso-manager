# Plaso Manager Testing Runbook

# Plaso Manager Testing Runbook (ESXi VM)

## Scope

This runbook is scoped to validating the `plaso-manager` repository itself on a Linux VM in ESXi.  
Use it before deciding to promote to any production-like multi-node deployment.

Goal:

- Verify mapping/layout changes and env contract changes are working.
- Confirm secrets are handled securely for runtime.
- Validate upload execution paths are operational with your test Timesketch/OpenSearch endpoints.

## VM baseline and access (one-time setup)

Recommended VM baseline:

- Ubuntu/Debian with Docker and Python 3.11+.
- At least 8 GB RAM, 4 vCPUs (more if processing larger `.plaso` files).
- Stable network path to your test Timesketch/OpenSearch endpoints.
- Sufficient disk for test `.plaso` files.

Required repo setup:

- `D:\Projects\plaso-manager` checked out on the VM.
- SSH with permission to run install scripts and write to `/etc` and `/mnt/timesketch_data`.

## Test execution plan

### 1. Pre-flight checks

1. Confirm this repo and required files are present:
   - `processing/scripts/ts_upload/mappings/`
   - `processing/scripts/ts_upload/ts_upload_plaso.py`
   - `processing/processing/lib/env.py`
   - `processing/processing/README.md`
   - `processing/install_prereqs.sh` and `processing/processing/install_prereqs.sh`
2. Verify you are not committing secrets:
   - `.timesketch_env` values for runtime only or no credentials.
   - `.timesketch_env.example` remains the non-secret template.
3. Prepare a VM-local runtime env file:
   - `.timesketch_env.local` with test credentials
   - Export `TS_ENV_FILE` in each terminal session:
     `export TS_ENV_FILE=/path/to/.timesketch_env.local`

### 2. Config and install validation

Run install flow and confirm runtime output paths.

1. Execute your normal install script path used in your VM:
   - `./processing/install_prereqs.sh`
   - or `./processing/processing/install_prereqs.sh` (depending on workflow)
2. Confirm generated files exist:
   - `/etc/timesketch/plaso.mappings`
   - `/mnt/timesketch_data/linux_plaso_custom_mapping.json`
   - `/mnt/timesketch_data/linux_plaso_ingest_preprocessor.json`
   - `/mnt/timesketch_data/hayabusa_custom_mapping.json`
3. Confirm permissions:
   - secret file (`/path/to/.timesketch_env.local`) is owner-restricted.
   - mapped runtime files readable by the processing user.

### 3. CLI preflight and dry-run

Use non-production IDs and test data only.

1. Dry-run upload command:

```bash
python processing/scripts/ts_upload/ts_upload_plaso.py \
  --env-file .timesketch_env.local \
  --sketch-id <test-sketch-id> \
  --file /tmp/smoke-upload-check.plaso \
  --dry-run \
  --status-view none
```

2. Expected results:

- Secret summary prints redacted values.
- No errors for missing/placeholder auth values.
- Exit code 0 and clear dry-run output.

### 4. Small operational smoke (recommended)

1. Drop a small real `.plaso` file into a test directory.
2. Run the same uploader without `--dry-run`:

```bash
python processing/scripts/ts_upload/ts_upload_plaso.py \
  --env-file .timesketch_env.local \
  --sketch-id <test-sketch-id> \
  --file /path/to/small-test.plaso \
  --status-view none
```

3. Verify:
   - timeline/index registration succeeds,
   - no tracker/auth errors,
   - object appears in Timesketch with expected fields after query.

### 5. Pipeline runtime checks

Run operational checks that mimic your real process.

1. Confirm `processing/processing/README.md` env guidance is still aligned with:
   - `.timesketch_env` file path expectations,
   - TS-ENV loading behavior,
   - mapping path references.
2. Verify watcher-style flow on VM with test data (if applicable) to ensure:
   - claim-lock behavior works,
   - state files are created under expected `/mnt/timesketch_data/state`,
   - uploads do not duplicate when reprocessing the same file.

### 6. Security and operations validation

1. Verify no secrets are printed in command output and no plain-text secrets were added to tracked files.
2. Validate `.timesketch_env.local` uses restricted permissions (`600` recommended).
3. Confirm script preflight blocks placeholder or missing credentials before attempting upload.

### 7. Acceptance criteria (VM-only pass/fail)

**Pass**

- Install outputs exist at expected paths.
- CLI dry-run is successful with no preflight failures.
- Real smoke upload succeeds and creates searchable timeline output.
- No tracked files contain live credentials.
- Team can reproduce the runbook end-to-end on the VM.

**Fail**

- Preflight rejects expected valid credentials.
- Install scripts copy mappings to unexpected filenames/locations.
- Dry-run succeeds but real upload fails with runtime env or permissions issues.
- Secret handling introduces plain-text credentials in Git-tracked state.

## Rollback in VM

- Keep one known-good git revision handy.
- Keep one known-good `.timesketch_env.local` backup outside repo scope for rollback.
- If tests fail, revert repo to known-good commit and rerun sections 2–4.

## Optional CI guard (not required for VM-only testing)

The repository also includes a GitHub Actions workflow (`.github/workflows/plaso-upload-dry-run.yml`) for additional consistency checks, but this is optional if you are validating only on the ESXi VM.
