# Checking Timesketch/OpenSearch Indices

These commands help confirm whether Timesketch actually created an index for a timeline (even if the UI does not show it yet). Run them from `dal1fr-timesketch0` using the Rancher-managed `k3s kubectl`.

The processing pipelines now default to `psort.py -o opensearch_ts`, so new indices are created before ingestion with sanitized timeline names and a random suffix (for example `win-hv-lab-20251201-a1b2c3d4`). Searching by `timesketch.timeline_id` is the fastest way to verify ingestion.

1. **List all Timesketch indices**

   ```bash
   k3s kubectl -n osdfir exec statefulset/timesketch-poc-opensearch-cluster \
     -- curl -s 'http://localhost:9200/_cat/indices/timesketch-*?v'
   ```

   Look for index names that match the upload timestamp (e.g., `timesketch-20251201-abcdef`).

1. **Inspect index metadata**

   ```bash
   INDEX="timesketch-20251201-abcdef"
   k3s kubectl -n osdfir exec statefulset/timesketch-poc-opensearch-cluster \
     -- curl -s "http://localhost:9200/${INDEX}"
   ```

   Confirm `number_of_docs` and settings such as `timesketch.timeline_id`.

1. **Search for a specific timeline ID**

   ```bash
   TIMELINE_ID=42
   k3s kubectl -n osdfir exec statefulset/timesketch-poc-opensearch-cluster \
     -- curl -s \
     -H 'Content-Type: application/json' \
     -d "{\"query\": {\"term\": {\"timesketch.timeline_id\": ${TIMELINE_ID}}}}" \
     "http://localhost:9200/timesketch-*/_search?size=1&track_total_hits=true"
   ```

   A `total` > 0 confirms that Timesketch wrote documents for that timeline even if the UI has not attached it yet.

> **Note:** CSV/JSONL uploads populate the hidden field `__ts_timeline_id` (not `timesketch.timeline_id`). Use that term when searching for documents tied to a specific timeline.

1. **Check aliases that Timesketch expects**

   ```bash
   k3s kubectl -n osdfir exec statefulset/timesketch-poc-opensearch-cluster \
     -- curl -s 'http://localhost:9200/_cat/aliases/timesketch-*?v'
   ```

   The alias name should match the sketch ID (e.g., `timesketch-sketch-5`).

If an index exists but no alias references it, Timesketch did not finish registering the timeline. Attach it manually via the Timesketch API or rerun the importer without `--quick` so it waits for indexing to complete.
