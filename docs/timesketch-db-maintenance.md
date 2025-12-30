# Timesketch timeline/index maintenance (DB + OpenSearch)

Context: Timesketch timelines are OpenSearch indices tracked in Postgres. When an OpenSearch index is stale/closed/missing, remove the DB references and the index to avoid UI errors (e.g., `too_long_http_line_exception` when sketches have many dead timelines).

## Key tables and columns (Postgres)

- `searchindex(id, index_name, name, description, user_id, created_at, updated_at)`
- `timeline(id, sketch_id, searchindex_id, name, description, color, user_id, created_at, updated_at)`
- Timeline children: `timeline_status(parent_id)`, `timeline_label(parent_id)`, `timeline_comment(parent_id)`, `datasource(timeline_id, provider, context, file_on_disk, file_size, original_filename, data_label, error_message, total_file_events)`
- Searchindex children: `searchindex_status(parent_id)`, `searchindex_label(parent_id)`, `searchindex_comment(parent_id)`, `searchindex_accesscontrolentry(parent_id, permission, user_id, group_id)`

## Useful queries

- Timelines attached to a sketch:

  ```sql
  SELECT si.id, si.name, si.index_name
  FROM searchindex si
  JOIN timeline t ON t.searchindex_id = si.id
  WHERE t.sketch_id = <SKETCH_ID>
  ORDER BY si.id;
  ```

- Which sketches reference a list of indices:

  ```sql
  WITH target(idx) AS (VALUES ('index_a'), ('index_b'))
  SELECT t.sketch_id, si.index_name
  FROM target
  LEFT JOIN searchindex si ON si.index_name = target.idx
  LEFT JOIN timeline t ON t.searchindex_id = si.id
  GROUP BY t.sketch_id, si.index_name
  ORDER BY t.sketch_id;
  ```

- Sketch → timeline counts (identify "wide" sketches that risk long URLs):

  ```sql
  SELECT sketch_id, COUNT(*) AS timelines
  FROM timeline
  GROUP BY sketch_id
  ORDER BY timelines DESC;
  ```

- Orphaned searchindex rows (no timeline referencing them):

  ```sql
  SELECT si.id, si.index_name
  FROM searchindex si
  LEFT JOIN timeline t ON t.searchindex_id = si.id
  WHERE t.id IS NULL
  ORDER BY si.id;
  ```

- OpenSearch indices present but not in DB (run on host):

  ```bash
  OS=$(mktemp); DB=$(mktemp)
  curl -s "https://opensearch.fcilabs.com/_cat/indices?h=index" | sed '/^\\./d' | sort > $OS
  kubectl -n osdfir exec timesketch-poc-timesketch-postgres-0 -- \
    psql -U postgres -d timesketch -A -t -c "select index_name from searchindex" | sort > $DB
  comm -23 $OS $DB
  rm $OS $DB
  ```

  (Expect `.plugins-ml-config`, `.tasks`, and `top_queries-*` to be OpenSearch-only system/monitoring indices.)

## Cleanup recipe (delete timelines + indices safely)

Run inside the Timesketch Postgres pod:

```bash
kubectl -n osdfir exec -it timesketch-poc-timesketch-postgres-0 -- \
  psql -U postgres -d timesketch -c "
    CREATE TEMP TABLE tmp_target AS
      SELECT t.id AS tid, si.id AS sid
      FROM searchindex si
      JOIN timeline t ON t.searchindex_id = si.id
      WHERE si.index_name IN (
        'INDEX_ONE',
        'INDEX_TWO'
      );

    -- Child tables
    DELETE FROM datasource              WHERE timeline_id    IN (SELECT tid FROM tmp_target);
    DELETE FROM timeline_status         WHERE parent_id      IN (SELECT tid FROM tmp_target);
    DELETE FROM timeline_label          WHERE parent_id      IN (SELECT tid FROM tmp_target);
    DELETE FROM timeline_comment        WHERE parent_id      IN (SELECT tid FROM tmp_target);

    DELETE FROM searchindex_status      WHERE parent_id      IN (SELECT sid FROM tmp_target);
    DELETE FROM searchindex_label       WHERE parent_id      IN (SELECT sid FROM tmp_target);
    DELETE FROM searchindex_comment     WHERE parent_id      IN (SELECT sid FROM tmp_target);
    DELETE FROM searchindex_accesscontrolentry WHERE parent_id IN (SELECT sid FROM tmp_target);

    -- Core rows
    DELETE FROM timeline                WHERE id             IN (SELECT tid FROM tmp_target);
    DELETE FROM searchindex             WHERE id             IN (SELECT sid FROM tmp_target);

    DROP TABLE tmp_target;
  "
```

Then delete the OpenSearch indices:

```bash
curl -XDELETE "http://<OPENSEARCH_HOST>:9200/INDEX_ONE"
curl -XDELETE "http://<OPENSEARCH_HOST>:9200/INDEX_TWO"
```

## Notes

- If additional child tables are present in your schema, delete their rows first using the appropriate foreign-key column (typically `parent_id`).
- Removing stale timelines from sketches reduces long index lists and prevents `too_long_http_line_exception` in the UI.
- Sketches with very high timeline counts (e.g., sketch 7 with 100+ timelines) are the usual source of long-URL errors when many timelines are stale.
- Orphaned `searchindex` rows can be cleaned with the same recipe (omit the timeline deletions).
- OpenSearch “top_queries-*”, “.tasks”, “.plugins-ml-config” are OS-owned; they are not tracked in Timesketch DB and can usually be ignored.

## Checklist: stale timeline cleanup (with rationale)

1) Identify wide sketches (find likely offenders)

   ```sql
   SELECT sketch_id, COUNT(*) AS timelines
   FROM timeline
   GROUP BY sketch_id
   ORDER BY timelines DESC;
   ```

   Why: Sketches with many timelines are the ones that hit `too_long_http_line_exception` when they include stale indices.

2) List timelines for the target sketch

   ```sql
   SELECT si.id, si.name, si.index_name
   FROM searchindex si
   JOIN timeline t ON t.searchindex_id = si.id
   WHERE t.sketch_id = <SKETCH_ID>
   ORDER BY si.id;
   ```

   Why: See exactly which indices are attached so you can decide what to remove.

3) Identify closed or empty indices in OpenSearch

   ```bash
   curl -s "https://opensearch.fcilabs.com/_cat/indices?v" | awk '$2=="close"{print $3}'
   curl -s "https://opensearch.fcilabs.com/_cat/indices?v" | awk '$3 !~ /^\\./ && $6=="0"{print $3}'
   ```

   Why: Closed or 0-doc indices are stale/missing and cause UI/ingest errors if still referenced.

4) Check which sketches reference those closed/empty indices

   - Use the "Which sketches reference a list of indices" query above, or for a bulk closed list:

   ```sql
   WITH closed(idx) AS (SELECT unnest(ARRAY['idx1','idx2',...]))
   SELECT c.idx AS index_name, array_remove(array_agg(DISTINCT t.sketch_id), NULL) AS sketch_ids
   FROM closed c
   LEFT JOIN searchindex si ON si.index_name = c.idx
   LEFT JOIN timeline t ON t.searchindex_id = si.id
   GROUP BY c.idx
   ORDER BY c.idx;
   ```

   Why: Only delete DB references after you know which sketches they belong to.

5) Remove stale timelines + DB rows (in Postgres pod)

   - Use the cleanup recipe above (temp table + child deletes).

   Why: FK constraints require deleting child rows before timelines/searchindices.

6) Delete the corresponding OpenSearch indices

   ```bash
   curl -XDELETE "https://opensearch.fcilabs.com/<INDEX_NAME>"
   ```

   Why: Free storage and avoid recreate conflicts (`resource_already_exists_exception`).

7) Re-check the sketch timelines and closed indices

   - Re-run steps 2 and 3 to confirm they're gone.

   Why: Verify the cleanup worked and URLs will shrink.

8) Optional: clear orphans and OS/DB drift

   - Orphans in DB (no timeline):

     ```sql
     SELECT si.id, si.index_name
     FROM searchindex si
     LEFT JOIN timeline t ON t.searchindex_id = si.id
     WHERE t.id IS NULL
     ORDER BY si.id;
     ```

     Clean them with the recipe (omit timeline deletes).

   - OS-only indices (not in DB):

     ```bash
     OS=$(mktemp); DB=$(mktemp)
     curl -s "https://opensearch.fcilabs.com/_cat/indices?h=index" | sed '/^\\./d' | sort > $OS
     kubectl -n osdfir exec timesketch-poc-timesketch-postgres-0 -- \
       psql -U postgres -d timesketch -A -t -c "select index_name from searchindex" | sort > $DB
     comm -23 $OS $DB
     rm $OS $DB
     ```

   Why: Keep DB and OpenSearch aligned; reduce noise for future triage.

## Practical cleanup runbook (pod vs host)

### Where to run

- Postgres pod (interactive): `kubectl -n osdfir exec -it timesketch-poc-timesketch-postgres-0 -- bash`, then run `psql -U postgres -d timesketch -c "<SQL>"`.
- Linux host (dal1fr-timesketch0): run `kubectl ... -- psql ...` without entering the pod; use `curl/awk/comm` here for OpenSearch checks and OS/DB diffs.
- Windows PowerShell: use `kubectl.exe ... -- psql -U postgres -d timesketch -c "<SQL>"`. For `curl/awk/comm`, prefer WSL or Git Bash; otherwise translate to PowerShell equivalents.

### 1) Inventory timelines (pod or host via kubectl)

```bash
psql -U postgres -d timesketch -c "
SELECT sketch_id, COUNT(*) AS timelines
FROM timeline
GROUP BY sketch_id
ORDER BY timelines DESC;
"
```

Unassigned timelines appear with a blank `sketch_id`.

### 2) List unassigned timelines (pod)

```bash
psql -U postgres -d timesketch -c "
SELECT t.id AS timeline_id,
       si.id AS searchindex_id,
       si.index_name,
       si.name,
       si.user_id,
       t.created_at,
       si.created_at AS si_created_at
FROM timeline t
JOIN searchindex si ON si.id = t.searchindex_id
WHERE t.sketch_id IS NULL
ORDER BY t.created_at DESC;
"
```

### 3) Check OpenSearch status/doc counts for unassigned indices (host)

```bash
# Get unassigned index names from Postgres (via pod)
NULL_IDX=$(
  kubectl -n osdfir exec -i timesketch-poc-timesketch-postgres-0 -- \
    psql -U postgres -d timesketch -A -t -c "
      SELECT si.index_name
      FROM searchindex si
      JOIN timeline t ON t.searchindex_id = si.id
      WHERE t.sketch_id IS NULL"
)

# Fetch OpenSearch index list once
curl -s "https://opensearch.fcilabs.com/_cat/indices?h=index,status,docs.count" > /tmp/os_cat.txt

# Show status + doc count for each unassigned index
for idx in $NULL_IDX; do
  awk -v i="$idx" '$1==i {print $1, $2, $3}' /tmp/os_cat.txt
done
```

Closed or `0`-doc indices are strong delete candidates.

### 4) Delete all unassigned timelines (safe FK order) (pod)

```bash
psql -v ON_ERROR_STOP=1 -U postgres -d timesketch -c "
  BEGIN;

  CREATE TEMP TABLE tmp_target AS
    SELECT t.id AS tid, si.id AS sid
    FROM searchindex si
    JOIN timeline t ON t.searchindex_id = si.id
    WHERE t.sketch_id IS NULL;

  -- Datasource children
  DELETE FROM datasource_status
    WHERE parent_id IN (
      SELECT id FROM datasource WHERE timeline_id IN (SELECT tid FROM tmp_target)
    );
  DELETE FROM datasource
    WHERE timeline_id IN (SELECT tid FROM tmp_target);

  -- Timeline children
  DELETE FROM analysis_genericattribute WHERE parent_id IN (
    SELECT id FROM analysis WHERE timeline_id IN (SELECT tid FROM tmp_target)
  );
  DELETE FROM analysis_status WHERE parent_id IN (
    SELECT id FROM analysis WHERE timeline_id IN (SELECT tid FROM tmp_target)
  );
  DELETE FROM analysis          WHERE timeline_id IN (SELECT tid FROM tmp_target);
  DELETE FROM timeline_status   WHERE parent_id IN (SELECT tid FROM tmp_target);
  DELETE FROM timeline_label    WHERE parent_id IN (SELECT tid FROM tmp_target);
  DELETE FROM timeline_comment  WHERE parent_id IN (SELECT tid FROM tmp_target);

  -- Searchindex children
  DELETE FROM searchindex_status      WHERE parent_id IN (SELECT sid FROM tmp_target);
  DELETE FROM searchindex_label       WHERE parent_id IN (SELECT sid FROM tmp_target);
  DELETE FROM searchindex_comment     WHERE parent_id IN (SELECT sid FROM tmp_target);
  DELETE FROM searchindex_accesscontrolentry WHERE parent_id IN (SELECT sid FROM tmp_target);

  -- Core rows: timelines first
  DELETE FROM timeline WHERE id IN (SELECT tid FROM tmp_target);

  -- Only remove searchindices that are now orphaned
  DELETE FROM searchindex si
  WHERE si.id IN (SELECT sid FROM tmp_target)
    AND NOT EXISTS (SELECT 1 FROM timeline t2 WHERE t2.searchindex_id = si.id);

  DROP TABLE tmp_target;
  COMMIT;
"
```

### 5) Delete OpenSearch indices no longer in DB (host)

```bash
OS=$(mktemp); DB=$(mktemp)
curl -s "https://opensearch.fcilabs.com/_cat/indices?h=index" | sed '/^\./d' | sort > $OS
kubectl -n osdfir exec timesketch-poc-timesketch-postgres-0 -- \
  psql -U postgres -d timesketch -A -t -c "select index_name from searchindex" | sort > $DB

echo "OS-only indices:"
comm -23 $OS $DB

# Delete OS-only (skip system/monitoring)
for idx in $(comm -23 $OS $DB); do
  case "$idx" in
    .plugins-*|.tasks|top_queries-*) continue ;;
  esac
  curl -XDELETE "https://opensearch.fcilabs.com/$idx"
done
```

### 6) Optional: map closed indices to sketches (host + pod)

```bash
CLOSED=$(curl -s "https://opensearch.fcilabs.com/_cat/indices?h=index,status" | awk '$2=="close"{print $1}')
if [ -n "$CLOSED" ]; then
  CLOSED_LIST=$(printf "'%s'," $CLOSED | sed 's/,$//')
  kubectl -n osdfir exec timesketch-poc-timesketch-postgres-0 -- \
    psql -U postgres -d timesketch -c "
      WITH closed(idx) AS (SELECT unnest(ARRAY[$CLOSED_LIST]))
      SELECT c.idx AS index_name,
             array_remove(array_agg(DISTINCT t.sketch_id), NULL) AS sketch_ids
      FROM closed c
      LEFT JOIN searchindex si ON si.index_name = c.idx
      LEFT JOIN timeline t ON t.searchindex_id = si.id
      GROUP BY c.idx
      ORDER BY c.idx;
    "
fi
```

### 7) Verify (pod)

```bash
psql -U postgres -d timesketch -c "
SELECT sketch_id, COUNT(*) AS timelines
FROM timeline
GROUP BY sketch_id
ORDER BY timelines DESC;
"
```

- Expect no blank `sketch_id` bucket after unassigned cleanup.
- To check specific sketches, reuse the timeline listing query with `WHERE t.sketch_id = <ID>`.
