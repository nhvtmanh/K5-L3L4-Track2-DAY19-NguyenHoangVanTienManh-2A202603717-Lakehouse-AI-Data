"""LAB 19 Starter Template — Day 19: Lakehouse & AI Data Management (LogiX-VN Zero-Key Edition).

Complete the 7 numbered TODO functions across the 5 Core Milestones + Stretch v2->v3:
- Milestone 1 (Core — Primary Grading Proof): build_run_manifest, run_time_travel_proof
- Milestone 2 (Core): run_direct_vs_catalog_drill
- Milestone 3 (Core — Primary Grading Proof): run_delete_but_still_there_drill
- Milestone 4 (Core — Primary Grading Proof): reembed_incremental, run_hash_keyed_reembed_drill
- Milestone 5 (Core): run_partition_pruning_drill
- Stretch S1 (Integrated Drill): run_v2_to_v3_upgrade_drill

Run smoke test anytime:
    python lab/src/template.py
"""

from __future__ import annotations

import json
import tempfile
from pathlib import Path
from typing import Any, Dict, List, Optional

from lakehouse_engine import (
    DeterministicMrlEmbedder,
    DirectPathTableReader,
    LocalIcebergCatalog,
    compute_chunk_hash,
)

RAW_DATA_DIR = Path(__file__).resolve().parent.parent / "raw-data"


# =============================================================================
# MILESTONE 1 (Core · 25m — Primary Grading Proof): Time-Travel Proof & Run Manifest
# =============================================================================
def build_run_manifest(
    run_id: str,
    table_name: str,
    snapshot_id: int,
    model_id: str = "Qwen3-Embedding-0.6B-LocalZeroKey",
    dimension: int = 64,
    prompt_version: str = "ops-assistant-v2.3",
    index_version: str = "cosine-mrl64-v1",
) -> Dict[str, Any]:
    """Construct the reproducibility contract JSON object pinning
    snapshot_id alongside model_id, dimension, prompt_version, and index_version.
    """
    return {
        "run_id": run_id,
        "table_name": table_name,
        "snapshot_id": snapshot_id,
        "model_id": model_id,
        "dimension": dimension,
        "prompt_version": prompt_version,
        "index_version": index_version,
    }


def run_time_travel_proof(warehouse_dir: Optional[Path] = None) -> Dict[str, Any]:
    """Reconstruct the exact historical index input of an older agent answer
    using `run_manifest.json` after the policy corpus has been updated to v2.

    Steps:
        1. Create LocalIcebergCatalog(base_dir) and table 'logix.policy_chunks'.
        2. Load `raw-data/logix_corpus_v1.json` (attach chunk_hash to each chunk) and append -> snap_v1.
        3. Build & write `run_manifest.json` inside `base_dir` pinning `snap_v1`.
        4. Load `raw-data/logix_corpus_v2_update.json` (POL-COD-01 updated 1.5% -> 2.0%),
           commit via `table.replace_rows_by_key(...)` -> snap_v2.
        5. Reload `run_manifest.json` from disk and Time-Travel read `table.read_rows(snapshot_id=manifest['snapshot_id'])`.
        6. Also read latest rows `table.read_rows()` and confirm `table.current_snapshot_id == snap_v2`
           (proving Time Travel read does NOT rollback the table!).

    Expected return keys:
        - manifest_path: str
        - snap_v1: int
        - snap_v2: int
        - current_snapshot_after_time_travel: int
        - historical_cod_text: str   (text of CHUNK-COD-01A at snap_v1 — must contain '1.5%')
        - latest_cod_text: str       (text of CHUNK-COD-01A at snap_v2 — must contain '2.0%')
        - historical_chunk_hashes: List[str]
        - read_did_not_rollback: bool
    """
    # Keep the generated manifest available after this function returns.
    base_dir = Path(warehouse_dir) if warehouse_dir is not None else Path(tempfile.mkdtemp(prefix="logix-time-travel-"))
    catalog = LocalIcebergCatalog(base_dir)
    table_name = "logix.policy_chunks"
    table = catalog.create_table(table_name)

    v1_chunks = json.loads((RAW_DATA_DIR / "logix_corpus_v1.json").read_text(encoding="utf-8"))
    for chunk in v1_chunks:
        chunk["chunk_hash"] = compute_chunk_hash(chunk["text"])
    snap_v1, _ = table.append_rows(v1_chunks)

    manifest = build_run_manifest("run-001", table_name, snap_v1)
    manifest_path = base_dir / "run_manifest.json"
    manifest_path.write_text(json.dumps(manifest, indent=2, ensure_ascii=False), encoding="utf-8")

    v2_chunks = json.loads((RAW_DATA_DIR / "logix_corpus_v2_update.json").read_text(encoding="utf-8"))
    for chunk in v2_chunks:
        chunk["chunk_hash"] = compute_chunk_hash(chunk["text"])
    snap_v2 = table.replace_rows_by_key(v2_chunks, key_field="chunk_id")

    # Use the persisted contract to select the historical snapshot.
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    historical_rows = table.read_rows(snapshot_id=manifest["snapshot_id"])
    latest_rows = table.read_rows()
    current_snapshot = table.current_snapshot_id

    return {
        "manifest_path": str(manifest_path),
        "snap_v1": snap_v1,
        "snap_v2": snap_v2,
        "current_snapshot_after_time_travel": current_snapshot,
        "historical_cod_text": next(row["text"] for row in historical_rows if row["chunk_id"] == "CHUNK-COD-01A"),
        "latest_cod_text": next(row["text"] for row in latest_rows if row["chunk_id"] == "CHUNK-COD-01A"),
        "historical_chunk_hashes": [row["chunk_hash"] for row in historical_rows],
        "read_did_not_rollback": current_snapshot == snap_v2,
    }


# =============================================================================
# MILESTONE 2 (Core · 15m): Direct Path (Read-Only) vs. Catalog Read/Write
# =============================================================================
def run_direct_vs_catalog_drill(warehouse_dir: Optional[Path] = None) -> Dict[str, Any]:
    """Contrast reading directly by file path (read-only) vs. reading & writing
    atomically through LocalIcebergCatalog.

    Expected return keys:
        - direct_read_count: int
        - direct_write_blocked: bool
        - catalog_count_after_write: int
        - catalog_snapshot_advanced: bool
    """
    base_dir = (
        Path(warehouse_dir)
        if warehouse_dir is not None
        else Path(tempfile.mkdtemp(prefix="logix-direct-vs-catalog-"))
    )
    catalog = LocalIcebergCatalog(base_dir)
    table = catalog.create_table("logix.policy_chunks")

    chunks = json.loads((RAW_DATA_DIR / "logix_corpus_v1.json").read_text(encoding="utf-8"))
    for chunk in chunks:
        chunk["chunk_hash"] = compute_chunk_hash(chunk["text"])
    snap_before, _ = table.append_rows(chunks)

    # Direct access reads a specific metadata file and cannot commit writes.
    direct_reader = DirectPathTableReader(table.metadata_path)
    direct_read_count = len(direct_reader.read_rows())
    new_chunks = json.loads((RAW_DATA_DIR / "logix_recalled_chunk.json").read_text(encoding="utf-8"))
    for chunk in new_chunks:
        chunk["chunk_hash"] = compute_chunk_hash(chunk["text"])

    direct_write_blocked = False
    try:
        direct_reader.write_rows(new_chunks)
    except PermissionError:
        direct_write_blocked = True

    # Catalog-managed writes commit a new snapshot atomically.
    table.append_rows(new_chunks)
    return {
        "direct_read_count": direct_read_count,
        "direct_write_blocked": direct_write_blocked,
        "catalog_count_after_write": len(table.read_rows()),
        "catalog_snapshot_advanced": table.current_snapshot_id > snap_before,
    }


# =============================================================================
# MILESTONE 3 (Core · 20m — Primary Grading Proof): Delete-But-Still-There
# =============================================================================
def run_delete_but_still_there_drill(warehouse_dir: Optional[Path] = None) -> Dict[str, Any]:
    """Prove that logical DELETE only hides a recalled chunk from the latest snapshot
    while keeping it readable in prior snapshots and physically on disk until BOTH
    `expire_snapshots(keep_last=1)` AND `remove_orphan_files()` run.

    Steps:
        1. Create table 'logix.policy_chunks', append `logix_corpus_v1.json`.
        2. Append `logix_recalled_chunk.json` (`CHUNK-RECALL-01`) in its own commit -> `(snap_before_delete, recall_file)`.
        3. Call `table.logical_delete(['CHUNK-RECALL-01'])` -> `snap_after_delete`.
        4. Verify:
           - `present_in_latest` is False
           - `present_in_prior_snapshot` is True (via Time Travel on `snap_before_delete`)
           - `physical_file_exists_after_delete` is True (`recall_file.exists()`)
        5. Call `table.expire_snapshots(keep_last=1)` -> check reading `snap_before_delete` raises KeyError
           (`prior_snapshot_readable_after_expire == False`), and verify `recall_file.exists()` is STILL True!
        6. Call `table.remove_orphan_files()` -> verify `physical_file_exists_after_orphan_cleanup == False`.
    """
    base_dir = (
        Path(warehouse_dir)
        if warehouse_dir is not None
        else Path(tempfile.mkdtemp(prefix="logix-delete-still-there-"))
    )
    catalog = LocalIcebergCatalog(base_dir)
    table = catalog.create_table("logix.policy_chunks", format_version=2)

    chunks = json.loads((RAW_DATA_DIR / "logix_corpus_v1.json").read_text(encoding="utf-8"))
    for chunk in chunks:
        chunk["chunk_hash"] = compute_chunk_hash(chunk["text"])
    table.append_rows(chunks)

    # A separate commit puts the recalled chunk in its own data file.
    recalled_chunks = json.loads(
        (RAW_DATA_DIR / "logix_recalled_chunk.json").read_text(encoding="utf-8")
    )
    for chunk in recalled_chunks:
        chunk["chunk_hash"] = compute_chunk_hash(chunk["text"])
    snap_before_delete, recall_file = table.append_rows(recalled_chunks)
    recall_id = "CHUNK-RECALL-01"
    snap_after_delete = table.logical_delete([recall_id])

    present_in_latest = any(
        row["chunk_id"] == recall_id
        for row in table.read_rows(snapshot_id=snap_after_delete)
    )
    present_in_prior_snapshot = any(
        row["chunk_id"] == recall_id
        for row in table.read_rows(snapshot_id=snap_before_delete)
    )
    physical_file_exists_after_delete = recall_file.exists()

    # Expiration removes snapshot access, but leaves the data file on disk.
    table.expire_snapshots(keep_last=1)
    prior_snapshot_readable_after_expire = True
    try:
        table.read_rows(snapshot_id=snap_before_delete)
    except KeyError:
        prior_snapshot_readable_after_expire = False
    physical_file_exists_after_expire = recall_file.exists()

    # No live snapshot references the recalled file now, so cleanup can remove it.
    removed_orphan_files = table.remove_orphan_files()
    return {
        "present_in_latest": present_in_latest,
        "present_in_prior_snapshot": present_in_prior_snapshot,
        "physical_file_exists_after_delete": physical_file_exists_after_delete,
        "prior_snapshot_readable_after_expire": prior_snapshot_readable_after_expire,
        "physical_file_exists_after_expire_before_orphan": physical_file_exists_after_expire,
        "physical_file_exists_after_orphan_cleanup": recall_file.exists(),
        "removed_orphan_files": removed_orphan_files,
    }


# =============================================================================
# MILESTONE 4 (Core · 25m — Primary Grading Proof): Hash-Keyed Incremental Re-Embed
# =============================================================================
def reembed_incremental(
    chunks: List[Dict[str, Any]],
    existing_embeddings: List[Dict[str, Any]],
    embedder: DeterministicMrlEmbedder,
    model_id: str,
    dimension: int,
) -> List[Dict[str, Any]]:
    """Incrementally embed ONLY chunks whose composite key
    `(chunk_hash, model_id, dimension)` does not yet exist in `existing_embeddings`.

    CRITICAL: Preserve ALL prior rows in `existing_embeddings` so old and new vectors
    coexist on separate rows during model/dimension cutover!
    """
    # Copy the list so appending new vectors does not modify the caller's list.
    embeddings = list(existing_embeddings)
    existing_keys = {
        (row["chunk_hash"], row["model_id"], row["dimension"])
        for row in existing_embeddings
    }

    for chunk in chunks:
        chunk_hash = chunk.get("chunk_hash")
        if chunk_hash is None:
            chunk_hash = compute_chunk_hash(chunk["text"])
        key = (chunk_hash, model_id, dimension)
        if key in existing_keys:
            continue

        embeddings.append({
            "chunk_id": chunk["chunk_id"],
            "chunk_hash": chunk_hash,
            "model_id": model_id,
            "dimension": dimension,
            "vector": embedder.embed(chunk["text"], dimension=dimension),
        })
        # Also deduplicate repeated content within this batch.
        existing_keys.add(key)

    return embeddings


def run_hash_keyed_reembed_drill() -> Dict[str, Any]:
    """Run incremental re-embedding on v1 (8 chunks) -> v2 (2 changed chunks) -> MRL dim cutover (64 -> 128).

    Expected return keys:
        - initial_embed_calls: int          (should be 8)
        - incremental_embed_calls: int      (should be 2 — ONLY changed chunks!)
        - cutover_dim128_calls: int         (should be 8)
        - total_embedding_rows: int         (8 initial + 2 changed at dim64 + 8 at dim128 = 18)
        - has_both_dim64_and_dim128: bool   (True — vector coexistence!)
    """
    embedder = DeterministicMrlEmbedder()
    v1_chunks = json.loads((RAW_DATA_DIR / "logix_corpus_v1.json").read_text(encoding="utf-8"))
    v2_chunks = json.loads((RAW_DATA_DIR / "logix_corpus_v2_update.json").read_text(encoding="utf-8"))
    for c in v1_chunks:
        c["chunk_hash"] = compute_chunk_hash(c["text"])
    for c in v2_chunks:
        c["chunk_hash"] = compute_chunk_hash(c["text"])

    embedder.reset_counter()
    embs_v1 = reembed_incremental(v1_chunks, [], embedder, embedder.model_id, dimension=64)
    initial_calls = embedder.call_count

    embedder.reset_counter()
    embs_v2 = reembed_incremental(v2_chunks, embs_v1, embedder, embedder.model_id, dimension=64)
    incremental_calls = embedder.call_count

    embedder.reset_counter()
    embs_cutover = reembed_incremental(v2_chunks, embs_v2, embedder, embedder.model_id, dimension=128)
    cutover_calls = embedder.call_count

    dims_present = {int(r["dimension"]) for r in embs_cutover}
    return {
        "initial_embed_calls": initial_calls,
        "incremental_embed_calls": incremental_calls,
        "cutover_dim128_calls": cutover_calls,
        "total_embedding_rows": len(embs_cutover),
        "has_both_dim64_and_dim128": (64 in dims_present and 128 in dims_present),
    }


# =============================================================================
# MILESTONE 5 (Core · 10m): Partition Pruning (bucket + truncate)
# =============================================================================
def run_partition_pruning_drill(warehouse_dir: Optional[Path] = None) -> Dict[str, Any]:
    """Create a partitioned table with `bucket(4, depot_id)` and `truncate(2, region)`,
    append each document's chunks into separate data files by depot/region, and verify
    `explain_pruning(region_prefix='HN', depot_id='HN-CG')` skips non-matching files (`files_pruned >= 2`).
    """
    base_dir = (
        Path(warehouse_dir)
        if warehouse_dir is not None
        else Path(tempfile.mkdtemp(prefix="logix-partition-pruning-"))
    )
    catalog = LocalIcebergCatalog(base_dir)
    table = catalog.create_table(
        "logix.policy_chunks",
        partition_spec={"depot_buckets": 4, "region_truncate": 2},
    )
    chunks = json.loads((RAW_DATA_DIR / "logix_corpus_v1.json").read_text(encoding="utf-8"))

    # Each append creates one file with a narrow partition summary.
    groups: Dict[tuple, List[Dict[str, Any]]] = {}
    for chunk in chunks:
        chunk["chunk_hash"] = compute_chunk_hash(chunk["text"])
        key = (chunk["doc_id"], chunk["depot_id"], chunk["region"])
        groups.setdefault(key, []).append(chunk)
    for rows in groups.values():
        table.append_rows(rows)

    plan = table.explain_pruning(region_prefix="HN", depot_id="HN-CG")
    return {
        "total_files": plan["total_files"],
        "files_scanned": plan["files_scanned"],
        "files_pruned": plan["files_pruned"],
        "matched_chunk_ids": sorted(row["chunk_id"] for row in plan["matched_rows"]),
    }


# =============================================================================
# STRETCH S1 (Bonus / Integrated): Iceberg v2 -> v3 Upgrade Drill (Puffin DV + _row_id)
# =============================================================================
def run_v2_to_v3_upgrade_drill(warehouse_dir: Optional[Path] = None) -> Dict[str, Any]:
    """Start with a format-version=2 table, commit snap_v2, upgrade to format-version=3,
    perform a logical delete (writing a JSON sidecar simulating a deletion vector) creating snap_v3,
    and verify Time Travel works across BOTH v2 and v3 snapshots.
    """
    base_dir = (
        Path(warehouse_dir)
        if warehouse_dir is not None
        else Path(tempfile.mkdtemp(prefix="logix-v2-to-v3-"))
    )
    catalog = LocalIcebergCatalog(base_dir)
    table = catalog.create_table("logix.policy_chunks", format_version=2)
    chunks = json.loads((RAW_DATA_DIR / "logix_corpus_v1.json").read_text(encoding="utf-8"))
    for chunk in chunks:
        chunk["chunk_hash"] = compute_chunk_hash(chunk["text"])
    snap_v2, _ = table.append_rows(chunks)

    # The upgrade changes table metadata; the delete creates the v3 snapshot.
    table.upgrade_to_v3()
    snap_v3 = table.logical_delete(["CHUNK-COD-01A"])

    # Read both snapshots after the upgrade and delete have completed.
    v2_rows = table.read_rows(snapshot_id=snap_v2)
    v3_rows = table.read_rows(snapshot_id=snap_v3)
    dv_files = list((table.table_dir / "puffin").glob("dv-*.json"))
    puffin_dv_created = any(
        json.loads(path.read_text(encoding="utf-8")).get("deleted_row_ids")
        for path in dv_files
    )
    return {
        "format_version_after_upgrade": table.format_version,
        "v2_snapshot_count": len(v2_rows),
        "v3_snapshot_count": len(v3_rows),
        "puffin_dv_created": puffin_dv_created,
        "row_ids_present": all("_row_id" in row for row in v2_rows + v3_rows),
    }


def main() -> None:
    """Smoke runner so the starter executes cleanly out of the box (Gate G7)."""
    print("=== LAB 19 Smoke Run (Starter Template) ===")
    with tempfile.TemporaryDirectory() as tmp:
        base = Path(tmp)
        m1 = run_time_travel_proof(base / "m1")
        print(f"[M1 Time Travel]        read_did_not_rollback={m1['read_did_not_rollback']}")
        m2 = run_direct_vs_catalog_drill(base / "m2")
        print(f"[M2 Direct vs Catalog]  direct_write_blocked={m2['direct_write_blocked']}")
        m3 = run_delete_but_still_there_drill(base / "m3")
        print(
            f"[M3 Delete-Still-There] exists_after_delete={m3['physical_file_exists_after_delete']} "
            f"| exists_after_purge={m3['physical_file_exists_after_orphan_cleanup']}"
        )
        m4 = run_hash_keyed_reembed_drill()
        print(
            f"[M4 Hash Re-Embed]      initial={m4['initial_embed_calls']} "
            f"| incremental={m4['incremental_embed_calls']}"
        )
        m5 = run_partition_pruning_drill(base / "m5")
        print(f"[M5 Partition Pruning]  files_pruned={m5['files_pruned']}")
        s1 = run_v2_to_v3_upgrade_drill(base / "s1")
        print(f"[S1 Iceberg v2 -> v3]   format_version={s1['format_version_after_upgrade']}")
    print("All TODO 1-7 drills completed without crashing.")


if __name__ == "__main__":
    main()
