# Bottlenecks and safeguards

- **Peer network fan-out:** one full-duplex TCP connection per node pair. Each node has one loader thread; peer writes are serialized and reads run concurrently.
- **Batch memory:** batches are capped by both configured record count and the 16 MiB wire-frame budget. `max_record_bytes` is validated against that budget.
- **Storage rehashing:** `expected_keys_per_node` optionally calls `NodeStorage::reserve`. The estimate must match the generated workload; setting it too high wastes memory, too low allows rehashes.
- **Storage lock contention:** `storeBatch` parses and routes before acquiring the store mutex, then applies the batch under one lock.
- **Atomic contention:** input/parsed/rejected counters are accumulated per reader and merged once when its file completes. Queued/transferred counts are merged per batch.
- **Verification memory:** exact verification keeps an expected map in the coordinator. This is correct but duplicates key/value metadata. An external sort or disk-backed expected index is needed for datasets exceeding coordinator memory.
- **Snapshot bandwidth:** exact audit streams every stored record to the coordinator. This costs network time but avoids materializing a second full snapshot in worker memory.
- **Failure handling:** bounded socket timeouts and RAII cleanup prevent indefinite normal I/O waits and leak-prone handle management. Worker crash injection and restart/recovery semantics are not implemented yet.
