# Architecture

## Components

`dkv_loader` launches one `dkv_node` process per logical node and coordinates final verification. Each `dkv_node` reads its own configured input file and owns one `NodeStorage`. Nodes establish a full-duplex TCP connection per peer. The source node stores same-owner records directly; only records owned by another node are sent over TCP. `MockTransport` remains for unit tests.

The coordinator does not own live node storage. It builds an independent expected-record map from the input files and accepts exact audit streams from all node processes after their peer streams complete.

## Partitioning and duplicate policy

The virtual-node consistent-hash ring uses 16,384 virtual partitions per node. The original 128-partition ring was measured on the supplied 7.5-million-row dataset and produced approximately 12.7% max-to-min unique-key spread; increasing the ring to 16,384 reduced the measured spread to approximately 1.37%. Production routing uses `HashPartitioner`; the process verifier independently reconstructs the ring and FNV-1a key hash. Duplicate versions encode source-node ID in the high 16 bits and source row in the low 48 bits. First/last/reject semantics and deterministic field tie-breaking are retained.

## TCP protocol

The fixed 20-byte header contains magic `DKV1`, protocol version, message type, reserved byte, sender ID, destination ID and payload length. Header and payload integers use network byte order. Record fields carry explicit string/int32 tags. The receiver validates type, identity, schema, exact payload consumption and the 16 MiB maximum before allocating payload memory.

Message flow on peer sockets: `Hello -> HelloAck -> Batch* -> End`. After all peers have ended, each worker connects to the coordinator and sends `AuditStart -> SnapshotRecord* -> SnapshotEnd`. A receiver rejects records that do not belong to its node according to the independent verification ring. `send_all`/`recv_all` handle partial transfers and interrupted POSIX calls. Socket timeouts bound stalled peers.

## Verification

The coordinator rereads source files, independently parses valid rows, computes expected owner and duplicate winners, then accepts an actual-record stream from each worker. It checks every key, field vector and version, checks ownership, removes matched expected entries, and fails if unexpected or missing entries remain. This is exact record comparison, not digest-only verification. The expected map still consumes coordinator memory proportional to unique key count; an external-memory verifier is a future optimization for larger-than-memory workloads.
