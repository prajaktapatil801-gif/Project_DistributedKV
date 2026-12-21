# Runtime workflow

1. Coordinator loads and validates the configuration, creates its audit listener, and launches one `dkv_node` process per configured node.
2. Each node binds its peer listener. Nodes establish one full-duplex connection per peer using `Hello`/`HelloAck` handshakes.
3. Each node reads only its own configured TSV file with a bounded 4 MiB chunk reader; oversized lines are discarded without retaining their full contents.
4. Parsing and hashing occur outside node storage locks. Same-owner records are batch-inserted directly into that node's `NodeStorage`; remote-owner records are sent to the owning peer in bounded frames.
5. Receiving nodes validate sender/destination, schema, frame size and ownership, then apply each batch under one storage lock.
6. Each source sends end-of-stream to every peer. Receiver threads finish after receiving EOS from all peers.
7. Each node connects to the coordinator and streams its exact stored records plus per-node counters.
8. Coordinator independently rebuilds expected winners, compares every returned key, field vector and version, verifies ownership, and reports PASS only when no expected entries remain and no unexpected entries were received.
9. RAII destructors close sockets and reap/terminate child processes on normal return or exceptions.
