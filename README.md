# DistributedKV

DistributedKV is a C++20 distributed key-value loading prototype. The default runner starts independent node worker processes, routes TSV records using a stable virtual-partition consistent-hash ring (16,384 virtual partitions per node), applies deterministic duplicate resolution, and performs an exact per-node audit.

## Architecture

- `dkv_loader` launches independent node workers and performs final exact verification.
- `dkv_node` is a separate OS process for each logical node. Each worker reads only its own configured input file and owns exactly one `NodeStorage` instance.
- Nodes establish one full-duplex TCP connection per peer. Same-owner records are inserted directly into the source node's store; only remote-owner batches cross the network.
- The coordinator does not own live node storage. After peer end-of-stream, each worker connects to the coordinator and streams its exact stored records for audit.
- The existing `MockTransport` and `DistributedLoader` remain available to the unit-test suite for fast in-process tests.
- The TCP frame has a `DKV1` magic value, protocol version, message type, sender, destination and payload length. Integer fields are serialized explicitly in network byte order. Payloads are limited to 16 MiB.
- Socket sends and receives loop until the complete requested buffer is transferred, retry interrupted POSIX calls, and use configured send/receive timeouts. Socket and child-process handles are RAII-owned.
- The coordinator independently reconstructs expected key/value/version winners and compares each actual record and its expected owner. Counts and fingerprints are supplemental, not the verification proof. The supplied 7.5-million-row benchmark measured approximately 1.37% max-to-min unique-key spread relative to the average; this is dataset-specific, not a universal guarantee.
## Requirements

- CMake 3.20+
- C++20 compiler: GCC/Clang on Linux or MSVC with Visual Studio 2022 on Windows
- POSIX sockets on Linux; Winsock on Windows

## Build and test

Linux:

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DDKV_BUILD_TESTS=ON -DDKV_WARNINGS_AS_ERRORS=ON
cmake --build build --parallel
ctest --test-dir build --output-on-failure
```

Windows (Developer PowerShell):

```powershell
cmake -S . -B build\vs2022 -A x64 -DDKV_BUILD_TESTS=ON -DDKV_WARNINGS_AS_ERRORS=ON
cmake --build build\vs2022 --config Release --parallel
ctest --test-dir build\vs2022 -C Release --output-on-failure
```

Run from the project root:

```bash
./build/dkv_loader config/config.ini
```

The coordinator locates `dkv_node` beside its own executable. Both executables must be built into the same directory.

## Configuration

```ini
nodes=3
schema=name:string,age:int32
key_type=string
duplicate_policy=last_write_wins
batch_size=64
max_record_bytes=1048576
base_port=39000
socket_timeout_ms=30000
expected_keys_per_node=600000

node.0.file=../data/node0.tsv
node.1.file=../data/node1.tsv
node.2.file=../data/node2.tsv
```

- Each worker listens on `base_port + node_id` on loopback; the coordinator audit listener uses `base_port + nodes`. Select an unused contiguous port range of `nodes + 1` ports when running multiple clusters concurrently.
- `expected_keys_per_node` is an optional pre-allocation estimate. The default value of 600,000 is aligned with the supplied generator's default 500,000-key-per-source workload plus shared keys; change it when the generator settings or input cardinality differ. Set it to `0` to disable reservation rather than risk excessive allocation.
- Paths are resolved relative to the configuration file.
- Input is tab-separated: `key<TAB>field1<TAB>field2...`.

## Tests

CTest includes:
- Existing 19 in-process unit scenarios through `dkv_tests`.
- Multi-process integration tests for every supported cluster size (1–5 workers).
- A 3-worker case with a duplicate key originating in two different input files, exercising deterministic cross-source duplicate resolution and exact remote verification.

The current test suite does not yet simulate abrupt worker termination, deliberate malformed frames, or constrained partial socket writes. Those remain explicit hardening tests. Windows/MSVC must be built and exercised on a Windows host; Linux results do not establish Windows runtime correctness.

## Data generation

The generator writes benchmark TSV files under `data/`:

```bash
python3 scripts/generate_data.py --nodes 3 --records-per-node 2500000 --unique-keys-per-node 500000
```

The generator is intentionally separate from build/run scripts so a normal build does not overwrite input data.

## Design and review notes

See `docs/architecture.md`, `docs/workflow.md`, `docs/bottlenecks.md`, `docs/scaling.md`, and `REFACTOR_STATUS.md` for architecture, lifecycle, known limitations, performance considerations, risks and acceptance status.
