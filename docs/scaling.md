# Scaling and benchmark guidance

The project supports 1–5 configured workers. Consistent hashing uses 16,384 virtual partitions per node. On the supplied 7.5-million-row benchmark, per-node unique counts were 405,735 / 409,923 / 404,342 (approximately 1.37% max-to-min spread relative to the average). The latest Linux run completed in about 14.4 seconds (~522,000 input rows/sec), with coordinator peak RSS about 339 MB and worker peak RSS about 125–126 MB each. Treat these as measurements for this dataset and environment, not universal guarantees. Re-measure after changing the key distribution or node count.

Measure at least:
- per-node unique records and duplicate rows;
- records read, parsed, rejected, queued and transferred;
- per-node resident memory and peak RSS (including child processes, not only coordinator RSS);
- load and verification duration separately;
- throughput and distribution spread across nodes.

Run the same generated input and compiler build for each node count. The generator defaults to 2.5 million physical rows and 500,000 distinct node-specific keys per input file, plus a shared-key namespace. Change `expected_keys_per_node` to reflect actual expected unique ownership cardinality. Do not claim a target balance percentage until measured on the actual dataset.

Current limitations: exact expected-map memory and full-record audit bandwidth can become bottlenecks. An external-memory verifier is the next scaling step. Windows performance and process behavior require measurements on Windows; Linux results are not portable performance claims.
