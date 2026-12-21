
#include "dkv/Config.h"
#include "dkv/DistributedLoader.h"
#include "dkv/HashPartitioner.h"
#include "dkv/NodeStorage.h"
#include "dkv/RecordParser.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iomanip>
#include <iostream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

namespace
{

// ------------------------------------------------------------
// Common test helpers
// ------------------------------------------------------------

void require(bool condition, const std::string& message)
{
    if (!condition)
    {
        throw std::runtime_error(message);
    }
}

void printTestDetails(const std::string& testName)
{
    std::cout << "\n  Test details: " << testName << "\n"
              << "  ---------------------------------------\n";
}

template <typename Value> void printMetric(const std::string& label, const Value& value)
{
    std::cout << "  " << std::left << std::setw(25) << label << ": " << value << '\n';
}

void runTest(const std::string& testName, const std::function<void()>& test)
{
    try
    {
        test();
        std::cout << "[PASS] " << testName << '\n';
    }
    catch (const std::exception& ex)
    {
        std::cout << "[FAIL] " << testName << " : " << ex.what() << '\n';
        throw;
    }
}

std::filesystem::path writeFile(const std::string& name, const std::string& contents)
{
    const auto path = std::filesystem::temp_directory_path() / name;

    std::ofstream output(path, std::ios::binary);

    if (!output)
    {
        throw std::runtime_error("Unable to create test file: " + path.string());
    }

    output << contents;

    if (!output)
    {
        throw std::runtime_error("Unable to write test file: " + path.string());
    }

    return path;
}

dkv::Config baseConfig(std::size_t nodeCount)
{
    dkv::Config config;

    config.nodeCount = nodeCount;
    config.fields = {{"name", dkv::FieldType::String}, {"age", dkv::FieldType::Int32}};

    config.queueCapacity = 8;
    config.maxRecordBytes = 64;

    return config;
}

// ------------------------------------------------------------
// 1. Hash partitioning
// ------------------------------------------------------------

void testStablePartition()
{
    require(dkv::HashPartitioner::hash("alpha") == dkv::HashPartitioner::hash("alpha"),
            "Hash must be deterministic");

    const auto hash = dkv::HashPartitioner::hash("alpha");
    const auto owner = dkv::HashPartitioner::owner("alpha", 3);
    printTestDetails("Stable Partitioning");
    printMetric("Sample key", "alpha");
    printMetric("Deterministic hash", hash);
    printMetric("Owner with 3 nodes", owner);

    require(owner < 3, "Owner out of range");
}

void testLoadBalance()
{
    constexpr std::size_t recordCount = 100000;

    std::array<std::size_t, 3> buckets{};

    for (std::size_t i = 0; i < recordCount; ++i)
    {
        const auto owner = dkv::HashPartitioner::owner("key" + std::to_string(i), 3);

        buckets[owner]++;
    }

    const auto [minimum, maximum] = std::minmax_element(buckets.begin(), buckets.end());
    const double average = static_cast<double>(recordCount) / buckets.size();
    const double spread = static_cast<double>(*maximum - *minimum) / average;
    printTestDetails("Load Balance");
    printMetric("Records distributed", recordCount);
    for (std::size_t i = 0; i < buckets.size(); ++i)
        printMetric("Node " + std::to_string(i) + " records", buckets[i]);
    printMetric("Minimum node count", *minimum);
    printMetric("Maximum node count", *maximum);
    printMetric("Distribution spread (%)", spread * 100.0);
    printMetric("Allowed spread (%)", "< 5.0");
    require(spread < 0.05, "Load distribution spread exceeds the 5% test tolerance");
}

void testVirtualPartitionMovement()
{
    constexpr std::size_t keyCount = 20000;
    std::size_t moved = 0;
    for (std::size_t i = 0; i < keyCount; ++i)
    {
        const auto key = "movement-key-" + std::to_string(i);
        const auto before = dkv::HashPartitioner::owner(key, 3);
        const auto after = dkv::HashPartitioner::owner(key, 4);
        if (before != after)
            ++moved;
    }
    const double movement = static_cast<double>(moved) / keyCount;
    printTestDetails("Virtual-Partition Membership Change");
    printMetric("Keys evaluated", keyCount);
    printMetric("Keys moved from 3 to 4 nodes", moved);
    printMetric("Movement percentage", movement * 100.0);
    printMetric("Expected range (%)", "15 to 35");
    require(movement > 0.15 && movement < 0.35,
            "Adding a node should move approximately one quarter of keys");
}

void testPerformance()
{
    const auto start = std::chrono::steady_clock::now();

    for (int i = 0; i < 100000; ++i)
    {
        (void)dkv::HashPartitioner::owner("key" + std::to_string(i), 3);
    }

    const auto finish = std::chrono::steady_clock::now();

    const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(finish - start);

    printTestDetails("Hash Performance");
    printMetric("Hash ownership operations", 100000);
    printMetric("Elapsed time (ms)", elapsed.count());
    printMetric("Maximum allowed time (ms)", 5000);
    printMetric("Operations per second",
                elapsed.count() == 0 ? 0.0 : 100000000.0 / elapsed.count());
    require(elapsed.count() < 5000, "Hash partition performance test failed");
}

// ------------------------------------------------------------
// 2. Record parser
// ------------------------------------------------------------

void testParser()
{
    auto config = baseConfig(1);
    dkv::RecordParser parser(config);

    const auto record = parser.parse("key1\tAlice\t42", 7);

    require(record.key == "key1", "Wrong key");

    require(std::get<std::int32_t>(record.fields.at(1)) == 42, "Wrong int32 value");

    bool failed = false;

    try
    {
        (void)parser.parse("key2\tBob\t999999999999", 8);
    }
    catch (const std::exception&)
    {
        failed = true;
    }

    printTestDetails("Record Parser");
    printMetric("Parsed key", record.key);
    printMetric("Parsed string field", std::get<std::string>(record.fields.at(0)));
    printMetric("Parsed int32 field", std::get<std::int32_t>(record.fields.at(1)));
    printMetric("Out-of-range int32 rejected", failed ? "YES" : "NO");
    require(failed, "Out-of-range int32 must fail");
}

void testStringWhitespaceAndOverflow()
{
    auto config = baseConfig(1);
    dkv::RecordParser parser(config);

    const auto record = parser.parse("key\t  keep spaces  \t7", 1);

    require(std::get<std::string>(record.fields[0]) == "  keep spaces  ",
            "String whitespace must be preserved");

    bool failed = false;

    try
    {
        (void)parser.parse("key\tvalue\t999999999999", 2);
    }
    catch (const std::exception&)
    {
        failed = true;
    }

    printTestDetails("String Whitespace and Overflow");
    printMetric("Whitespace-preserved value", "[" + std::get<std::string>(record.fields[0]) + "]");
    printMetric("String length", std::get<std::string>(record.fields[0]).size());
    printMetric("Overflow input rejected", failed ? "YES" : "NO");
    require(failed, "Int32 overflow was accepted");
}

// ------------------------------------------------------------
// 3. Multi-node loading and duplicate handling
// ------------------------------------------------------------

void testMultiNodeAndDuplicates()
{
    const auto file0 = writeFile("dkv_node0.tsv", "same\tFirst\t10\n"
                                                  "key-a\tAlice\t20\n"
                                                  "same\tLast\t11\n");

    const auto file1 = writeFile("dkv_node1.tsv", "key-b\tBob\t30\n"
                                                  "same\tLater\t12\n");

    auto config = baseConfig(3);
    config.nodes = {{0, file0}, {1, file1}};
    config.duplicatePolicy = dkv::DuplicatePolicy::LastWriteWins;

    dkv::DistributedLoader loader(config);
    const auto stats = loader.run();

    std::size_t totalSent = 0;
    std::size_t totalReceived = 0;

    for (const auto& nodeStats : stats.perNode)
    {
        totalSent += nodeStats.sent;
        totalReceived += nodeStats.received;
    }

    // Calculate total unique keys stored across all nodes.
    std::size_t totalStoredKeys = 0;

    for (const auto& node : loader.nodes())
    {
        totalStoredKeys += node->size();
    }

    printTestDetails("Multi Node and Duplicates");
    printMetric("Nodes configured", config.nodeCount);
    printMetric("Nodes with input files", config.nodes.size());
    printMetric("Input records", stats.inputRecords);
    printMetric("Parsed records", stats.parsedRecords);
    printMetric("Queued records", stats.queuedRecords);
    printMetric("Sent records", totalSent);
    printMetric("Received records", totalReceived);
    printMetric("Unique inserted", stats.insertedRecords);
    printMetric("Duplicate records", stats.duplicateRecords);
    printMetric("Rejected records", stats.rejectedRecords);
    printMetric("Total stored keys", totalStoredKeys);
    const bool ownershipVerified = loader.verify();
    printMetric("Ownership verification", ownershipVerified ? "PASS" : "FAIL");

    require(stats.inputRecords == 5, "Expected five input records");

    require(stats.parsedRecords == 5, "Expected five parsed records");

    require(stats.queuedRecords == 5, "Expected five queued records");

    require(totalSent == 5, "Expected five sent records");

    require(totalReceived == 5, "Expected five received records");

    require(stats.insertedRecords == 3, "Expected three unique inserted records");

    require(stats.duplicateRecords == 2, "Expected two duplicate occurrences");

    require(stats.rejectedRecords == 0, "Unexpected rejected rows");

    require(totalStoredKeys == 3, "Expected three unique keys in storage");

    require(ownershipVerified, "Ownership verification failed");
}

void testGetAndDeterministicPolicies()
{
    const auto file0 = writeFile("dkv_a.tsv", "same\tLOW\t1\n");

    const auto file1 = writeFile("dkv_b.tsv", "same\tHIGH\t2\n");

    for (const auto policy : {dkv::DuplicatePolicy::FirstWriteWins, dkv::DuplicatePolicy::Reject})
    {
        auto config = baseConfig(2);

        config.nodes = {{0, file0}, {1, file1}};

        config.duplicatePolicy = policy;

        dkv::DistributedLoader loader(config);

        const auto stats = loader.run();

        require(stats.inputRecords == 2 && stats.parsedRecords == 2 && stats.queuedRecords == 2,
                "Input or queue statistics incorrect");

        require(stats.insertedRecords == 1 && stats.duplicateRecords == 1,
                "Duplicate accounting incorrect");

        require(stats.rejectedRecords == (policy == dkv::DuplicatePolicy::Reject ? 1U : 0U),
                "Reject statistics incorrect");

        const auto owner = dkv::HashPartitioner::owner("same", 2);

        const auto stored = loader.nodes()[owner]->get("same");

        require(stored.has_value(), "Get API failed");

        const bool verified = loader.verify();

        printTestDetails("Get and Deterministic Duplicate Policies");
        printMetric("Duplicate policy",
                    policy == dkv::DuplicatePolicy::Reject ? "Reject" : "FirstWriteWins");
        printMetric("Input / parsed / queued", "2 / " + std::to_string(stats.parsedRecords) +
                                                   " / " + std::to_string(stats.queuedRecords));
        printMetric("Inserted / duplicates", std::to_string(stats.insertedRecords) + " / " +
                                                 std::to_string(stats.duplicateRecords));
        printMetric("Rejected records", stats.rejectedRecords);
        printMetric("Owner node for key 'same'", owner);
        printMetric("Stored value", std::get<std::string>(stored->fields[0]));
        printMetric("Owner received records", stats.perNode[owner].received);
        printMetric("Verification", verified ? "PASS" : "FAIL");
        require(verified, "Independent verification failed");

        require(std::get<std::string>(stored->fields[0]) == "LOW",
                "First-write/reject policy returned unexpected value");

        require(stats.perNode.size() == 2 && stats.perNode[0].sent == 1 &&
                    stats.perNode[1].sent == 1,
                "Per-node sent counters incorrect");

        require(stats.perNode[owner].received == 2, "Per-node received counter incorrect");
    }

    auto config = baseConfig(2);

    config.nodes = {{0, file0}, {1, file1}};

    config.duplicatePolicy = dkv::DuplicatePolicy::LastWriteWins;

    dkv::DistributedLoader loader(config);

    const auto lastWriteStats = loader.run();

    const auto owner = dkv::HashPartitioner::owner("same", 2);

    const auto stored = loader.nodes()[owner]->get("same");

    require(stored.has_value(), "Last-write-wins get failed");

    printMetric("Last-write-wins input records", lastWriteStats.inputRecords);
    printMetric("Last-write-wins inserted", lastWriteStats.insertedRecords);
    printMetric("Last-write-wins duplicates", lastWriteStats.duplicateRecords);
    printMetric("Last-write-wins stored value", std::get<std::string>(stored->fields[0]));
    require(std::get<std::string>(stored->fields[0]) == "HIGH",
            "Last-write version ordering incorrect");

    require(loader.verify(), "Last-write verification failed");

    std::filesystem::remove(file0);
    std::filesystem::remove(file1);
}

// ------------------------------------------------------------
// 4. Duplicate version ordering
// ------------------------------------------------------------

void testVersionOrderingIndependentOfArrival()
{
    for (const auto policy : {dkv::DuplicatePolicy::FirstWriteWins, dkv::DuplicatePolicy::Reject})
    {
        dkv::NodeStorage node(0);

        dkv::Record newer;
        newer.key = "k";
        newer.fields.emplace_back(std::string("version-2"));
        newer.version = 2;

        dkv::Record older;
        older.key = "k";
        older.fields.emplace_back(std::string("version-1"));
        older.version = 1;

        require(node.store(std::move(newer), policy) == dkv::StoreResult::Inserted,
                "Initial version insert failed");

        const auto result = node.store(std::move(older), policy);

        require(result == (policy == dkv::DuplicatePolicy::Reject
                               ? dkv::StoreResult::RejectedDuplicate
                               : dkv::StoreResult::DuplicateIgnored),
                "Duplicate result incorrect");

        const auto stored = node.get("k");

        require(stored.has_value(), "Stored record is missing");

        printTestDetails("Version Ordering");
        printMetric("Duplicate policy",
                    policy == dkv::DuplicatePolicy::Reject ? "Reject" : "FirstWriteWins");
        printMetric("Arrival order", "version-2 then version-1");
        printMetric("Stored winner", std::get<std::string>(stored->fields[0]));
        printMetric("Older arrival result", result == dkv::StoreResult::RejectedDuplicate
                                                ? "RejectedDuplicate"
                                                : "DuplicateIgnored");
        require(std::get<std::string>(stored->fields[0]) == "version-1",
                "Winner depended on arrival order");
    }
}

// ------------------------------------------------------------
// 5. Oversized records and malformed input
// ------------------------------------------------------------

void testOversizedLineAndRejectPolicy()
{
    const auto file = writeFile("dkv_oversized.tsv",
                                "this-key-and-record-is-deliberately-much-longer-than-limit\tX\t1\n"
                                "same\tFirst\t1\n"
                                "same\tSecond\t2\n");

    auto config = baseConfig(1);

    config.maxRecordBytes = 16;
    config.nodes = {{0, file}};

    config.duplicatePolicy = dkv::DuplicatePolicy::Reject;

    dkv::DistributedLoader loader(config);

    const auto stats = loader.run();

    printTestDetails("Oversized Line and Reject Policy");
    printMetric("Physical input rows", stats.inputRecords);
    printMetric("Inserted records", stats.insertedRecords);
    printMetric("Duplicate occurrences", stats.duplicateRecords);
    printMetric("Rejected records", stats.rejectedRecords);
    printMetric("Maximum record bytes", config.maxRecordBytes);
    printMetric("Stored keys", loader.nodes().front()->size());
    require(stats.inputRecords == 3, "Expected three physical input rows");
    require(stats.insertedRecords == 1, "Expected one inserted row");
    require(stats.rejectedRecords == 2, "Expected two rejected rows");
    require(stats.duplicateRecords == 1, "Expected one duplicate occurrence");

    require(loader.nodes().front()->size() == 1, "Reject policy must retain one value");

    std::filesystem::remove(file);
}

void testRejectMalformedAndOversize()
{
    const auto file = writeFile("dkv_bad.tsv", std::string(200, 'x') + "\n"
                                                                       "k\tvalid\t1\n");

    auto config = baseConfig(1);

    config.maxRecordBytes = 32;
    config.nodes = {{0, file}};

    dkv::DistributedLoader loader(config);

    const auto stats = loader.run();

    printTestDetails("Malformed and Oversized Records");
    printMetric("Physical input rows", stats.inputRecords);
    printMetric("Maximum record bytes", config.maxRecordBytes);
    printMetric("Rejected records", stats.rejectedRecords);
    printMetric("Inserted records", stats.insertedRecords);
    printMetric("Verification", loader.verify() ? "PASS" : "FAIL");
    require(stats.inputRecords == 2 && stats.rejectedRecords == 1 && stats.insertedRecords == 1,
            "Oversized line statistics incorrect");

    require(loader.verify(), "Verification failed with rejected oversized row");

    std::filesystem::remove(file);
}

// ------------------------------------------------------------
// 6. Configuration tests
// ------------------------------------------------------------

void testConfigFile()
{
    const auto path = writeFile("dkv_config_test.ini", "nodes=2\n"
                                                       "schema=name:string,age:int32\n"
                                                       "node.0.file=source.tsv\n"
                                                       "queue_capacity=32\n"
                                                       "duplicate_policy=reject\n");

    const auto config = dkv::Config::load(path);

    require(config.nodeCount == 2, "Config node count mismatch");
    printTestDetails("Config File Loading");
    printMetric("Node count", config.nodeCount);
    printMetric("Schema field count", config.fields.size());
    printMetric("Queue capacity", config.queueCapacity);
    printMetric("Duplicate policy", "Reject");
    require(config.fields.size() == 2, "Config schema mismatch");

    std::filesystem::remove(path);
}

void testInvalidConfigurationBounds()
{
    const auto negative = writeFile("dkv_negative_config.ini", "nodes=2\n"
                                                               "queue_capacity=-1\n"
                                                               "schema=name:string\n");

    bool negativeFailed = false;

    try
    {
        (void)dkv::Config::load(negative);
    }
    catch (const std::exception&)
    {
        negativeFailed = true;
    }

    printTestDetails("Invalid Configuration Bounds");
    printMetric("Negative queue capacity rejected", negativeFailed ? "YES" : "NO");
    require(negativeFailed, "Negative numeric configuration must fail");

    std::filesystem::remove(negative);

    const auto invalidNode = writeFile("dkv_invalid_node_config.ini", "nodes=2\n"
                                                                      "schema=name:string\n"
                                                                      "node.4.file=x.tsv\n");

    bool nodeFailed = false;

    try
    {
        (void)dkv::Config::load(invalidNode);
    }
    catch (const std::exception&)
    {
        nodeFailed = true;
    }

    printMetric("Node ID outside nodeCount rejected", nodeFailed ? "YES" : "NO");
    require(nodeFailed, "Node ID outside nodeCount must fail");

    std::filesystem::remove(invalidNode);
}

void testConfigRelativePaths()
{
    const auto directory = std::filesystem::temp_directory_path() / "dkv_cfg_test";

    std::filesystem::create_directories(directory);

    const auto configPath = directory / "config.ini";

    {
        std::ofstream output(configPath);

        output << "nodes=1\n"
               << "key_type=int32\n"
               << "schema=name:string,age:int32\n"
               << "node.0.file=data.tsv\n";
    }

    const auto config = dkv::Config::load(configPath);

    require(config.keyType == dkv::KeyType::Int32, "Key type configuration ignored");

    require(config.nodes[0].inputFile == directory / "data.tsv",
            "Input path is not relative to config file");

    auto parserConfig = baseConfig(1);
    parserConfig.keyType = dkv::KeyType::Int32;

    dkv::RecordParser parser(parserConfig);

    const auto normalizedKey = parser.parse("00042\tN\t5", 1).key;
    printTestDetails("Config Relative Paths");
    printMetric("Configured key type", "Int32");
    printMetric("Resolved input path", config.nodes[0].inputFile.string());
    printMetric("Normalized key", normalizedKey);
    require(normalizedKey == "42", "Int32 key was not normalized");

    std::filesystem::remove_all(directory);
}

// ------------------------------------------------------------
// 7. Receiver without local input file
// ------------------------------------------------------------

void testNoLocalFileOnReceiver()
{
    const auto file = writeFile("dkv_source.tsv", "key-z\tZed\t9\n");

    auto config = baseConfig(2);

    config.nodes = {{0, file}};

    dkv::DistributedLoader loader(config);

    (void)loader.run();

    printTestDetails("Receiver Without Local File");
    printMetric("Configured cluster nodes", config.nodeCount);
    printMetric("Nodes with local input", config.nodes.size());
    printMetric("Receiver-only node", "Node 1");
    printMetric("Ownership verification", loader.verify() ? "PASS" : "FAIL");
    require(loader.verify(), "Ownership verification failed for receiver-only node");

    std::filesystem::remove(file);
}

// ------------------------------------------------------------
// 8. Large input file test
// ------------------------------------------------------------

void testLargeFile()
{
    const auto file = writeFile("dkv_large.tsv", "key1\tAlice\t10\n"
                                                 "key2\tBob\t20\n"
                                                 "key3\tChris\t30\n");

    auto config = baseConfig(1);
    config.nodes = {{0, file}};

    dkv::DistributedLoader loader(config);

    const auto stats = loader.run();

    printTestDetails("Large File");
    printMetric("Input rows in current test fixture", stats.inputRecords);
    printMetric("Parsed records", stats.parsedRecords);
    printMetric("Inserted records", stats.insertedRecords);
    printMetric("Note", "Current fixture contains 3 rows; this is not a large-scale benchmark");
    require(stats.inputRecords == 3, "Large file test failed");

    std::filesystem::remove(file);
}

// ------------------------------------------------------------
// 9. Concurrent loading and verification
// ------------------------------------------------------------

void testConcurrentLoadAndVerification()
{
    std::string data;

    for (int i = 0; i < 4000; ++i)
    {
        data += "key" + std::to_string(i) + "\tvalue\t" + std::to_string(i % 100) + "\n";
    }

    const auto file0 = writeFile("dkv_concurrent0.tsv", data);

    const auto file1 = writeFile("dkv_concurrent1.tsv", data);

    auto config = baseConfig(5);

    config.nodes = {{0, file0}, {1, file1}};

    config.queueCapacity = 3;

    dkv::DistributedLoader loader(config);

    const auto stats = loader.run();

    require(stats.queuedRecords == 8000, "Concurrent queued count incorrect");

    require(stats.insertedRecords == 4000 && stats.duplicateRecords == 4000,
            "Concurrent duplicate accounting incorrect");

    require(loader.verify(), "Concurrent independent verification failed");

    std::size_t total = 0;

    for (const auto& node : loader.nodes())
    {
        total += node->size();
    }

    require(total == 4000, "Cluster unique count incorrect");

    printTestDetails("Concurrent Load and Verification");
    printMetric("Input files", 2);
    printMetric("Rows per input file", 4000);
    printMetric("Queue capacity", config.queueCapacity);
    printMetric("Queued records", stats.queuedRecords);
    printMetric("Inserted unique records", stats.insertedRecords);
    printMetric("Duplicate records", stats.duplicateRecords);
    printMetric("Stored keys across nodes", total);
    printMetric("Verification", loader.verify() ? "PASS" : "FAIL");

    std::filesystem::remove(file0);
    std::filesystem::remove(file1);
}

// ------------------------------------------------------------
// 10. Concurrent storage race test
// ------------------------------------------------------------

void testConcurrentStorageRaceStress()
{
    dkv::NodeStorage node(0);

    constexpr int threadCount = 8;
    constexpr int keyCount = 500;

    std::vector<std::thread> writers;

    for (int worker = 0; worker < threadCount; ++worker)
    {
        writers.emplace_back(
            [worker, &node]()
            {
                for (int key = 0; key < keyCount; ++key)
                {
                    dkv::Record record;

                    record.key = "race-key-" + std::to_string(key);

                    record.fields.emplace_back("worker-" + std::to_string(worker));

                    record.version = static_cast<std::uint64_t>(worker * 1000 + key);

                    (void)node.store(std::move(record), dkv::DuplicatePolicy::FirstWriteWins);
                }
            });
    }

    for (auto& writer : writers)
    {
        writer.join();
    }

    printTestDetails("Concurrent Storage Race Stress");
    printMetric("Writer threads", threadCount);
    printMetric("Unique keys per writer", keyCount);
    printMetric("Total store attempts", threadCount * keyCount);
    printMetric("Final stored keys", node.size());
    printMetric("Expected stored keys", keyCount);
    require(node.size() == keyCount, "Concurrent storage lost or duplicated keys");

    for (int key = 0; key < keyCount; ++key)
    {
        const auto stored = node.get("race-key-" + std::to_string(key));

        require(stored.has_value(), "Concurrent storage key missing");

        require(stored->version == static_cast<std::uint64_t>(key),
                "Concurrent first-write winner was arrival-dependent");
    }
}

// ------------------------------------------------------------
// 11. Verification must reread source data
// ------------------------------------------------------------

void testVerificationRereadsSource()
{
    const auto file = writeFile("dkv_verify_source.tsv", "key\toriginal\t7\n");

    auto config = baseConfig(1);
    config.nodes = {{0, file}};

    dkv::DistributedLoader loader(config);

    (void)loader.run();

    require(loader.verify(), "Verification failed for unchanged input");

    {
        std::ofstream output(file, std::ios::binary | std::ios::trunc);

        output << "key\tchanged\t7\n";
    }

    const bool changedSourceVerification = loader.verify();
    printTestDetails("Verification Rereads Source");
    printMetric("Verification before source mutation", "PASS");
    printMetric("Source field changed", "original -> changed");
    printMetric("Verification after mutation",
                changedSourceVerification ? "UNEXPECTED PASS" : "EXPECTED FAIL");
    require(!changedSourceVerification, "Verification did not detect changed source field value");

    std::filesystem::remove(file);
}

} // namespace

// ------------------------------------------------------------
// Main test runner
// ------------------------------------------------------------

int main()
{
    try
    {
        runTest("Stable Partitioning", testStablePartition);
        runTest("Load Balance", testLoadBalance);
        runTest("Virtual-Partition Membership Change", testVirtualPartitionMovement);
        runTest("Hash Performance", testPerformance);

        runTest("Record Parser", testParser);
        runTest("String Whitespace and Overflow", testStringWhitespaceAndOverflow);

        runTest("Multi Node and Duplicates", testMultiNodeAndDuplicates);
        runTest("Get and Deterministic Duplicate Policies", testGetAndDeterministicPolicies);
        runTest("Version Ordering", testVersionOrderingIndependentOfArrival);

        runTest("Oversized Line and Reject Policy", testOversizedLineAndRejectPolicy);
        runTest("Malformed and Oversized Records", testRejectMalformedAndOversize);

        runTest("Config File Loading", testConfigFile);
        runTest("Invalid Configuration Bounds", testInvalidConfigurationBounds);
        runTest("Config Relative Paths", testConfigRelativePaths);

        runTest("Receiver Without Local File", testNoLocalFileOnReceiver);
        runTest("Large File", testLargeFile);

        runTest("Concurrent Load and Verification", testConcurrentLoadAndVerification);
        runTest("Concurrent Storage Race Stress", testConcurrentStorageRaceStress);

        runTest("Verification Rereads Source", testVerificationRereadsSource);

        std::cout << "\n==================================\n"
                  << "TOTAL RESULT : PASS\n"
                  << "==================================\n";

        return 0;
    }
    catch (const std::exception&)
    {
        std::cout << "\n==================================\n"
                  << "TOTAL RESULT : FAIL\n"
                  << "==================================\n";

        return 1;
    }
}