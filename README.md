# Lake Loader

Lake loader is a tool to benchmark incremental load (writes) to data lakes and warehouses. The tool generates input datasets with configurations to cover different aspects of load patterns - number of records, number of partitions, record size, update to insert ratio, distribution of inserts & updates across partitions and total number of rounds of incremental loads to perform. 

The tool consists of two main components:

**Change data generator** This component takes a specified L pattern and generates rounds of inputs. Each input round has change records, which can be either an insert or an update to an insert in a prior input round.

**Incremental Loader** The loader component implements best practices for loading data into various open table formats using popular cloud data platforms like AWS EMR, Databricks and Snowflake. Round 0 is specially designed to perform a one-time bulk load using the preferred bulk loading methods for the data platform. Round 1 and above simply perform incremental loads using pre-generated input change records from each round.

![Figure: Shows the Lake Loader tool's high-level functioning to benchmark incremental loads across popular cloud data platforms.
](src/main/resources/images/lakeLoaderArch.png)


### Building

Lake loader targets **Spark 4.0 / Scala 2.13 / Java 17** by default:

```bash
mvn clean package             # Spark 4.0, Scala 2.13, Java 17  (default)
mvn -Pspark3 clean package    # Spark 3.5, Scala 2.12, Java 11
```

The default moved to Spark 4.0 because both Iceberg 1.11.0 and the VARIANT type require it — see
[Engine Compatibility](#engine-compatibility).

### Formatting

Run `mvn scalafmt:format` to apply scala formatting.

### Engine Compatibility

Lake loader requires Spark to generate and load the dataset. Two builds are published from this repo:

| Build | Spark | Scala | Cluster Java | Iceberg | Delta | VARIANT |
|-------|-------|-------|--------------|---------|-------|---------|
| default (`mvn package`)  | 4.0.0 | 2.13 | 17 | 1.11.0 | 4.0.0 | yes |
| `-Pspark3`               | 3.5.3 | 2.12 | 17 (see below) | 1.11.0 | 3.3.2 | **no** |

Things to know before picking a build:

* **Iceberg 1.11.0 jars are compiled for Java 17** (1.9.0 was Java 11). Writing Iceberg tables requires the Spark cluster — driver *and* executors — to run on Java 17, on both builds. Spark 3.5 itself runs on Java 11, so the `-Pspark3` build only needs Java 17 when the target format is Iceberg.
* **VARIANT is Spark 4 only.** Spark 3.5 has no `VariantType`, and `iceberg-spark-runtime-3.5` ships no variant readers or writers. On the `-Pspark3` build, `--num-variant-columns` fails fast with a message telling you to rebuild; see [VARIANT Columns](#variant-columns).
* Both builds run the same code except for a small set of Spark-internal touch points under `src/main/scala-spark3` / `src/main/scala-spark4` (`CatalystUtil`, `VariantUtil`).

## Component Overview

Lake Loader provides two main ways to use its components:

1. **Scala API**: Use the components programmatically within spark-shell or notebooks by importing the classes and calling methods
2. **Command-Line Interface (CLI)**: Use spark-submit with command-line arguments for automated scripts and workflows

Both interfaces support the same parameters and functionality. The parameter reference tables below show both the Scala API parameter names and CLI flags.

## ChangeDataGenerator Parameters

The ChangeDataGenerator component generates change data with configurable patterns for benchmarking.

**Scala API:**
```scala
// Constructor
new ChangeDataGenerator(spark: SparkSession, numRounds: Int)

// Main method
def generateWorkload(
  outputPath: String,
  roundsDistribution: List[Long],
  numColumns: Int = 10,
  recordSize: Int = 1024,
  updateRatio: Float = 0.5f,
  totalPartitions: Int = -1,
  partitionDistributionMatrixOpt: Option[List[List[Double]]] = None,
  datagenFileSize: Int = 128 * 1024 * 1024,
  skipIfExists: Boolean = false,
  startRound: Int = 0,
  primaryKeyType: KeyType = KeyType.Random,
  updatePatterns: UpdatePatterns = UpdatePatterns.Uniform,
  numPartitionsToUpdate: Int = -1,
  zipfianShape: Double = 2.93,
  avroSchemaPath: Option[String] = None,
  sparkSchemaPath: Option[String] = None,
  variantSpec: VariantSpec = VariantSpec.disabled
)
```

**CLI:**
```bash
spark-submit --class ai.onehouse.lakeloader.ChangeDataGenerator <jar-file> [options]
```

### Parameter Reference

| Parameter             | CLI Flag                               | Type           | Default    | Description                                                     |
|-----------------------|----------------------------------------|----------------|------------|-----------------------------------------------------------------|
| outputPath            | `-p`, `--path`                         | String         | *required* | Output path where generated change data will be stored          |
| numRounds             | `--number-rounds`                      | Int            | 10         | Number of rounds of incremental change data to generate         |
| roundsDistribution    | `--number-records-per-round`           | List[Long]     | 1000000    | Comma-separated record counts per round. A single value applies to all rounds; if fewer values than rounds, the last value is repeated. |
| numColumns            | `--number-columns`                     | Int            | 10         | Number of columns in schema of generated data (min: 5)          |
| recordSize            | `--record-size`                        | Int            | 1024       | Record size of generated data in bytes                          |
| updateRatio           | `--update-ratio`                       | Double         | 0.5        | Ratio of updates to total records (0.0-1.0)                     |
| totalPartitions       | `--total-partitions`                   | Int            | -1         | Total number of partitions (-1 for unpartitioned)               |
| datagenFileSize       | `--datagen-file-size`                  | Int            | 134217728  | Target data file size in bytes (default: 128MB)                 |
| skipIfExists          | `--skip-if-exists`                     | Boolean        | false      | Skip generation if folder already exists                        |
| startRound            | `--start-round`                        | Int            | 0          | Starting round number (for resuming generation)                 |
| primaryKeyType        | `--primary-key-type`                   | KeyType        | Random     | Key generation type: `Random`, `TemporallyOrdered`              |
| updatePatterns        | `--update-pattern`                     | UpdatePatterns | Uniform    | Update distribution: `Uniform`, `Zipf`                          |
| numPartitionsToUpdate | `--num-partitions-to-update`           | Int            | -1         | Number of partitions to update (-1 for all)                     |
| zipfianShape          | `--zipfian-shape`                      | Double         | 2.93       | Shape parameter for Zipf distribution (higher = more skewed)    |
| partitionDistribution | `--partition-distribution`             | String         | uniform    | Leading per-partition insert weights, zero-padded up to `--total-partitions`. Each segment must sum to 1.0. Use `;` to give round 0 a different distribution than rounds 1+ (e.g. `;0.1,0.1,0.1,0.1,0.1,0.1,0.1,0.1,0.1,0.1` → round 0 uniform, rounds 1+ concentrated in first 10 partitions). An empty segment = uniform across all partitions for that batch. |
| sparkSchemaPath       | `--spark-schema`                       | String         | none       | Path to a Spark schema file (DDL or Spark schema JSON). Supports VARIANT, including nested |
| numVariantColumns     | `--num-variant-columns`                | Int            | 0          | Number of VARIANT columns to append after the regular columns. Spark 4 build only |
| variantNumKeys        | `--variant-num-keys`                   | Int            | 8          | Keys per level in the generated VARIANT JSON object             |
| variantNestingDepth   | `--variant-nesting-depth`              | Int            | 1          | Nesting depth of the generated VARIANT JSON object (1 = flat)   |

**Notes**:
* **Record count specification**: `--number-records-per-round` accepts a comma-separated list of record counts (e.g., `22000000,22000` for a large initial load followed by smaller incremental rounds). A single value applies uniformly to all rounds. If fewer values are provided than the number of rounds, the last value is repeated for remaining rounds.

## IncrementalLoader Parameters

The IncrementalLoader component loads the generated change data into various table formats.

**Scala API:**
```scala
// Constructor
new IncrementalLoader(spark: SparkSession, numRounds: Int)

// Main method
def doWrites(
  inputPath: String,
  outputPath: String,
  format: StorageFormat = StorageFormat.Hudi,
  initialOperation: OperationType = OperationType.BulkInsert,
  operation: OperationType = OperationType.Upsert,
  apiType: ApiType = ApiType.SparkDatasourceApi,
  initialOpts: Map[String, String] = Map.empty,
  opts: Map[String, String] = Map.empty,
  nonPartitioned: Boolean = false,
  experimentId: String = generateRandomString(10),
  startRound: Int = 0,
  catalog: String = "spark_catalog",
  database: String = "default",
  mergeConditionColumns: Seq[String] = Seq.empty,
  mergeMode: MergeMode = MergeMode.UpdateInsert,
  updateColumns: Seq[String] = Seq.empty,
  writeMode: WriteMode = WriteMode.CopyOnWrite,
  icebergFormatVersion: Int = 2,
  asyncCompactionEnabled: Boolean = false,
  compactionFrequencyCommits: Int = 3,
  runFinalCompaction: Boolean = true,
  maxRetries: Int = 5,
  compactionMinFileSize: Long = 104857600,
  compactionTargetFileSize: Long = 125829120
)
```

**CLI:**
```bash
spark-submit --class ai.onehouse.lakeloader.IncrementalLoader <jar-file> [options]
```

### Parameter Reference

| Parameter             | CLI Flag                               | Type               | Default          | Description                                               |
|-----------------------|----------------------------------------|--------------------|------------------|-----------------------------------------------------------|
| inputPath             | `-i`, `--input-path`                   | String             | *required*       | Input path where change data was generated                |
| outputPath            | `-o`, `--output-path`                  | String             | *required*       | Output path where table data will be written              |
| numRounds             | `--number-rounds`                      | Int                | 10               | Number of rounds of incremental data to load              |
| format                | `--format`                             | StorageFormat      | hudi             | Table format: `iceberg`, `delta`, `hudi`, `parquet`       |
| initialOperation      | `--initial-operation-type`             | OperationType      | bulk_insert      | Write operation for first batch: `bulk_insert`, `upsert`, `insert` |
| operation             | `--operation-type`                     | OperationType      | upsert           | Write operation for subsequent batches: `upsert`, `insert`|
| apiType               | `--api-type`                           | ApiType            | spark-datasource | API type: `spark-datasource`, `spark-sql`                 |
| initialOpts           | `--initial-options`                    | Map[String,String] | {}               | Format-specific options for first batch (e.g., `key1=value1 key2=value2`) |
| opts                  | `--options`                            | Map[String,String] | {}               | Options for subsequent batches                            |
| nonPartitioned        | `--non-partitioned`                    | Boolean            | false            | Whether table is non-partitioned                          |
| experimentId          | `-e`, `--experiment-id`                | String             | *random*         | Experiment identifier for tracking                        |
| startRound            | `--start-round`                        | Int                | 0                | Starting round for loading (for resuming)                 |
| catalog               | `--catalog`                            | String             | spark_catalog    | Catalog name for table registration                       |
| database              | `--database`                           | String             | default          | Database name for table registration                      |
| mergeConditionColumns | `--additional-merge-condition-columns` | Seq[String]        | []               | Additional merge condition columns beyond defaults        |
| mergeMode             | `--merge-mode`                         | MergeMode          | update-insert    | Merge mode: `update-insert`, `delete-insert`              |
| updateColumns         | `--update-columns`                     | Seq[String]        | []               | Specific columns to update (empty = all columns)          |
| writeMode             | `--write-mode`                         | WriteMode          | copy-on-write    | Write mode: `copy-on-write`, `merge-on-read`              |
| icebergFormatVersion  | `--iceberg-format-version`             | Int                | 2                | Iceberg table spec version (`format-version`): `2`, `3`. Iceberg only |
| asyncCompactionEnabled | `--async-compaction`                  | Boolean            | false            | Enable async background compaction                        |
| compactionFrequencyCommits | `--compaction-frequency-commits`  | Int                | 3                | Schedule compaction every N commits                       |
| runFinalCompaction    | `--run-final-compaction`               | Boolean            | true             | Run final compaction on shutdown                          |
| maxRetries            | `--max-retries`                        | Int                | 5                | Maximum retries for failed ingestion batches              |
| compactionMinFileSize | `--compaction-min-file-size`            | Long               | 104857600        | Files smaller than this (bytes) are grouped and rewritten |
| compactionTargetFileSize | `--compaction-target-file-size`      | Long               | 125829120        | Target file size (bytes) produced by compaction           |
| deltaOptimizeWrite    | `--delta-optimize-write`               | Boolean            | true             | Enable optimized writes for Delta Lake partitioned tables |

**Notes**:
* CLI uses `--additional-merge-condition-columns` while Scala API uses `mergeConditionColumns` for the full merge condition list. Default merge columns are `[key]` for non-partitioned or `[key, partition]` for partitioned tables.
* The `--api-type` option is only supported with `--format hudi`. Using `spark-sql` with other formats will result in an error.
* **Write Mode**: The `--write-mode` option controls the table type and update/delete behavior for each format:
  * **Hudi**: Sets table type to `cow` (Copy-On-Write) or `mor` (Merge-On-Read)
  * **Delta**: Enables deletion vectors when set to `merge-on-read`
  * **Iceberg**: Sets `write.delete.mode`, `write.update.mode`, and `write.merge.mode` properties

### Iceberg Table Spec Version (v2 / v3)

The loader creates Iceberg tables with an explicit `format-version` table property, controlled by `--iceberg-format-version`. Iceberg's own default is `2`, which is also the loader's default.

| `--iceberg-format-version` | `--write-mode merge-on-read` writes | `--write-mode copy-on-write` writes |
|----------------------------|-------------------------------------|-------------------------------------|
| `2`                        | Positional delete files             | Rewritten data files                |
| `3`                        | Deletion vectors (Puffin)           | Rewritten data files                |

Notes:
* The delete file type is not configured directly — Iceberg picks it from the table spec version, so v3 + `merge-on-read` is what produces deletion vectors.
* `format-version` is only applied at `CREATE TABLE` time, i.e. on the round that creates the table (`--start-round 0`, or the first round of a fresh table). Resuming into an existing table leaves its spec version untouched.
* v3 tables carry row lineage (`_row_id`, `_last_updated_sequence_number`), which Iceberg maintains automatically.
* This option applies to `--format iceberg` only and is ignored by the other formats.
* Requires an Iceberg runtime that supports spec v3 — this project builds against Iceberg 1.11.0.

**Example — Iceberg v3 merge-on-read with async compaction:**
```bash
spark-submit --class ai.onehouse.lakeloader.IncrementalLoader <jar-file> \
  --input-path s3a://input/data \
  --output-path s3a://output/table \
  --format iceberg \
  --iceberg-format-version 3 \
  --write-mode merge-on-read \
  --async-compaction true \
  --compaction-frequency-commits 5
```

**Scala API:**
```scala
loader.doWrites(
  inputPath,
  outputPath,
  format = StorageFormat.Iceberg,
  writeMode = WriteMode.MergeOnRead,
  icebergFormatVersion = 3,
  asyncCompactionEnabled = true,
  compactionFrequencyCommits = 5
)
```

For a v3 merge-on-read table, `rewrite_data_files` (used by async compaction) also rewrites data files whose deletion vectors cover at least 30% of their rows — Iceberg's `delete-ratio-threshold` default.

### Custom Schemas

Two ways to drive generation from a schema you supply instead of the generated flat schema. Both make `--number-columns` irrelevant, and both trigger the sample-write record-size estimator (see `--record-size` notes).

| Flag | Format | VARIANT |
|---|---|---|
| `--avro-schema <path>` | Avro `.avsc` | **no** — Avro has no variant type |
| `--spark-schema <path>` | Spark DDL **or** Spark schema JSON | **yes**, anywhere in the record |

`--spark-schema` accepts either encoding, detected from the first non-whitespace character:

```
key STRING, ts BIGINT, decimal_field DECIMAL(20,2),
nested_record STRUCT<nested_int: INT, level: STRING>,
array_field ARRAY<STRUCT<nested_int: INT, level: STRING>>,
payload VARIANT,
variant_in_struct STRUCT<v: VARIANT, i: INT>,
variant_in_array ARRAY<VARIANT>,
variant_in_map MAP<STRING, VARIANT>
```

or the JSON form, i.e. the output of `df.schema.json` (variant serializes as `"type":"variant"`), which is convenient for copying a schema off an existing table.

Notes:
* **`partition` and `round` are appended automatically** when the schema omits them — both custom-schema paths do this. The generator populates `key`, `partition`, `round` and `ts` by name, and the update path reads `partition`/`round` back from written data, so upsert rounds work without you declaring them.
* VARIANT requires the Spark 4 build. `--num-variant-columns` is rejected alongside `--spark-schema` — declare the columns in the schema instead.
* `src/test/resources/basic_schema_variant.ddl` is a worked example covering the full complex-type range plus variant at top level and nested in a struct, array and map.

### VARIANT Columns

The data generator can append VARIANT columns holding generated JSON objects, for benchmarking semi-structured ingest.

**Requirements** — both, or the run fails fast:
* The **Spark 4 build** (the default). Spark 3.5 has no `VariantType` and `iceberg-spark-runtime-3.5` has no variant support, so on a `-Pspark3` jar `--num-variant-columns` throws with a message telling you to rebuild.
* For Iceberg targets, **`--iceberg-format-version 3`** — VARIANT is a v3 spec type. Loading variant input into a v2 table is rejected up front, naming the flag to change.

**Configuration:**
* `--num-variant-columns`: number of VARIANT columns, appended after the `--number-columns` regular columns and named `variantField<n>` (default: `0`, i.e. off)
* `--variant-num-keys`: keys per JSON object level (default: `8`)
* `--variant-nesting-depth`: object nesting depth, `1` meaning a flat object (default: `1`)

The payload keeps a **stable shape** across records — same keys, same value types at the same paths — while leaf values are randomized. That is what makes the data representative of real semi-structured columns and what lets engines shred it; randomizing the keys instead would just measure metadata blowup. At each level the keys are `k0..k<numKeys-1>` with value types rotating through string / long / double / boolean / array, and when nesting budget remains the last key holds a nested object. String leaves absorb the per-column byte budget derived from `--record-size`.

With `--variant-num-keys 6 --variant-nesting-depth 2`:
```json
{"k0":"aQ3...","k1":-849148183811007174,"k2":0.317,"k3":true,
 "k4":["x9..","p2..","k7.."],"k5":{"k0":"..","k1":-732543189,"k2":0.88,"k3":false,"k4":[".."],"k5":".."}}
```

VARIANT columns cannot be combined with `--avro-schema` (Avro has no variant type); that combination is rejected. Use [`--spark-schema`](#custom-schemas) to place VARIANT in a custom schema, including nested inside structs, arrays and maps.

**Generate, then load into an Iceberg v3 MOR table:**
```bash
# 1. generate data with 2 VARIANT columns
spark-submit --class ai.onehouse.lakeloader.ChangeDataGenerator <jar-file> \
  --path s3a://input/data \
  --number-columns 40 \
  --num-variant-columns 2 \
  --variant-num-keys 8 \
  --variant-nesting-depth 2 \
  --total-partitions 365

# 2. load it — v3 is required for VARIANT
spark-submit --class ai.onehouse.lakeloader.IncrementalLoader <jar-file> \
  --input-path s3a://input/data \
  --output-path s3a://output/table \
  --format iceberg \
  --iceberg-format-version 3 \
  --write-mode merge-on-read
```

**Scala API:**
```scala
datagen.generateWorkload(
  inputPath,
  numColumns = 40,
  totalPartitions = 365,
  variantSpec = VariantSpec(numColumns = 2, numKeys = 8, nestingDepth = 2)
)

loader.doWrites(
  inputPath,
  outputPath,
  format = StorageFormat.Iceberg,
  writeMode = WriteMode.MergeOnRead,
  icebergFormatVersion = 3
)
```

Query the loaded data with Spark's variant functions, e.g. `variant_get(variantField40, '$.k5.k1', 'bigint')`, `to_json(variantField40)`, or `schema_of_variant(variantField40)`.

### Async Compaction

The IncrementalLoader supports asynchronous background compaction for Merge-On-Read (MOR) tables. This feature allows compaction to run in the background while ingestion continues, improving overall throughput for workloads with frequent updates.

**When to use async compaction:**
- When using `--write-mode merge-on-read` with Hudi, Delta, or Iceberg formats
- For workloads with high update ratios where compaction overhead impacts ingestion performance
- When you want to decouple compaction from the critical write path

**Configuration options:**
- `--async-compaction`: Enable async background compaction (default: `false`)
- `--compaction-frequency-commits`: Schedule compaction every N commits (default: `3`)
- `--run-final-compaction`: Run a final compaction when the loader shuts down (default: `true`)

**Compaction file size options:**
- `--compaction-min-file-size`: Files smaller than this threshold (in bytes) will be grouped together and rewritten by compaction. Applies to Delta OPTIMIZE (`spark.databricks.delta.optimize.minFileSize`) and Iceberg `rewrite_data_files` (`min-file-size-bytes`). Default: `104857600` (100MB)
- `--compaction-target-file-size`: Target file size (in bytes) produced by compaction. Applies to Delta OPTIMIZE (`spark.databricks.delta.optimize.maxFileSize`) and Iceberg `rewrite_data_files` (`target-file-size-bytes`). For Iceberg with MOR and async compaction enabled, this also sets the ingestion file size (`write.target-file-size-bytes`). Default: `125829120` (120MB)

**Example with async compaction enabled (Hudi):**
```bash
spark-submit --class ai.onehouse.lakeloader.IncrementalLoader <jar-file> \
  --input-path s3a://example-input/data \
  --output-path s3a://example-output/table \
  --format hudi \
  --write-mode merge-on-read \
  --async-compaction true \
  --compaction-frequency-commits 5
```

**Example with async compaction enabled (Delta/Iceberg with file size tuning):**
```bash
spark-submit --class ai.onehouse.lakeloader.IncrementalLoader <jar-file> \
  --input-path s3a://example-input/data \
  --output-path s3a://example-output/table \
  --format delta \
  --async-compaction true \
  --compaction-frequency-commits 5 \
  --compaction-min-file-size 104857600 \
  --compaction-target-file-size 125829120
```

**Scala API example (Hudi):**
```scala
loader.doWrites(
  inputPath,
  outputPath,
  format = StorageFormat.Hudi,
  writeMode = WriteMode.MergeOnRead,
  asyncCompactionEnabled = true,
  compactionFrequencyCommits = 5,
  runFinalCompaction = true
)
```

**Scala API example (Delta/Iceberg with file size tuning):**
```scala
loader.doWrites(
  inputPath,
  outputPath,
  format = StorageFormat.Delta,  // or StorageFormat.Iceberg
  asyncCompactionEnabled = true,
  compactionFrequencyCommits = 5,
  compactionMinFileSize = 100 * 1024 * 1024,
  compactionTargetFileSize = 120 * 1024 * 1024
)
```

**How it works:**
1. When async compaction is enabled, ingestion writes proceed without waiting for compaction
2. A background service monitors commit counts and triggers compaction every N commits
3. For Hudi MOR tables, the loader automatically configures optimistic concurrency control to allow concurrent writes and compaction
4. Compaction metrics (start time, end time, duration, success/failure) are collected and reported in the final summary
5. If a compaction fails, the service will retry with a configurable delay

### Delta Lake Optimized Writes

The IncrementalLoader supports Delta Lake's `optimizeWrite` feature for partitioned tables. This feature automatically coalesces small files and balances data distribution across output files, preventing skewed large files during write and merge operations.

**When to use:**
- When writing to partitioned Delta tables with uneven data distribution
- When merge operations produce skewed large files (e.g., 90GB+ files alongside ~1GB files)
- For large-scale workloads (multi-TB) where data skew is common

**Configuration:**
- `--delta-optimize-write`: Enable optimized writes for Delta Lake partitioned tables (default: `true`)

**How it works:**
- For **Upsert (merge)** operations: Sets session config `spark.databricks.delta.optimizeWrite.enabled` to balance data distribution and prevent skewed large files

**Example:**
```bash
spark-submit --class ai.onehouse.lakeloader.IncrementalLoader <jar-file> \
  --input-path s3a://example-input/data \
  --output-path s3a://example-output/table \
  --format delta \
  --delta-optimize-write true
```

To disable (not recommended for partitioned tables):
```bash
  --delta-optimize-write false
```

### Batch Retry Logic

The IncrementalLoader includes automatic retry logic for failed ingestion batches. This improves reliability for long-running benchmarks where transient failures might occur.

**Configuration:**
- `--max-retries`: Maximum number of retries for failed ingestion batches (default: `5`)

**Behavior:**
- When a batch fails, the loader will retry up to `maxRetries` times before giving up
- Each failed attempt is recorded with full metrics (start time, end time, duration, error message)
- Both successful and failed batch metrics are included in the final summary
- If all retries are exhausted, the original exception is re-thrown

**Example:**
```bash
spark-submit --class ai.onehouse.lakeloader.IncrementalLoader <jar-file> \
  --input-path s3a://example-input/data \
  --output-path s3a://example-output/table \
  --format iceberg \
  --max-retries 3
```

**Metrics output includes:**
```
BATCH METRICS (N runs):
  Round 0: 1234ms ... (SUCCESS)
  Round 1: 567ms ... (FAILED)
  Round 1: 890ms ... (SUCCESS)
  ...
  Successful runs: X
  Failed runs: Y
```

## Usage Examples

### Dataset Generation Examples

This section demonstrates how to use the ChangeDataGenerator to create datasets for different table types: **FACT** tables (Zipfian pattern for updates), **DIM** tables (random pattern for updates), and **EVENTS** tables (Append-only).

**NOTE**: Examples below use Scala API in spark-shell. For CLI usage with spark-submit, use the class name `ai.onehouse.lakeloader.ChangeDataGenerator` and refer to the parameter table above for command-line flags.

#### Fact table arguments
The following generates dataset for a 1TB **FACT** table with:
- 365 partitions based on date
- 1B records
- 40 column schema
- record size of almost 1KB
- 25% of an incremental batch is updates, 75% are new records.
- updates are distributed across partitions in a zipf distribution, with most updates in the latest partitions.
- updates are spread across last 90 partitions, while insert records are written to last 2 partitions with equal spread.

```
import ai.onehouse.lakeloader.ChangeDataGenerator
import ai.onehouse.lakeloader.configs.UpdatePatterns

val output_path = "file:///<output_path>"
val numRounds = 20

val partitionDistribution:List[List[Double]] = List(List.fill(365)(1.0/365)) ++ List.fill(numRounds-1)(List(0.5, 0.5) ++ List.fill(363)(0.0))

val datagen = new ChangeDataGenerator(spark, numRounds = numRounds)
datagen.generateWorkload(output_path,
                         roundsDistribution = List(1000000000L) ++ List.fill(numRounds-1)(10000000L),
                         numColumns = 40,
                         recordSize = 1000,
                         updateRatio = 0.25f,
                         totalPartitions = 365,
                         partitionDistributionMatrixOpt = Some(partitionDistribution),
                         updatePatterns=UpdatePatterns.Zipf,
                         numPartitionsToUpdate=90)
)
```

#### Dim table arguments
The following generates dateset for a 100GB **DIM** table with
- No partitions or un-partitioned table
- 100M records
- 99 column schema
- record size of almost 1KB
- 50% of an incremental batch is updates, 50% are new records.
- updates are randomly distributed across the entire dataset.

```
import ai.onehouse.lakeloader.ChangeDataGenerator
import ai.onehouse.lakeloader.configs.UpdatePatterns

val output_path = "file:///<input_path>"
val numRounds = 20

val datagen = new ChangeDataGenerator(spark, numRounds = numRounds)
datagen.generateWorkload(output_path,
                         roundsDistribution = List(100000000L) ++ List.fill(numRounds-1)(500000L),
                         numColumns = 99,
                         recordSize = 1000,
                         updateRatio = 0.5f,
                         totalPartitions = 1,
                         updatePatterns = UpdatePatterns.Uniform,
                         numPartitionsToUpdate = 1)
```

#### Events table arguments
The following generates dateset for a 2TB **EVENTS** table with
- 1095 partitions based on date
- 10B records
- 30 column schema
- record size of almost 200Bytes
- 100% of incremental batch are new records (No updates).
- All records in an incremental batch will be generated for the latest partition.

```
import ai.onehouse.lakeloader.ChangeDataGenerator
import ai.onehouse.lakeloader.configs.UpdatePatterns

val output_path = "file:///<output_path>"
val numRounds = 20
val numPartitions = 1095

val partitionDistribution:List[List[Double]] = List(List.fill(numPartitions)(1.0/numPartitions)) ++ List.fill(numRounds-1)(List(1.0) ++ List.fill(numPartitions-1)(0.0))

val datagen = new ChangeDataGenerator(spark, numRounds = numRounds)
datagen.generateWorkload(output_path,
                         roundsDistribution = List(10000000000L) ++ List.fill(numRounds-1)(50000000L),
                         numColumns = 30,
                         recordSize = 200,
                         updateRatio = 0.0f,
                         totalPartitions = numPartitions,
                         partitionDistributionMatrixOpt = Some(partitionDistribution))
```

### Incremental Loading Examples

This section shows how to use the IncrementalLoader component to load the generated change data into various table formats.

**NOTE**: Examples below use Scala API in spark-shell. For CLI usage with spark-submit, use the class name `ai.onehouse.lakeloader.IncrementalLoader` and refer to the parameter table above for command-line flags.

#### EMR
Provision a cluster with the latest EMR version 7.5.0.

**NOTE**: EMR's bundled `iceberg-spark3-runtime.jar` is an older Iceberg build. To write table spec v3
or VARIANT you must supply `iceberg-spark-runtime-4.0_2.13:1.11.0` yourself (on a Spark 4.0 / Java 17
cluster) rather than relying on the bundled jar.

Using the spark-shell, you need to configure the following additional configs besides the typical spark configs:
```
  --jars /usr/share/aws/iceberg/lib/iceberg-spark3-runtime.jar
  --conf spark.sql.catalog.my_catalog=org.apache.iceberg.spark.SparkCatalog \
  --conf spark.sql.catalog.my_catalog.warehouse=s3://example-bucket/icebergCatalog/ \
  --conf spark.sql.catalog.my_catalog.catalog-impl=org.apache.iceberg.aws.glue.GlueCatalog \
  --conf spark.sql.catalog.my_catalog.io-impl=org.apache.iceberg.aws.s3.S3FileIO \
  --conf spark.sql.defaultCatalog=my_catalog \
  --conf spark.sql.catalog.my_catalog.http-client.apache.max-connections=5000 \
  --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions
```

Within spark-shell, run the following command for FACT tables.
```
import ai.onehouse.lakeloader.IncrementalLoader
import ai.onehouse.lakeloader.configs.StorageFormat
import ai.onehouse.lakeloader.configs.OperationType

val experimentId = "emr_fact"
val numRounds = 10
val inputPath = "s3a://example-input/fact-data"
val targetPath = "s3a://example-output/emr-fact"

val loader = new IncrementalLoader(spark, numRounds = numRounds)

var opts = Map("write.parquet.compression-codec" -> "snappy")
loader.doWrites(inputPath,
  targetPath,
  format = StorageFormat.Iceberg,
  operation = OperationType.Upsert,
  opts = opts,
  experimentId = experimentId)
```

Run the following for DIM tables since they are non-partitioned.
```
import ai.onehouse.lakeloader.IncrementalLoader
import ai.onehouse.lakeloader.configs.StorageFormat
import ai.onehouse.lakeloader.configs.OperationType

val experimentId = "emr_dim"
val numRounds = 10
val inputPath = "s3a://example-input/dim-data"
val targetPath = "s3a://example-output/emr-dim"

val loader = new IncrementalLoader(spark, numRounds = numRounds)

var opts = Map("write.parquet.compression-codec" -> "snappy")
loader.doWrites(inputPath,
  targetPath,
  format = StorageFormat.Iceberg,
  operation = OperationType.Upsert,
  opts = opts,
  nonPartitioned = true,
  experimentId = experimentId)
```

Run the following for EVENT tables since they are insert-only.
```
import ai.onehouse.lakeloader.IncrementalLoader
import ai.onehouse.lakeloader.configs.StorageFormat
import ai.onehouse.lakeloader.configs.OperationType

val experimentId = "emr_event"
val numRounds = 10
val inputPath = "s3a://example-input/event-data"
val targetPath = "s3a://example-output/emr-event"

val loader = new IncrementalLoader(spark, numRounds = numRounds)

var opts = Map("write.parquet.compression-codec" -> "snappy")
loader.doWrites(inputPath,
  targetPath,
  format = StorageFormat.Iceberg,
  operation = OperationType.Insert,
  opts = opts,
  experimentId = experimentId)
```

#### Databricks
Provision a recent Databricks cluster with or without native acceleration (photon) enabled.
Use the following (optional) spark configs to disable deletion vectors for delta to test with COPY_ON_WRITE,
snappy compression and disable parquet file caching.
```
  .config("spark.databricks.delta.properties.defaults.enableDeletionVectors", "false")
  .config("spark.sql.parquet.compression.codec", "snappy")
  .config("spark.databricks.io.cache.enabled", "false")
```
Within a notebook, run the following command for FACT tables.
```
import ai.onehouse.lakeloader.IncrementalLoader
import ai.onehouse.lakeloader.configs.StorageFormat
import ai.onehouse.lakeloader.configs.OperationType

val experimentId = "dbr_fact"
val numRounds = 10
val inputPath = "s3a://example-input/fact-data"
val targetPath = "s3a://example-output/dbr-fact"

val loader = new IncrementalLoader(spark, numRounds = numRounds)

var opts = Map("write.parquet.compression-codec" -> "snappy")
loader.doWrites(inputPath,
  targetPath,
  format = StorageFormat.Delta,
  operation = OperationType.Upsert,
  opts = opts,
  experimentId = experimentId)
```

Run the following for DIM tables since they are non-partitioned.
```
import ai.onehouse.lakeloader.IncrementalLoader
import ai.onehouse.lakeloader.configs.StorageFormat
import ai.onehouse.lakeloader.configs.OperationType

val experimentId = "dbr_dim"
val numRounds = 10
val inputPath = "s3a://example-input/dim-data"
val targetPath = "s3a://example-output/dbr-dim"

val loader = new IncrementalLoader(spark, numRounds = numRounds)

var opts = Map("write.parquet.compression-codec" -> "snappy")
loader.doWrites(inputPath,
  targetPath,
  format = StorageFormat.Delta,
  operation = OperationType.Upsert,
  opts = opts,
  nonPartitioned = true,
  experimentId = experimentId)
```

Run the following for EVENT tables since they are insert-only.
```
import ai.onehouse.lakeloader.IncrementalLoader
import ai.onehouse.lakeloader.configs.StorageFormat
import ai.onehouse.lakeloader.configs.OperationType

val experimentId = "dbr_event"
val numRounds = 10
val inputPath = "s3a://example-input/event-data"
val targetPath = "s3a://example-output/dbr-event"

val loader = new IncrementalLoader(spark, numRounds = numRounds)

var opts = Map("write.parquet.compression-codec" -> "snappy")
loader.doWrites(inputPath,
  targetPath,
  format = StorageFormat.Delta,
  operation = OperationType.Insert,
  opts = opts,
  experimentId = experimentId)
```

#### Snowflake
In the case of Snowflake warehouse, we have added 3 scripts to help run the FACT, DIM and EVENT table benchmarks 
using a medium cluster size. The files are under the *scripts/snowflake* directory
- snowflake_fact_incremental_load_sql.txt
- snowflake_dim_incremental_load_sql.txt
- snowflake_events_incremental_load_sql.txt
