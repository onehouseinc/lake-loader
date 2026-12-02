/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package ai.onehouse.lakeloader

import ai.onehouse.lakeloader.configs.LoadConfig
import ai.onehouse.lakeloader.layout.ShreddingLayoutInspector
import ai.onehouse.lakeloader.layout.ShreddingLayoutInspector._
import ai.onehouse.lakeloader.metrics.RunReport
import ai.onehouse.lakeloader.parser.IncrementalLoaderParser
import org.apache.spark.SparkConf
import org.scalatest.funsuite.AnyFunSuite

class ShreddingLayoutInspectorTest extends AnyFunSuite {

  private val shreddedLayout = "optional group typed_value { required group k0 { optional binary value; } }"

  test("classifies Hudi base files, native parquet logs and inline logs") {
    assert(
      classify("0f1e-0_1-2-3_20261130101010101.parquet") === FileKinds.BaseFile)
    assert(
      classify("0f1e-0_1-2-3_20261130101010101_1.log.parquet") === FileKinds.NativeLogFile)
    assert(
      classify("0f1e-0_1-2-3_20261130101010101_1.deletes.parquet") === FileKinds.NativeLogFile)
    assert(classify(".0f1e-0_20261130101010101.log.1_1-2-3") === FileKinds.InlineLogFile)
    assert(classify(".hoodie_partition_metadata") === FileKinds.Other)
    assert(classify(".hoodie_partition_metadata.parquet") === FileKinds.Other)
  }

  test("attributes each leaf column's bytes to its role in the VARIANT column") {
    val chunks = Map(
      Seq("v", "metadata") -> 10L,
      Seq("v", "value") -> 20L,
      Seq("v", "typed_value", "k0", "typed_value") -> 300L,
      Seq("v", "typed_value", "k0", "value") -> 40L,
      Seq("v", "typed_value", "k4", "typed_value", "list", "element", "typed_value") -> 5L,
      Seq("v", "typed_value", "k4", "typed_value", "list", "element", "value") -> 7L,
      Seq("other", "value") -> 1000L,
      Seq("key") -> 1000L)
    assert(
      columnBytes("v", chunks) === ColumnBytes(
        typedBytes = 305,
        residualValueBytes = 20,
        fieldFallbackBytes = 47,
        metadataBytes = 10))
  }

  test("groups files by layout and adds up their bytes per column") {
    val reports = summarize(
      Seq(
        FileColumn("v1", shreddedLayout, ColumnBytes(90, 10, 0, 1)),
        FileColumn("v1", shreddedLayout, ColumnBytes(90, 10, 0, 1)),
        FileColumn("v1", "UNSHREDDED", ColumnBytes(0, 100, 0, 1)),
        FileColumn("v0", "UNSHREDDED", ColumnBytes(0, 50, 0, 1))))
    val fingerprintOfShredded = fingerprint(shreddedLayout)
    assert(
      reports === Seq(
        ColumnReport(
          "v0",
          Seq(LayoutCount("UNSHREDDED", fingerprint("UNSHREDDED"), 1)),
          shreddedFileCount = 0,
          ColumnBytes(0, 50, 0, 1),
          shreddedFraction = 0.0),
        ColumnReport(
          "v1",
          Seq(
            LayoutCount(shreddedLayout, fingerprintOfShredded, 2),
            LayoutCount("UNSHREDDED", fingerprint("UNSHREDDED"), 1)),
          shreddedFileCount = 2,
          ColumnBytes(180, 120, 0, 3),
          shreddedFraction = 0.6)))
    assert(fingerprintOfShredded.length === 12)
    assert(fingerprintOfShredded === fingerprint(shreddedLayout))
  }

  private def kindReport(columns: ColumnReport*): Seq[FileKindReport] =
    Seq(FileKindReport(FileKinds.BaseFile.toString, columns.size, 100L, columns))

  private def column(shreddedFiles: Int): ColumnReport =
    ColumnReport("v", Seq.empty, shreddedFiles, ColumnBytes.zero, 0.0)

  test("unshredded arm fails when any file carries typed_value") {
    assert(guard(Arms.Unshredded, kindReport(column(0)), Some(true), Seq(false, false)).passed)
    val failed = guard(Arms.Unshredded, kindReport(column(3)), Some(true), Seq(false, false))
    assert(!failed.passed)
    assert(failed.messages === Seq("3 file columns carry typed_value in the unshredded arm"))
  }

  test("shredded arm fails only when Hudi cannot infer a layout") {
    assert(guard(Arms.Shredded, kindReport(column(2)), Some(true), Seq(true, true)) ===
      ArmGuard("Shredded", passed = true, Some(true), Seq.empty))
    // Inference ran and chose not to shred: a valid result, kept as a note.
    assert(guard(Arms.Shredded, kindReport(column(0)), Some(true), Seq(true, true)) ===
      ArmGuard(
        "Shredded",
        passed = true,
        Some(true),
        Seq("Inference was available but chose not to shred any file")))
    assert(!guard(Arms.Shredded, kindReport(column(0)), Some(false), Seq(true, true)).passed)
    assert(!guard(Arms.Shredded, kindReport(column(0)), None, Seq(true, true)).passed)
  }

  test("the guard checks each arm's write options against its arm") {
    val unshreddedLeftOn = guard(Arms.Unshredded, kindReport(column(0)), Some(true), Seq(false, true))
    assert(!unshreddedLeftOn.passed)
    assert(unshreddedLeftOn.messages ===
      Seq("The unshredded arm's write options leave shredding on; " +
        "set hoodie.parquet.variant.write.shredding.enabled=false"))
    val shreddedTurnedOff = guard(Arms.Shredded, kindReport(column(2)), Some(true), Seq(true, false))
    assert(!shreddedTurnedOff.passed)
    assert(shreddedTurnedOff.messages ===
      Seq("The shredded arm's write options turn shredding layout inference off " +
        "(hoodie.parquet.variant.write.shredding.enabled or " +
        "hoodie.parquet.variant.shredding.schema.inference.enabled is not true, " +
        "or hoodie.schema.on.read.enable is true)"))
    val unknown = guard(Arms.Shredded, kindReport(column(2)), Some(true), Seq.empty)
    assert(unknown.passed)
    assert(unknown.messages ===
      Seq("Write options not checked: hoodie.parquet.variant.write.shredding.enabled and " +
        "hoodie.parquet.variant.shredding.schema.inference.enabled unknown"))
  }

  test("reads the shredding switch from write options") {
    assert(shreddingEnabledByConfig(Map.empty))
    assert(shreddingEnabledByConfig(Map(WRITE_SHREDDING_CONFIG -> "true")))
    assert(!shreddingEnabledByConfig(Map(WRITE_SHREDDING_CONFIG -> "false")))
    // Without layout inference, and with no declared layout, Hudi writes VARIANT unshredded.
    assert(!shreddingEnabledByConfig(Map(SHREDDING_INFERENCE_CONFIG -> "false")))
    assert(shreddingEnabledByConfig(Map(SHREDDING_INFERENCE_CONFIG -> "TRUE")))
    // Hudi reads anything but exactly "true" as false.
    assert(!shreddingEnabledByConfig(Map(WRITE_SHREDDING_CONFIG -> "0")))
    assert(!shreddingEnabledByConfig(Map(WRITE_SHREDDING_CONFIG -> " true")))
    // Schema on read gives the write an internal schema, which turns inference off.
    assert(!shreddingEnabledByConfig(Map(SCHEMA_ON_READ_CONFIG -> "true")))
    assert(shreddingEnabledByConfig(Map(SCHEMA_ON_READ_CONFIG -> "false")))
  }

  test("table metadata directories of every format are kept out of data files") {
    assert(isTableMetadataPath(".hoodie/metadata/files/f.parquet", hudiTable = true))
    assert(isTableMetadataPath("2026-11-30/.hoodie/x", hudiTable = true))
    assert(!isTableMetadataPath("2026-11-30/fg1-0_1-2-3_20261130101010101.parquet", hudiTable = true))
    // In a Hudi table a top-level metadata directory can be a partition holding data.
    assert(!isTableMetadataPath("metadata/fg1-0_1-2-3_20261130101010101.parquet", hudiTable = true))
    assert(isTableMetadataPath("_delta_log/00000000000000000010.checkpoint.parquet", hudiTable = false))
    assert(isTableMetadataPath("metadata/v3.metadata.json", hudiTable = false))
    assert(!isTableMetadataPath("data/part-00000.parquet", hudiTable = false))
    assert(!isTableMetadataPath("data/metadata/f.parquet", hudiTable = false))
  }

  test("report Spark conf drops credential keys and redacts secrets inside values") {
    val conf = new SparkConf(loadDefaults = false)
      .set("spark.master", "local[2]")
      .set("spark.hadoop.fs.s3a.secret.key", "abc")
      .set("spark.driver.extraJavaOptions", "-Dfs.s3a.secret.key=abc -Xss4m")
    val reported = RunReport.reportableSparkConf(conf)
    assert(reported.get("spark.master") === Some("local[2]"))
    assert(!reported.contains("spark.hadoop.fs.s3a.secret.key"))
    assert(!reported.getOrElse("spark.driver.extraJavaOptions", "").contains("abc"))
  }

  test("both arms fail when no file holds a VARIANT column") {
    Seq(Arms.Shredded, Arms.Unshredded).foreach { arm =>
      val result = guard(arm, kindReport(), Some(true), Seq(arm == Arms.Shredded))
      assert(!result.passed)
      assert(result.messages.contains("No data file holds a VARIANT column"))
    }
  }

  test("loader parses the report and arm flags") {
    val config = IncrementalLoaderParser.parser
      .parse(
        Seq(
          "-i",
          "/in",
          "-o",
          "/out",
          "--metrics-output-path",
          "/reports",
          "--variant-arm",
          "unshredded",
          "--run-metadata",
          "hudi_commit=abc,lakeloader_commit=def"),
        LoadConfig())
      .get
    assert(config.metricsOutputPath === Some("/reports"))
    assert(config.variantArm === Some(ShreddingLayoutInspector.Arms.Unshredded))
    assert(config.runMetadata === Map("hudi_commit" -> "abc", "lakeloader_commit" -> "def"))
    assert(
      IncrementalLoaderParser.parser
        .parse(Seq("-i", "/in", "-o", "/out", "--variant-arm", "partly"), LoadConfig())
        .isEmpty)
  }
}
