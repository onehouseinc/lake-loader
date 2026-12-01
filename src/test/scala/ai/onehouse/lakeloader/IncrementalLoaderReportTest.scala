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

import ai.onehouse.lakeloader.configs.{OperationType, StorageFormat}
import ai.onehouse.lakeloader.layout.ShreddingLayoutInspector.Arms
import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.spark.sql.SparkSession
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import java.io.File
import java.nio.file.Files
import scala.collection.JavaConverters._

/** Runs IncrementalLoader on a local Spark session and checks the run report it leaves behind. */
class IncrementalLoaderReportTest extends AnyFunSuite with BeforeAndAfterAll {

  private lazy val spark: SparkSession = SparkSession
    .builder()
    .master("local[2]")
    .appName("IncrementalLoaderReportTest")
    .config("spark.ui.enabled", "false")
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()

  override def afterAll(): Unit = spark.stop()

  private def writeRound(inputPath: String, round: Int, rows: Int): Unit = {
    import spark.implicits._
    (0 until rows)
      .map(i => (s"key-$round-$i", "2026-11-30", round, i.toLong))
      .toDF("key", "partition", "round", "ts")
      .write
      .parquet(s"$inputPath/$round")
  }

  test("writes the report with rounds, phases and the failed guard before failing the run") {
    val base = Files.createTempDirectory("loader-report").toFile
    val inputPath = new File(base, "input").getPath
    val outputPath = new File(base, "output").getPath
    val reportPath = new File(base, "reports").getPath
    writeRound(inputPath, 0, 300)
    writeRound(inputPath, 1, 200)

    // Plain parquet data has no VARIANT column, so the guard must fail the run.
    val failure = intercept[IllegalStateException] {
      new IncrementalLoader(spark, numRounds = 2).doWrites(
        inputPath,
        outputPath,
        format = StorageFormat.Parquet,
        initialOperation = OperationType.BulkInsert,
        operation = OperationType.Insert,
        experimentId = "report_test",
        metricsOutputPath = Some(reportPath),
        variantArm = Some(Arms.Unshredded),
        runMetadata = Map("hudi_commit" -> "abc123"),
        loaderArgs = Seq("--variant-arm", "Unshredded"))
    }
    assert(failure.getMessage.contains("No data file holds a VARIANT column"))

    val report: JsonNode = new ObjectMapper().readTree(new File(reportPath, "report_test.json"))
    val rounds = report.get("rounds").elements().asScala.toList
    assert(rounds.map(_.get("round").asInt()) === List(0, 1))
    assert(rounds.map(_.get("phase").asText()) === List("round-0", "round-1"))
    assert(rounds.map(_.get("inputRecords").asLong()) === List(300L, 200L))
    assert(rounds.map(_.get("operation").asText()) === List("bulk_insert", "insert"))
    rounds.foreach(round => assert(round.get("recordsPerSecond").asDouble() > 0))

    val phases = report.get("phases").elements().asScala.map(p => p.get("phase").asText() -> p).toMap
    assert(phases.keySet.contains("round-0") && phases.keySet.contains("round-1"))
    assert(phases("round-0").get("taskCount").asLong() > 0)

    assert(report.get("runMetadata").get("hudi_commit").asText() === "abc123")
    assert(report.get("table").get("total").get("fileCount").asLong() > 0)
    assert(report.get("runError").isNull)
    assert(report.get("reportErrors").size() === 0)
    val guard = report.get("shreddingLayout").get("armGuard")
    assert(!guard.get("passed").asBoolean())
    assert(guard.get("messages").elements().asScala.map(_.asText()).toList.contains("No data file holds a VARIANT column"))
  }

  test("a run that fails still writes its report, and the original failure surfaces") {
    val base = Files.createTempDirectory("loader-report-failure").toFile
    val inputPath = new File(base, "input").getPath
    val reportPath = new File(base, "reports").getPath
    writeRound(inputPath, 0, 100)
    writeRound(inputPath, 1, 100)

    // Parquet does not support upsert, so round 1 fails on every attempt.
    val failure = intercept[UnsupportedOperationException] {
      new IncrementalLoader(spark, numRounds = 2).doWrites(
        inputPath,
        new File(base, "output").getPath,
        format = StorageFormat.Parquet,
        operation = OperationType.Upsert,
        maxRetries = 1,
        experimentId = "failed_run",
        metricsOutputPath = Some(reportPath))
    }
    assert(failure.getMessage.contains("upsert"))

    val report = new ObjectMapper().readTree(new File(reportPath, "failed_run.json"))
    assert(report.get("runError").asText().contains("upsert"))
    assert(report.get("rounds").elements().asScala.map(_.get("round").asInt()).toList === List(0))
    val phases = report.get("phases").elements().asScala.map(_.get("phase").asText()).toSet
    assert(phases.contains("round-0"))
  }
}
