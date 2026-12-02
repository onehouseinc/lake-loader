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

package ai.onehouse.lakeloader.metrics

import ai.onehouse.lakeloader.layout.ShreddingLayoutInspector
import ai.onehouse.lakeloader.layout.ShreddingLayoutInspector.LayoutReport
import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper, SerializationFeature}
import com.fasterxml.jackson.module.scala.DefaultScalaModule
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.spark.{SparkConf, SparkConfRedaction}
import org.apache.spark.sql.SparkSession

import java.nio.charset.StandardCharsets
import scala.collection.mutable
import scala.util.Try

/**
 * One write round.
 *
 * @param phase              phase in [[RunReport.phases]] holding the Spark task metrics of the
 *                           successful attempt; failed attempts have phases of their own
 * @param inputRecords       rows in the round's staged input, counted before the timed write
 * @param recordsPerSecond   input rows divided by the write duration of the successful attempt
 * @param attempts           write attempts, including failed ones
 */
case class RoundReport(
    round: Int,
    phase: String,
    operation: String,
    inputRecords: Long,
    startTimeMs: Long,
    endTimeMs: Long,
    durationMs: Long,
    recordsPerSecond: Double,
    attempts: Int,
    success: Boolean)

case class CompactionReport(runId: Int, startTimeMs: Long, endTimeMs: Long, durationMs: Long, success: Boolean)

/** Bytes and file count of one kind of file in the table. */
case class FileGroupStats(fileCount: Long, totalBytes: Long, averageFileBytes: Long)

/**
 * What the table occupies on storage, outside its metadata directories (Hudi's `.hoodie`, Delta's
 * `_delta_log`, Iceberg's `metadata`), after the run. Every file
 * counts, including older file slices the cleaner has not removed yet, so benchmark runs should
 * disable automatic cleaning to keep the totals independent of when the cleaner ran.
 */
case class TableStorageStats(total: FileGroupStats, byFileKind: Map[String, FileGroupStats])

/** Where and with what the run happened. Pinned with the results so later runs can be matched. */
case class RunEnvironment(
    sparkVersion: String,
    hudiVersion: Option[String],
    scalaVersion: String,
    javaVersion: String,
    master: String,
    executorCount: Int,
    defaultParallelism: Int,
    sparkConf: Map[String, String])

/**
 * Machine-readable result of one IncrementalLoader run.
 *
 * @param runMetadata  free-form values the caller pins to the run, such as the git commits of
 *                     Hudi and lake-loader that were built
 * @param generator    what each ChangeDataGenerator invocation recorded about how it generated
 *                     the input, in order of starting round
 * @param environment  None when it could not be read; see `reportErrors`
 * @param table        None when the table could not be listed; see `reportErrors`
 * @param shreddingLayoutError  why the layout could not be inspected, when it could not
 * @param runError     why the run failed, when it did; the report then covers the rounds before it
 * @param reportErrors parts of the report that could not be collected, and why
 */
case class RunReport(
    schemaVersion: Int,
    experimentId: String,
    tablePath: String,
    startTimeMs: Long,
    endTimeMs: Long,
    runMetadata: Map[String, String],
    loaderArgs: Seq[String],
    generator: Seq[JsonNode],
    environment: Option[RunEnvironment],
    rounds: Seq[RoundReport],
    compactions: Seq[CompactionReport],
    phases: Seq[PhaseMetrics],
    table: Option[TableStorageStats],
    shreddingLayout: Option[LayoutReport],
    shreddingLayoutError: Option[String],
    runError: Option[String],
    reportErrors: Seq[String])

object RunReport {

  /** Bumped when a field changes meaning, so diffing tools can tell report generations apart. */
  val SCHEMA_VERSION: Int = 1

  /**
   * File each ChangeDataGenerator invocation records its arguments in, inside the folder of the
   * first round it generated. The leading underscore makes Spark skip it when reading the round,
   * and keeping it inside a round folder keeps it out of the generator's wildcard read of all rounds.
   */
  val GENERATOR_RECORD_FILE: String = "_lakeloader_generator.json"

  def generatorRecordPath(outputPath: String, startRound: Int): String =
    s"$outputPath/$startRound/$GENERATOR_RECORD_FILE"

  // Spark conf entries matching this are left out of reports, since they may hold credentials.
  // Deliberately broad: a dropped harmless entry costs less than a leaked storage key.
  private val SECRET_CONF_PATTERN = "(?i).*(key|secret|password|token|credential|auth|sas).*"

  private val mapper: ObjectMapper =
    new ObjectMapper().registerModule(DefaultScalaModule).enable(SerializationFeature.INDENT_OUTPUT)

  def toJson(value: Any): String = mapper.writeValueAsString(value)

  def write(json: String, path: String, conf: Configuration): Unit = {
    val target = new Path(path)
    val out = target.getFileSystem(conf).create(target, true)
    try {
      out.write(json.getBytes(StandardCharsets.UTF_8))
    } finally {
      out.close()
    }
  }

  /** Reads every generator record under `inputPath`, ordered by starting round. */
  def readGeneratorRecords(inputPath: String, conf: Configuration): Seq[JsonNode] = {
    val pattern = new Path(s"$inputPath/*/$GENERATOR_RECORD_FILE")
    val fs = pattern.getFileSystem(conf)
    Option(fs.globStatus(pattern)).map(_.toSeq).getOrElse(Seq.empty)
        .flatMap(status => Try(status.getPath.getParent.getName.toInt).toOption.map(_ -> status.getPath))
        .sortBy(_._1)
        .map { case (_, path) =>
          val in = fs.open(path)
          try {
            mapper.readTree(in)
          } finally {
            in.close()
          }
        }
  }

  /**
   * The Spark conf as it may appear in a report: entries whose key looks like a credential are
   * left out, and Spark's own redaction then masks secrets found in keys or values, such as one
   * passed inside spark.driver.extraJavaOptions.
   */
  def reportableSparkConf(conf: SparkConf): Map[String, String] =
    SparkConfRedaction.redact(conf, conf.getAll.filterNot(_._1.matches(SECRET_CONF_PATTERN)).toSeq).toMap

  def environment(spark: SparkSession): RunEnvironment = {
    val sparkContext = spark.sparkContext
    // The driver is listed too; in local mode it is the only executor.
    val executors = sparkContext.statusTracker.getExecutorInfos.length
    RunEnvironment(
      sparkVersion = spark.version,
      hudiVersion = Option(classOf[org.apache.hudi.config.HoodieWriteConfig].getPackage)
        .flatMap(pkg => Option(pkg.getImplementationVersion)),
      scalaVersion = scala.util.Properties.versionNumberString,
      javaVersion = System.getProperty("java.version"),
      master = sparkContext.master,
      executorCount = Math.max(executors - 1, 1),
      defaultParallelism = sparkContext.defaultParallelism,
      sparkConf = reportableSparkConf(sparkContext.getConf))
  }

  /** Sizes and counts every file under the table path, outside its metadata directories, by kind of file. */
  def tableStorageStats(tablePath: String, conf: Configuration): TableStorageStats = {
    val root = new Path(tablePath)
    val fs = root.getFileSystem(conf)
    val hudiTable = ShreddingLayoutInspector.isHudiTable(root, conf)
    val sizesByKind = mutable.Map[String, mutable.ListBuffer[Long]]()
    val iterator = fs.listFiles(root, true)
    while (iterator.hasNext) {
      val file = iterator.next()
      val relative = root.toUri.relativize(file.getPath.toUri).getPath
      if (!ShreddingLayoutInspector.isTableMetadataPath(relative, hudiTable)) {
        val kind = ShreddingLayoutInspector.classify(file.getPath.getName).toString
        sizesByKind.getOrElseUpdate(kind, mutable.ListBuffer[Long]()) += file.getLen
      }
    }
    TableStorageStats(
      fileGroupStats(sizesByKind.values.flatten.toSeq),
      sizesByKind.map { case (kind, sizes) => kind -> fileGroupStats(sizes.toList) }.toMap)
  }

  private def fileGroupStats(sizes: Seq[Long]): FileGroupStats = {
    val total = sizes.sum
    FileGroupStats(sizes.size, total, if (sizes.isEmpty) 0L else total / sizes.size)
  }
}
