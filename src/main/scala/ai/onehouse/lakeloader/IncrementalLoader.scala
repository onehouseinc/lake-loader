package ai.onehouse.lakeloader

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

import ai.onehouse.lakeloader.configs.MergeMode.{DeleteInsert, UpdateInsert}
import ai.onehouse.lakeloader.configs.{ApiType, LoadConfig, MergeMode, OperationType, StorageFormat, WriteMode}
import ai.onehouse.lakeloader.configs.StorageFormat.{Delta, Hudi, Iceberg, Parquet}
import ai.onehouse.lakeloader.compaction.AsyncCompactionService
import ai.onehouse.lakeloader.layout.ShreddingLayoutInspector
import ai.onehouse.lakeloader.metrics.{CompactionReport, MetricsCollector, PhaseMetricsListener, RoundReport, RoundTiming, RunReport}
import ai.onehouse.lakeloader.parser.IncrementalLoaderParser
import org.apache.spark.ListenerBusUtil
import org.apache.hadoop.fs.Path
import org.apache.hudi.DataSourceWriteOptions
import org.apache.hudi.config.HoodieWriteConfig

import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.{DataFrame, SaveMode, SparkSession}
import ai.onehouse.lakeloader.utils.SparkUtils.executeSparkSql
import ai.onehouse.lakeloader.utils.StringUtils
import ai.onehouse.lakeloader.utils.StringUtils.lineSepBold
import ai.onehouse.lakeloader.ChangeDataGenerator.{PARTITION_PATH_FIELD_NAME, RECORD_KEY_FIELD_NAME}
import ai.onehouse.lakeloader.IncrementalLoader.getTablePath
import io.delta.tables.DeltaTable

import java.io.Serializable
import java.time.{Duration, Instant}

import java.util.concurrent.TimeoutException
import scala.collection.mutable.ListBuffer
import scala.util.{Failure, Success, Try}

class IncrementalLoader(
    val spark: SparkSession,
    val numRounds: Int = 10,
    val catalog: String = "spark_catalog",
    val database: String = "default")
    extends Serializable {

  val metricsCollector: MetricsCollector = new MetricsCollector()

  private def tryCreateTable(schema: StructType,
                             outputPath: String,
                             format: StorageFormat,
                             opts: Map[String, String],
                             nonPartitioned: Boolean,
                             scenarioId: String,
                             writeMode: WriteMode = WriteMode.CopyOnWrite,
                             roundNo: Int,
                             asyncCompactionEnabled: Boolean = false,
                             compactionTargetFileSize: Long = 120 * 1024 * 1024,
                             recordKeyField: String = RECORD_KEY_FIELD_NAME,
                             partitionPathField: String = PARTITION_PATH_FIELD_NAME): Unit = {

    val tableName = format match {
      case Hudi => genHudiTableName(scenarioId)
      case Iceberg => genIcebergTableName(scenarioId)
    }
    val escapedTableName = escapeTableName(tableName)
    val targetPath = getTablePath(outputPath, tableName)

    dropTableIfExists(format, escapedTableName, targetPath, roundNo)

    val createTableSql = format match {
      case StorageFormat.Hudi =>
        s"""
           |CREATE TABLE $escapedTableName (
           |  ${schema.toDDL}
           |)
           |USING HUDI
           |TBLPROPERTIES (
           |  type = '${writeMode.asHudiSqlWriteTableType}',
           |  primaryKey = '$recordKeyField',
           |  ${serializeOptionsForSql(opts)}
           |)
           |LOCATION '$targetPath'
           |${if (nonPartitioned) "" else s"PARTITIONED BY ($partitionPathField)"}
           |""".stripMargin

      case StorageFormat.Iceberg =>
        val icebergTableProps = buildIcebergTableProperties(opts, writeMode, asyncCompactionEnabled, compactionTargetFileSize)
        s"""
           |CREATE TABLE IF NOT EXISTS $escapedTableName (
           |  ${schema.toDDL}
           |)
           |USING ICEBERG
           |${if (icebergTableProps.nonEmpty) s"TBLPROPERTIES (\n  $icebergTableProps\n)" else ""}
           |LOCATION '$targetPath'
           |${if (nonPartitioned) "" else s"PARTITIONED BY ($partitionPathField)"}
           |""".stripMargin

      case _ =>
        throw new UnsupportedOperationException(s"$format is not supported currently")
    }

    executeSparkSql(spark, createTableSql)
  }

  private def updateIcebergTable(scenarioId: String): Unit = {
    val tableName = genIcebergTableName(scenarioId)
    val escapedTableName = escapeTableName(tableName)
    val updateQuery = s"ALTER TABLE $escapedTableName SET TBLPROPERTIES ('write.distribution-mode' = 'hash')"
    println("Running update query to reset write.distribution-mode - " + updateQuery)

    spark.sql(updateQuery)
  }

  private def buildIcebergTableProperties(
      userOpts: Map[String, String],
      writeMode: WriteMode,
      asyncCompactionEnabled: Boolean = false,
      compactionTargetFileSize: Long = 120 * 1024 * 1024): String = {
    val writeModeStr = writeMode.asString

    // Build base write mode properties (deletion file type uses Iceberg defaults based on table spec version)
    val writeModeProps = Map(
      "write.delete.mode" -> writeModeStr,
      "write.update.mode" -> writeModeStr,
      "write.merge.mode" -> writeModeStr)

    // Set target file size for ingestion when MOR and async compaction are enabled
    val fileSizeProps = if (writeMode == WriteMode.MergeOnRead && asyncCompactionEnabled) {
      Map("write.target-file-size-bytes" -> compactionTargetFileSize.toString)
    } else {
      Map.empty[String, String]
    }

    // Combine all properties, with user options taking precedence
    val allProps = writeModeProps ++ fileSizeProps ++ userOpts
    serializeOptionsForSql(allProps)
  }

  private def dropTableIfExists(format: StorageFormat,
                                escapedTableName: String,
                                targetPathStr: String,
                                roundNo: Int): Unit = {
    format match {
      case StorageFormat.Iceberg =>
        // Since Iceberg persists its catalog information w/in the manifest it's sufficient to just
        // drop the table from SQL
        if (roundNo == 0) {
          executeSparkSql(spark, s"DROP TABLE IF EXISTS $escapedTableName PURGE")
        }

      case StorageFormat.Hudi =>
        executeSparkSql(spark, s"DROP TABLE IF EXISTS $escapedTableName PURGE")

        val targetPath = new Path(targetPathStr)
        val fs = targetPath.getFileSystem(spark.sparkContext.hadoopConfiguration)

        fs.delete(targetPath, true)
    }
  }

  private def buildMergeCondition(mergeColumns: Seq[String]): String = {
    mergeColumns.map(col => s"t.$col = s.$col").mkString(" AND ")
  }

  private def buildUpdateSetClause(updateColumns: Seq[String]): String = {
    if (updateColumns.isEmpty) {
      "*"
    } else {
      updateColumns.map(col => s"$col = s.$col").mkString(", ")
    }
  }

  private def buildUpdateExprMap(updateColumns: Seq[String]): Map[String, String] = {
    if (updateColumns.isEmpty) {
      Map.empty
    } else {
      updateColumns.map(col => col -> s"newData.$col").toMap
    }
  }

  def doWrites(
                inputPath: String,
                outputPath: String,
                format: StorageFormat = Parquet,
                initialOperation: OperationType = OperationType.BulkInsert,
                operation: OperationType = OperationType.Upsert,
                apiType: ApiType = ApiType.SparkDatasourceApi,
                initialOpts: Map[String, String] = Map(),
                opts: Map[String, String] = Map(),
                cacheInput: Boolean = false,
                overwrite: Boolean = true,
                nonPartitioned: Boolean = false,
                experimentId: String = StringUtils.generateRandomString(10),
                startRound: Int = 0,
                mergeConditionColumns: Seq[String] = Seq(RECORD_KEY_FIELD_NAME, PARTITION_PATH_FIELD_NAME),
                updateColumns: Seq[String] = Seq.empty,
                mergeMode: MergeMode = MergeMode.UpdateInsert,
                writeMode: WriteMode = WriteMode.CopyOnWrite,
                asyncCompactionEnabled: Boolean = false,
                compactionFrequencyCommits: Int = 3,
                runFinalCompaction: Boolean = true,
                maxRetries: Int = 5,
                compactionMinFileSize: Long = 100 * 1024 * 1024,
                compactionTargetFileSize: Long = 120 * 1024 * 1024,
                deltaOptimizeWrite: Boolean = true,
                recordKeyField: String = RECORD_KEY_FIELD_NAME,
                partitionPathField: String = PARTITION_PATH_FIELD_NAME,
                metricsOutputPath: Option[String] = None,
                variantArm: Option[ShreddingLayoutInspector.Arms.Arm] = None,
                runMetadata: Map[String, String] = Map.empty,
                loaderArgs: Seq[String] = Seq.empty): Unit = {
    require(inputPath.nonEmpty, "Input path cannot be empty")
    require(outputPath.nonEmpty, "Output path cannot be empty")
    val runStartMs = System.currentTimeMillis()
    val reportRequested = metricsOutputPath.isDefined || variantArm.isDefined
    val phaseListener = if (reportRequested) Some(new PhaseMetricsListener()) else None
    val roundReports = new ListBuffer[RoundReport]()
    var runFailure: Option[Throwable] = None

    val compactionStatus =
      if (asyncCompactionEnabled) s"ENABLED (every $compactionFrequencyCommits commits)" else "DISABLED"
    println(s"""
         |$lineSepBold
         |Executing $experimentId ($numRounds rounds)
         |Async Compaction: $compactionStatus
         |$lineSepBold
         |""".stripMargin)

    // Determine table name and path for compaction
    val tableName = format match {
      case Hudi    => genHudiTableName(experimentId)
      case Iceberg => genIcebergTableName(experimentId)
      case Delta   => s"delta-$experimentId"
      // writeToParquet always writes to <outputPath>/parquet
      case Parquet => "parquet"
      case _       => experimentId
    }
    val tablePath = getTablePath(outputPath, tableName)

    val concurrencyOpts = if (writeMode == WriteMode.MergeOnRead && asyncCompactionEnabled && format == Hudi) {
      // Base concurrency control options required for concurrent writes
      Map(
        "hoodie.write.concurrency.mode" -> "optimistic_concurrency_control",
        "hoodie.clean.failed.writes.policy" -> "LAZY",
        "hoodie.write.lock.provider" -> "org.apache.hudi.client.transaction.lock.InProcessLockProvider"
      )
    } else {
      Map.empty[String, String]
    }

    if (concurrencyOpts.nonEmpty) {
      println(s"Injecting Hudi concurrency options: $concurrencyOpts")
    }

    // Configure Hudi options for async compaction
    val compactionOpts = if (writeMode == WriteMode.MergeOnRead && asyncCompactionEnabled && format == Hudi) {
      executeSparkSql(spark, "SET hoodie.compact.inline = false")
      executeSparkSql(spark, "SET hoodie.compact.schedule.inline = true")
      Map("hoodie.compact.inline" -> "false",
        "hoodie.compact.schedule.inline" -> "true",
        "hoodie.compact.inline.max.delta.commits" -> compactionFrequencyCommits.toString
      )
    } else {
      Map.empty[String, String]
    }

    if (compactionOpts.nonEmpty) {
      println(s"[Ingestion] Injecting Hudi concurrency options: $compactionOpts")
    }

    // Initialize async compaction service if enabled
    val compactionService: Option[AsyncCompactionService] =
      if (asyncCompactionEnabled && format != Parquet) {
        // Merge user options with compaction options for the service
        val serviceWriteOpts = opts ++ concurrencyOpts
        val service = new AsyncCompactionService(
          spark = spark,
          format = format,
          tablePath = tablePath,
          tableName = tableName,
          metricsCollector = metricsCollector,
          writeOptions = serviceWriteOpts,
          compactionFrequencyCommits = compactionFrequencyCommits,
          compactionMinFileSize = compactionMinFileSize,
          compactionTargetFileSize = compactionTargetFileSize)
        service.start()
        Some(service)
      } else {
        None
      }

    val allRoundTimes = new ListBuffer[Long]()

    // Registered just before the try whose finally removes it, so failed setup cannot leak it.
    phaseListener.foreach(spark.sparkContext.addSparkListener)
    try {
      (startRound until startRound + numRounds).foreach(roundNo => {
        println(s"""
             |$lineSepBold
             |Writing round ${roundNo - startRound + 1} / $numRounds (absolute round: $roundNo)
             |$lineSepBold
             |""".stripMargin)

        val saveMode = if (roundNo == 0 && overwrite) {
          SaveMode.Overwrite
        } else {
          SaveMode.Append
        }

        val targetOperation = if (roundNo == 0) {
          initialOperation
        } else {
          operation
        }

      val rawDF =
        spark.read
          .format(ChangeDataGenerator.DEFAULT_DATA_GEN_FORMAT)
          .load(s"$inputPath/$roundNo")

      // Counted outside the timed write; parquet answers a count from its footers.
      PhaseMetricsListener.clearPhase(spark.sparkContext)
      val inputRecords = if (reportRequested) rawDF.count() else 0L

      if (cacheInput) {
        rawDF.cache()
        println(s"Cached ${rawDF.count()} records from $inputPath")
      }

      val targetOpts = if (roundNo == 0) {
        initialOpts ++ compactionOpts
      } else {
        opts ++ compactionOpts
      }

      // Some formats (like Iceberg) require creating table in the Catalog
      // before you are able to ingest data into it
      if (roundNo == startRound && (apiType == ApiType.SparkSqlApi || format == StorageFormat.Iceberg)) {
        tryCreateTable(
          rawDF.schema,
          outputPath,
          format,
          targetOpts ++ compactionOpts,
          nonPartitioned,
          experimentId,
          writeMode,
          roundNo,
          asyncCompactionEnabled,
          compactionTargetFileSize,
          recordKeyField,
          partitionPathField)
      }

      // Want to reset the write distribution mode to hash after first commit for Iceberg
      if (roundNo >= 1 && format == StorageFormat.Iceberg && !nonPartitioned) {
        updateIcebergTable(experimentId)
      }

      val inputDF = if (nonPartitioned || roundNo != 0) {
        rawDF
      } else {
        rawDF.sort(partitionPathField, recordKeyField)
      }

        var attempt = 0
        var success = false

        while (attempt <= maxRetries && !success) {
          val startTime = Instant.now()
          val phase = PhaseMetricsListener.roundPhase(roundNo, attempt)
          PhaseMetricsListener.setPhase(spark.sparkContext, phase)
          try {
            if (attempt > 0) {
              println(s"""
                   |$lineSepBold
                   |Retrying round ${roundNo - startRound + 1} (attempt ${attempt + 1}/${maxRetries + 1})
                   |$lineSepBold
                   |""".stripMargin)
            }

            val roundTiming = doWriteRound(
              inputDF,
              outputPath,
              format,
              apiType,
              saveMode,
              targetOperation,
              targetOpts,
              nonPartitioned,
              mergeConditionColumns,
              updateColumns,
              mergeMode,
              experimentId,
              writeMode,
              deltaOptimizeWrite,
              recordKeyField,
              partitionPathField)

            allRoundTimes += roundTiming.durationMs
            val batchMetrics = metricsCollector.recordBatch(
              roundNo,
              roundTiming.startTime,
              roundTiming.endTime,
              success = true)

            println(s"""
                 |$lineSepBold
                 |Round ${roundNo - startRound + 1} (roundNo=$roundNo) completed
                 |  Write timing: $roundTiming
                 |  Metrics: $batchMetrics
                 |$lineSepBold
                 |""".stripMargin)

            // Notify compaction service of new commit
            compactionService.foreach(_.notifyNewCommit())
            // Recorded last, so a failure above cannot leave a report for an attempt that is retried.
            roundReports += RoundReport(
              round = roundNo,
              phase = phase,
              operation = targetOperation.asString,
              inputRecords = inputRecords,
              startTimeMs = roundTiming.startTime.toEpochMilli,
              endTimeMs = roundTiming.endTime.toEpochMilli,
              durationMs = roundTiming.durationMs,
              recordsPerSecond =
                if (roundTiming.durationMs > 0) inputRecords * 1000.0 / roundTiming.durationMs else 0.0,
              attempts = attempt + 1,
              success = true)
            success = true

          } catch {
            case e: Throwable =>
              val endTime = Instant.now()

              val batchMetrics = metricsCollector.recordBatch(
                roundNo,
                startTime,
                endTime,
                success = false,
                Some(e.getMessage))

              println(s"""
                   |$lineSepBold
                   |Round ${roundNo - startRound + 1} (roundNo=$roundNo) FAILED (attempt ${attempt + 1}/${maxRetries + 1})
                   |  Error: ${e.getMessage}
                   |  Metrics: $batchMetrics
                   |$lineSepBold
                   |""".stripMargin)

              attempt += 1
              if (attempt > maxRetries) {
                throw e
              }
          }
        }

        PhaseMetricsListener.clearPhase(spark.sparkContext)
        inputDF.unpersist()
      })
    } catch {
      // Held until the report is written, so a failed run still leaves its report behind.
      case e: Throwable => runFailure = Some(e)
    } finally {
      // Shutdown compaction service
      try {
        compactionService.foreach(_.shutdown(runFinalCompaction))
      } catch {
        case e: Throwable => if (runFailure.isEmpty) runFailure = Some(e) else runFailure.get.addSuppressed(e)
      }
      PhaseMetricsListener.clearPhase(spark.sparkContext)
      phaseListener.foreach { listener =>
        // Task events arrive asynchronously; let the queued ones reach the listener before removing it.
        try {
          ListenerBusUtil.waitUntilEmpty(spark.sparkContext, PhaseMetricsListener.DRAIN_TIMEOUT_MS)
        } catch {
          case _: TimeoutException =>
            println(s"WARN: Spark listener events still queued after ${PhaseMetricsListener.DRAIN_TIMEOUT_MS}ms; " +
              "phase metrics may miss the last tasks")
        }
        spark.sparkContext.removeSparkListener(listener)
      }
    }

    println(s"""
         |$lineSepBold
         |Total time taken by all rounds (${format}): ${allRoundTimes.sum}
         |Per round: ${allRoundTimes.toList}
         |$lineSepBold
         |""".stripMargin)

    try {
      // Print comprehensive metrics summary
      metricsCollector.printSummary()

      if (reportRequested) {
        // Round 0 writes with initialOpts; later rounds and compactions write with opts. Only the
        // option sets that actually wrote something are checked against the arm.
        val roundsAttempted = metricsCollector.getBatchMetrics.map(_.roundNo).toSet
        val usedWriteOptions =
          (if (roundsAttempted.contains(0)) Seq(initialOpts) else Seq.empty) ++
            (if (roundsAttempted.exists(_ > 0) || metricsCollector.getCompactionMetrics.nonEmpty) Seq(opts)
             else Seq.empty)
        reportRun(
          inputPath,
          tablePath,
          experimentId,
          runStartMs,
          roundReports.toList,
          phaseListener,
          metricsOutputPath,
          variantArm,
          usedWriteOptions.map(ShreddingLayoutInspector.shreddingEnabledByConfig),
          runMetadata,
          loaderArgs,
          runFailure)
      }
    } catch {
      // When the run already failed, its failure is the one to surface; keep this one attached.
      case e: Throwable if runFailure.isDefined => runFailure.get.addSuppressed(e)
    }
    runFailure.foreach(failure => throw failure)
  }

  /**
   * Writes the run report and applies the VARIANT arm guard. The report is written before the
   * guard fails the run, so a failed run still leaves its layout behind for inspection. Parts that
   * cannot be collected are left out and listed in the report's errors rather than losing it. When
   * the run itself failed, the report records that and the guard does not add a second failure.
   */
  private def reportRun(
      inputPath: String,
      tablePath: String,
      experimentId: String,
      runStartMs: Long,
      rounds: Seq[RoundReport],
      phaseListener: Option[PhaseMetricsListener],
      metricsOutputPath: Option[String],
      variantArm: Option[ShreddingLayoutInspector.Arms.Arm],
      shreddingEnabledByConfig: Seq[Boolean],
      runMetadata: Map[String, String],
      loaderArgs: Seq[String],
      runFailure: Option[Throwable]): Unit = {
    val hadoopConf = spark.sparkContext.hadoopConfiguration
    val reportErrors = ListBuffer[String]()
    def collect[T](part: String)(value: => T): Option[T] =
      Try(value) match {
        case Success(collected) => Some(collected)
        case Failure(error) =>
          reportErrors += s"$part: $error"
          None
      }
    val layoutAttempt = variantArm.map(arm =>
      Try(ShreddingLayoutInspector.inspect(tablePath, hadoopConf, Some(arm), shreddingEnabledByConfig)))
    val layout = layoutAttempt.flatMap(_.toOption)
    val report = RunReport(
      schemaVersion = RunReport.SCHEMA_VERSION,
      experimentId = experimentId,
      tablePath = tablePath,
      startTimeMs = runStartMs,
      endTimeMs = System.currentTimeMillis(),
      runMetadata = runMetadata,
      loaderArgs = loaderArgs,
      generator = collect("generator")(RunReport.readGeneratorRecords(inputPath, hadoopConf)).getOrElse(Seq.empty),
      environment = collect("environment")(RunReport.environment(spark)),
      rounds = rounds,
      compactions = metricsCollector.getCompactionMetrics.map(compaction =>
        CompactionReport(
          compaction.runId,
          compaction.startTime.toEpochMilli,
          compaction.endTime.toEpochMilli,
          compaction.durationMs,
          compaction.success)),
      phases = phaseListener.map(_.snapshot().values.toSeq.sortBy(_.phase)).getOrElse(Seq.empty),
      table = collect("table")(RunReport.tableStorageStats(tablePath, hadoopConf)),
      shreddingLayout = layout,
      shreddingLayoutError = layoutAttempt.flatMap(_.failed.toOption).map(_.toString),
      runError = runFailure.map(_.toString),
      reportErrors = reportErrors.toList)
    val json = RunReport.toJson(report)
    metricsOutputPath match {
      case Some(directory) =>
        val reportPath = s"$directory/$experimentId.json"
        RunReport.write(json, reportPath, hadoopConf)
        println(s"Run report written to $reportPath")
      case None =>
        println(json)
    }
    if (runFailure.isDefined) {
      return
    }
    layoutAttempt.flatMap(_.failed.toOption).foreach { error =>
      throw new IllegalStateException(s"Could not inspect the VARIANT layout of $tablePath", error)
    }
    layout.flatMap(_.armGuard).filterNot(_.passed).foreach { guard =>
      throw new IllegalStateException(
        s"VARIANT layout of $tablePath contradicts the ${guard.arm} arm: ${guard.messages.mkString("; ")}")
    }
  }

  def doWriteRound(
      inputDF: DataFrame,
      outputPath: String,
      format: StorageFormat = Parquet,
      apiType: ApiType = ApiType.SparkDatasourceApi,
      saveMode: SaveMode = SaveMode.Append,
      operation: OperationType = OperationType.Upsert,
      opts: Map[String, String] = Map(),
      nonPartitioned: Boolean = false,
      mergeConditionColumns: Seq[String],
      updateColumns: Seq[String],
      mergeMode: MergeMode,
      experimentId: String,
      writeMode: WriteMode = WriteMode.CopyOnWrite,
      deltaOptimizeWrite: Boolean = true,
      recordKeyField: String = RECORD_KEY_FIELD_NAME,
      partitionPathField: String = PARTITION_PATH_FIELD_NAME): RoundTiming = {
    val startTime = Instant.now()

    format match {
      case Hudi =>
        val tableName = genHudiTableName(experimentId)
        writeToHudi(
          inputDF,
          operation,
          outputPath,
          apiType,
          saveMode,
          opts,
          nonPartitioned,
          mergeConditionColumns,
          updateColumns,
          mergeMode,
          tableName,
          writeMode,
          recordKeyField,
          partitionPathField)
      case Delta =>
        val tableName = s"delta-$experimentId"
        writeToDelta(
          inputDF,
          operation,
          outputPath,
          saveMode,
          nonPartitioned,
          mergeConditionColumns,
          updateColumns,
          mergeMode,
          tableName,
          writeMode,
          deltaOptimizeWrite,
          partitionPathField)
      case Parquet =>
        writeToParquet(inputDF, operation, outputPath, saveMode)
      case Iceberg =>
        val tableName = genIcebergTableName(experimentId)
        writeToIceberg(
          inputDF,
          operation,
          nonPartitioned,
          mergeConditionColumns,
          updateColumns,
          mergeMode,
          tableName,
          partitionPathField)
      case _ =>
        throw new UnsupportedOperationException(s"$format is not supported")
    }

    val endTime = Instant.now()
    val durationMs = Duration.between(startTime, endTime).toMillis
    println(s"Took ${durationMs} ms.")
    RoundTiming(startTime, endTime, durationMs)
  }

  private def writeToIceberg(
      df: DataFrame,
      operation: OperationType,
      nonPartitioned: Boolean,
      mergeConditionColumns: Seq[String],
      updateColumns: Seq[String],
      mergeMode: MergeMode,
      tableName: String,
      partitionPathField: String = PARTITION_PATH_FIELD_NAME): Unit = {
    val escapedTableName = escapeTableName(tableName)
    df.createOrReplaceTempView(s"source")

    operation match {
      case OperationType.Insert | OperationType.BulkInsert =>
        // NOTE: Iceberg requires ordering of the dataset when being inserted into partitioned tables
        val insertIntoTableSql =
          s"""
             |INSERT INTO $escapedTableName
             |SELECT * FROM source ${if (nonPartitioned) "" else ""}
             |""".stripMargin

        executeSparkSql(spark, insertIntoTableSql)

      case OperationType.Upsert =>
        df.createOrReplaceTempView(s"source")

        val mergeCondition = buildMergeCondition(mergeConditionColumns)
        val updateSetClause = buildUpdateSetClause(updateColumns)

        val matchedClause = mergeMode match {
          case UpdateInsert =>
            s"WHEN MATCHED THEN UPDATE SET $updateSetClause"
          case DeleteInsert =>
            "WHEN MATCHED THEN DELETE"
        }

        // Execute MERGE INTO performing
        //   - Updates for all records w/ matching (partition, key) tuples
        //   - Inserts for all remaining records
        executeSparkSql(
          spark,
          s"""
             |MERGE INTO $escapedTableName t
             |USING (SELECT * FROM source s)
             |ON $mergeCondition
             |$matchedClause
             |WHEN NOT MATCHED THEN INSERT *
             |""".stripMargin)
    }
  }

  private def writeToDelta(
      df: DataFrame,
      operation: OperationType,
      outputPath: String,
      saveMode: SaveMode,
      nonPartitioned: Boolean,
      mergeConditionColumns: Seq[String],
      updateColumns: Seq[String],
      mergeMode: MergeMode,
      tableName: String,
      writeMode: WriteMode,
      deltaOptimizeWrite: Boolean = true,
      partitionPathField: String = PARTITION_PATH_FIELD_NAME): Unit = {
    val targetPath = s"$outputPath/$tableName"
    operation match {
      case OperationType.Insert | OperationType.BulkInsert =>
        val writer = df.write.format("delta")
        // Enable deletion vectors for merge-on-read mode
        val optionedWriter = writeMode match {
          case WriteMode.MergeOnRead =>
            writer.option("delta.enableDeletionVectors", "true")
          case WriteMode.CopyOnWrite =>
            writer
        }

        val partitionedWriter = if (nonPartitioned) {
          optionedWriter
        } else {
          optionedWriter.partitionBy(partitionPathField)
        }

        partitionedWriter
          .mode(saveMode)
          .save(targetPath)

      case OperationType.Upsert =>
        if (deltaOptimizeWrite && !nonPartitioned) {
          spark.conf.set("spark.databricks.delta.optimizeWrite.enabled", "true")
        }

        if (!DeltaTable.isDeltaTable(targetPath)) {
          throw new UnsupportedOperationException("Operation 'upsert' cannot be performed")
        } else {
          val deltaTable = DeltaTable.forPath(targetPath)

          val mergeCondition =
            mergeConditionColumns.map(col => s"oldData.$col = newData.$col").mkString(" AND ")

          val mergeBuilder = deltaTable
            .as("oldData")
            .merge(df.as("newData"), mergeCondition)
          val matchedBuilder = mergeMode match {
            case UpdateInsert =>
              if (updateColumns.isEmpty) {
                mergeBuilder.whenMatched.updateAll()
              } else {
                val updateMap = buildUpdateExprMap(updateColumns)
                mergeBuilder.whenMatched.updateExpr(updateMap)
              }
            case DeleteInsert =>
              mergeBuilder.whenMatched.delete()
          }

          matchedBuilder.whenNotMatched
            .insertAll()
            .execute()
        }
    }
  }

  private def writeToParquet(
      df: DataFrame,
      operation: OperationType,
      outputPath: String,
      saveMode: SaveMode): Unit = {
    operation match {
      case OperationType.Insert | OperationType.BulkInsert =>
        df.write
          .format("parquet")
          .mode(saveMode)
          .save(s"$outputPath/parquet")

      case OperationType.Upsert =>
        throw new UnsupportedOperationException("Operation 'upsert' is not supported for Parquet")
    }
  }

  private def writeToHudi(
      df: DataFrame,
      operation: OperationType,
      outputPath: String,
      apiType: ApiType,
      saveMode: SaveMode,
      opts: Map[String, String],
      nonPartitioned: Boolean,
      mergeConditionColumns: Seq[String],
      updateColumns: Seq[String],
      mergeMode: MergeMode,
      tableName: String,
      writeMode: WriteMode,
      recordKeyField: String = RECORD_KEY_FIELD_NAME,
      partitionPathField: String = PARTITION_PATH_FIELD_NAME): Unit = {
    apiType match {
      case ApiType.SparkDatasourceApi =>
        require(
          mergeMode != MergeMode.DeleteInsert,
          "Hudi sparkDataSourceApi does not support delete operations.")
        require(
          updateColumns.isEmpty,
          "Hudi sparkDataSourceApi does not support partial column updates.")
        require(
          mergeConditionColumns == (if (nonPartitioned) {
            Seq(recordKeyField)
          } else {
            Seq(recordKeyField, partitionPathField)
          }),
          s"Hudi sparkDataSourceApi does not support custom merge conditions: $mergeConditionColumns")

        val recordKeyAndPartitionOpts = if (nonPartitioned) {
          Map(DataSourceWriteOptions.RECORDKEY_FIELD.key() -> recordKeyField)
        } else {
          Map(DataSourceWriteOptions.PARTITIONPATH_FIELD.key() -> partitionPathField,
            DataSourceWriteOptions.RECORDKEY_FIELD.key() -> recordKeyField)
        }

        val targetOpts = opts ++ recordKeyAndPartitionOpts ++ Map(HoodieWriteConfig.TBL_NAME.key() -> "hudi")

        df.write
          .format("hudi")
          .options(targetOpts)
          .option(DataSourceWriteOptions.TABLE_TYPE.key, writeMode.asHudiDatasourceWriteTableType)
          .option(DataSourceWriteOptions.OPERATION.key, operation.asString)
          .mode(saveMode)
          .save(getTablePath(outputPath, tableName))

      case ApiType.SparkSqlApi =>
        df.createOrReplaceTempView("source")
        val escapedTableName = escapeTableName(tableName)

        // Apply custom write options via ALTER TABLE SET TBLPROPERTIES
        if (opts.nonEmpty) {
          executeSparkSql(
            spark,
            s"ALTER TABLE $escapedTableName SET TBLPROPERTIES (${serializeOptionsForSql(opts)})")
        }

        operation match {
          case OperationType.Insert | OperationType.BulkInsert =>
            executeSparkSql(
              spark,
              s"ALTER TABLE $escapedTableName SET TBLPROPERTIES ("
                + s"'hoodie.spark.sql.insert.into.operation'='${operation.asString}')")
            val insertIntoTableSql =
              s"""
                 |INSERT INTO $escapedTableName
                 |SELECT * FROM source
                 |""".stripMargin
            executeSparkSql(spark, insertIntoTableSql)
          case OperationType.Upsert =>
            val mergeCondition = buildMergeCondition(mergeConditionColumns)
            val updateSetClause = buildUpdateSetClause(updateColumns)
            val matchedClause = mergeMode match {
              case UpdateInsert =>
                s"WHEN MATCHED THEN UPDATE SET $updateSetClause"
              case DeleteInsert =>
                "WHEN MATCHED THEN DELETE"
            }

            // Execute MERGE INTO
            executeSparkSql(
              spark,
              s"""
                 |MERGE INTO $escapedTableName t
                 |USING (SELECT * FROM source s)
                 |ON $mergeCondition
                 |$matchedClause
                 |WHEN NOT MATCHED THEN INSERT *
                 |""".stripMargin)
        }
    }
  }

  private def escapeTableName(tableName: String): String =
    tableName.split('.').map(np => s"`$np`").mkString(".")

  private def serializeOptionsForSql(opts: Map[String, String]): String =
    opts.map { case (k, v) => s"'$k'='$v'" }.mkString(",")

  private def genIcebergTableName(experimentId: String): String =
    s"$catalog.$database.iceberg_$experimentId"

  private def genHudiTableName(experimentId: String): String =
    s"$catalog.$database.hudi-$experimentId".replace("-", "_")
}

object IncrementalLoader {
  def main(args: Array[String]): Unit = {
    IncrementalLoaderParser.parser.parse(args, LoadConfig()) match {
      case Some(config) =>
        val format = StorageFormat.fromString(config.format)
        val apiType = ApiType.fromString(config.apiType)

        if (apiType == ApiType.SparkSqlApi && format != StorageFormat.Hudi) {
          System.err.println(s"Error: --api-type spark-sql is only supported with --format hudi. Got: --format ${config.format}")
          sys.exit(1)
        }

        val spark = SparkSession.builder
          .appName("lake-loader incremental data loader")
          .getOrCreate()

        val dataLoader =
          new IncrementalLoader(spark, config.numberOfRounds, config.catalog, config.database)
        dataLoader.doWrites(
          config.inputPath,
          config.outputPath,
          format = format,
          initialOperation = OperationType.fromString(config.initialOperationType),
          operation = OperationType.fromString(config.operationType),
          apiType = apiType,
          initialOpts = config.initialOptions,
          opts = config.options,
          nonPartitioned = config.nonPartitioned,
          experimentId = config.experimentId,
          startRound = config.startRound,
          mergeConditionColumns = IncrementalLoaderParser.getMergeConditionColumns(config),
          updateColumns = config.updateColumns,
          mergeMode = MergeMode.fromString(config.mergeMode),
          writeMode = WriteMode.fromString(config.writeMode),
          asyncCompactionEnabled = config.asyncCompactionEnabled,
          compactionFrequencyCommits = config.compactionFrequencyCommits,
          runFinalCompaction = config.runFinalCompaction,
          maxRetries = config.maxRetries,
          compactionMinFileSize = config.compactionMinFileSize,
          compactionTargetFileSize = config.compactionTargetFileSize,
          deltaOptimizeWrite = config.deltaOptimizeWrite,
          recordKeyField = config.recordKeyField,
          partitionPathField = config.partitionPathField,
          metricsOutputPath = config.metricsOutputPath,
          variantArm = config.variantArm,
          runMetadata = config.runMetadata,
          loaderArgs = args.toSeq)
        spark.stop()
      case None =>
        // scopt already prints help
        sys.exit(1)
    }
  }

  def getTablePath(outputPath: String, tableName: String): String = {
    s"$outputPath/${tableName.replace('.', '/')}"
  }
}
