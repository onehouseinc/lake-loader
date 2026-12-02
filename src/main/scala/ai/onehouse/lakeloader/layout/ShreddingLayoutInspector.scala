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

package ai.onehouse.lakeloader.layout

import ai.onehouse.lakeloader.layout.ShreddingLayoutInspector.FileKinds.FileKind
import ai.onehouse.lakeloader.metrics.RunReport
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileStatus, Path}
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.util.HadoopInputFile
import org.apache.parquet.schema.{GroupType, Type}

import java.security.MessageDigest
import java.util.concurrent.{Callable, Executors, TimeUnit}
import scala.collection.JavaConverters._
import scala.collection.mutable

/**
 * Reads the parquet footers of a table's data files and reports how VARIANT columns were laid out:
 * which `typed_value` layouts appear and in how many files, and how the column bytes split between
 * typed columns and residual `value` blobs. Base files and native parquet log files are reported
 * separately, since MOR tables shred them at different points. Only footers are read, never data.
 * Every data file on storage is read, including older file slices the cleaner has not removed yet,
 * so the layout covers everything the run wrote rather than only the latest snapshot.
 */
object ShreddingLayoutInspector {

  /** Kinds of files under a Hudi table path. */
  object FileKinds extends Enumeration {
    type FileKind = Value
    val BaseFile, NativeLogFile, InlineLogFile, Other = Value
  }

  /** Which benchmark arm a table was written by, and so which layout it must have. */
  object Arms extends Enumeration {
    type Arm = Value
    val Shredded, Unshredded = Value
  }

  /**
   * Byte split of one VARIANT column across files.
   *
   * @param typedBytes          bytes in leaf `typed_value` columns
   * @param residualValueBytes  bytes in the top-level `value` column, which holds unshredded fields
   * @param fieldFallbackBytes  bytes in per-field `value` columns, which hold values whose type did
   *                            not match the field's typed column
   * @param metadataBytes       bytes in the `metadata` column
   */
  case class ColumnBytes(
      typedBytes: Long,
      residualValueBytes: Long,
      fieldFallbackBytes: Long,
      metadataBytes: Long) {
    def +(other: ColumnBytes): ColumnBytes =
      ColumnBytes(
        typedBytes + other.typedBytes,
        residualValueBytes + other.residualValueBytes,
        fieldFallbackBytes + other.fieldFallbackBytes,
        metadataBytes + other.metadataBytes)

    /** Share of the value bytes that sit in typed columns; 0 when there are no value bytes. */
    def shreddedFraction: Double = {
      val valueBytes = typedBytes + residualValueBytes + fieldFallbackBytes
      if (valueBytes == 0) 0.0 else typedBytes.toDouble / valueBytes
    }
  }

  object ColumnBytes {
    val zero: ColumnBytes = ColumnBytes(0, 0, 0, 0)
  }

  /**
   * One distinct layout of a VARIANT column.
   *
   * @param layout       `UNSHREDDED`, or the column's `typed_value` schema
   * @param fingerprint  short hash of `layout`, for comparing runs
   * @param fileCount    number of files written with this layout
   */
  case class LayoutCount(layout: String, fingerprint: String, fileCount: Int)

  /** Layouts and bytes of one VARIANT column within one kind of file. */
  case class ColumnReport(
      column: String,
      layouts: Seq[LayoutCount],
      shreddedFileCount: Int,
      bytes: ColumnBytes,
      shreddedFraction: Double)

  /** Footer findings for one kind of file. */
  case class FileKindReport(fileKind: String, fileCount: Int, totalBytes: Long, columns: Seq[ColumnReport])

  /**
   * The arm guard's verdict.
   *
   * @param passed    false when the table's layout contradicts its arm
   * @param messages  why it failed, or notes worth keeping when it passed
   */
  case class ArmGuard(arm: String, passed: Boolean, inferenceAvailable: Option[Boolean], messages: Seq[String])

  case class LayoutReport(tablePath: String, fileKinds: Seq[FileKindReport], armGuard: Option[ArmGuard])

  /** Footer findings for one VARIANT column in one file. */
  private[lakeloader] case class FileColumn(column: String, layout: String, bytes: ColumnBytes)

  private val VARIANT_METADATA_FIELD = "metadata"
  private val VARIANT_VALUE_FIELD = "value"
  private val TYPED_VALUE_FIELD = "typed_value"
  private val UNSHREDDED_LAYOUT = "UNSHREDDED"
  private val FINGERPRINT_LENGTH = 12
  private val FOOTER_READ_THREADS = 16
  private val FOOTER_READ_TIMEOUT_MINUTES = 30L
  private val INFERENCE_RUNTIME_CLASS = "org.apache.hudi.common.avro.VariantShreddingRuntime"
  private val PARTITION_METADATA_PREFIX = ".hoodie_partition_metadata"

  /** Hudi write option that turns VARIANT shredding on or off; on unless set to false. */
  val WRITE_SHREDDING_CONFIG: String = "hoodie.parquet.variant.write.shredding.enabled"

  /**
   * Hudi write option for inferring a shredding layout; on unless set to false. With inference off
   * and no declared layout, which the generator never declares, Hudi writes VARIANT unshredded.
   */
  val SHREDDING_INFERENCE_CONFIG: String = "hoodie.parquet.variant.shredding.schema.inference.enabled"

  /**
   * Hudi write option for schema on read. It gives the write an internal schema, which also turns
   * shredding layout inference off.
   */
  val SCHEMA_ON_READ_CONFIG: String = "hoodie.schema.on.read.enable"

  private val HUDI_METADATA_DIR = ".hoodie"

  /** Top-level directories where Delta and Iceberg keep table metadata rather than data files. */
  private val NON_HUDI_METADATA_DIRS = Set("_delta_log", "metadata")

  // Mirrors Hudi's FileNameParser: native log files are <fg-id>_<write-token>_<instant>_<version>.log.<format>
  // and inline log files are .<fg-id>_<instant>.log.<version>_<write-token>.
  private val NATIVE_LOG_FILE_PATTERN =
    "^([^._]+)_((\\d+)-(\\d+)-(\\d+))_([^_]+)_(\\d+)\\.(log|deletes|cdc)\\.parquet$".r
  private val INLINE_LOG_FILE_PATTERN = "^\\.([^._]+)_([^.]*)\\.log\\.(\\d+).*$".r

  /**
   * Inspects a table outside a loader run and prints the report as JSON.
   * Args: <table path> [Shredded|Unshredded]. Exits with 1 when the arm guard fails.
   */
  def main(args: Array[String]): Unit = {
    require(args.length == 1 || args.length == 2, "Usage: <table path> [Shredded|Unshredded]")
    val arm = args.lift(1).map(name =>
      Arms.values.find(_.toString.equalsIgnoreCase(name)).getOrElse {
        throw new IllegalArgumentException(s"Invalid arm: $name. Valid values: ${Arms.values.mkString(", ")}")
      })
    val report = inspect(args(0), new Configuration(), arm)
    println(RunReport.toJson(report))
    if (report.armGuard.exists(!_.passed)) {
      sys.exit(1)
    }
  }

  def classify(fileName: String): FileKind = fileName match {
    case name if name.startsWith(PARTITION_METADATA_PREFIX) => FileKinds.Other
    case NATIVE_LOG_FILE_PATTERN(_*) => FileKinds.NativeLogFile
    case INLINE_LOG_FILE_PATTERN(_*) => FileKinds.InlineLogFile
    case name if name.endsWith(".parquet") => FileKinds.BaseFile
    case _ => FileKinds.Other
  }

  /**
   * Whether a set of Hudi write options leaves VARIANT layout inference on, read the way Hudi reads
   * booleans: shredding and inference are on only when unset or exactly "true" (any case), and
   * schema on read, which turns inference off, is off unless exactly "true".
   */
  def shreddingEnabledByConfig(writeOptions: Map[String, String]): Boolean =
    Seq(WRITE_SHREDDING_CONFIG, SHREDDING_INFERENCE_CONFIG).forall(key =>
      writeOptions.get(key).forall(_.equalsIgnoreCase("true"))) &&
      !writeOptions.get(SCHEMA_ON_READ_CONFIG).exists(_.equalsIgnoreCase("true"))

  /** Whether `root` is a Hudi table, which keeps all its metadata under `.hoodie`. */
  def isHudiTable(root: Path, conf: Configuration): Boolean =
    root.getFileSystem(conf).exists(new Path(root, HUDI_METADATA_DIR))

  /**
   * Whether a path relative to a table's root is table metadata rather than a data file: `.hoodie`
   * anywhere, and for tables that are not Hudi tables, Delta's `_delta_log` or Iceberg's `metadata`
   * at the top level. A Hudi table keeps a top-level `metadata` directory, which can be a partition.
   */
  def isTableMetadataPath(relativePath: String, hudiTable: Boolean): Boolean = {
    val segments = relativePath.split('/').filter(_.nonEmpty)
    segments.contains(HUDI_METADATA_DIR) ||
    (!hudiTable && segments.headOption.exists(NON_HUDI_METADATA_DIRS.contains))
  }

  /**
   * Reads the footers of every data file under `tablePath`, skipping table metadata directories.
   *
   * @param shreddingEnabledByConfig  for each set of write options the run used, whether it left
   *                                  shredding on; empty when the options are not known
   */
  def inspect(
      tablePath: String,
      conf: Configuration,
      arm: Option[Arms.Arm],
      shreddingEnabledByConfig: Seq[Boolean] = Seq.empty): LayoutReport = {
    val files = listDataFiles(new Path(tablePath), conf)
    val byKind = files.groupBy(file => classify(file.getPath.getName))
    val footers = readFooters(
      byKind.getOrElse(FileKinds.BaseFile, Seq.empty) ++ byKind.getOrElse(FileKinds.NativeLogFile, Seq.empty),
      conf)
    val kindReports = FileKinds.values.toSeq.flatMap { kind =>
      byKind.get(kind).map { kindFiles =>
        val columns = kindFiles.flatMap(file => footers.getOrElse(file.getPath.toString, Seq.empty))
        FileKindReport(kind.toString, kindFiles.size, kindFiles.map(_.getLen).sum, summarize(columns))
      }
    }
    LayoutReport(
      tablePath,
      kindReports,
      arm.map(guard(_, kindReports, inferenceAvailable(), shreddingEnabledByConfig)))
  }

  /** Combines per-file column findings into per-column layout counts and byte totals. */
  private[lakeloader] def summarize(fileColumns: Seq[FileColumn]): Seq[ColumnReport] =
    fileColumns.groupBy(_.column).toSeq.sortBy(_._1).map { case (column, entries) =>
      val layouts = entries
        .groupBy(_.layout)
        .toSeq
        .map { case (layout, sameLayout) => LayoutCount(layout, fingerprint(layout), sameLayout.size) }
        .sortBy(layout => (-layout.fileCount, layout.layout))
      val bytes = entries.map(_.bytes).foldLeft(ColumnBytes.zero)(_ + _)
      val shreddedFiles = entries.count(_.layout != UNSHREDDED_LAYOUT)
      ColumnReport(column, layouts, shreddedFiles, bytes, bytes.shreddedFraction)
    }

  /**
   * The unshredded arm fails when any file carries `typed_value`, or when its write options leave
   * shredding on: data that inference declines to shred would otherwise pass for unshredded.
   * The shredded arm fails when its write options turn shredding off, or when Hudi cannot infer a
   * shredding layout on this classpath, since it then silently writes unshredded. A shredded arm
   * whose files all came out unshredded still passes: inference may decide that nothing is worth
   * shredding, which is a valid result to record rather than a broken run.
   * Both arms fail when no data file holds a VARIANT column, since there is nothing to compare.
   */
  private[lakeloader] def guard(
      arm: Arms.Arm,
      kindReports: Seq[FileKindReport],
      inferenceAvailable: Option[Boolean],
      shreddingEnabledByConfig: Seq[Boolean]): ArmGuard = {
    val columns = kindReports.flatMap(_.columns)
    val shreddedFiles = columns.map(_.shreddedFileCount).sum
    val failures = mutable.ListBuffer[String]()
    val notes = mutable.ListBuffer[String]()
    if (columns.isEmpty) {
      failures += "No data file holds a VARIANT column"
    }
    if (shreddingEnabledByConfig.isEmpty) {
      notes += s"Write options not checked: $WRITE_SHREDDING_CONFIG and $SHREDDING_INFERENCE_CONFIG unknown"
    }
    arm match {
      case Arms.Unshredded =>
        if (shreddedFiles > 0) {
          failures += s"$shreddedFiles file columns carry typed_value in the unshredded arm"
        }
        if (shreddingEnabledByConfig.contains(true)) {
          failures += s"The unshredded arm's write options leave shredding on; set $WRITE_SHREDDING_CONFIG=false"
        }
      case Arms.Shredded =>
        if (shreddingEnabledByConfig.contains(false)) {
          failures += s"The shredded arm's write options turn shredding layout inference off " +
            s"($WRITE_SHREDDING_CONFIG or $SHREDDING_INFERENCE_CONFIG is not true, or $SCHEMA_ON_READ_CONFIG is true)"
        }
        inferenceAvailable match {
          case Some(false) =>
            failures += "Hudi has no variant shredding inferrer on this classpath, so it wrote unshredded"
          case None =>
            failures += s"Cannot tell whether Hudi can infer shredding layouts: $INFERENCE_RUNTIME_CLASS is missing or unusable"
          case Some(true) =>
        }
        if (columns.nonEmpty && shreddedFiles == 0) {
          notes += "Inference was available but chose not to shred any file"
        }
      case other =>
        throw new UnsupportedOperationException(s"Arm $other is not supported")
    }
    ArmGuard(arm.toString, failures.isEmpty, inferenceAvailable, (failures ++ notes).toList)
  }

  /** Whether Hudi on this classpath can infer shredding layouts; None when Hudi predates the API. */
  def inferenceAvailable(): Option[Boolean] =
    try {
      val runtime = Class.forName(INFERENCE_RUNTIME_CLASS)
      val inferrer = runtime.getMethod("lookupInferrer").invoke(null)
      Some(inferrer.getClass.getMethod("isPresent").invoke(inferrer).asInstanceOf[Boolean])
    } catch {
      // Any failure to reach the API means it cannot be confirmed, which the guard treats as a failure.
      case _: ReflectiveOperationException | _: LinkageError => None
    }

  private def listDataFiles(root: Path, conf: Configuration): Seq[FileStatus] = {
    val fs = root.getFileSystem(conf)
    val hudiTable = isHudiTable(root, conf)
    val files = mutable.ListBuffer[FileStatus]()
    val iterator = fs.listFiles(root, true)
    while (iterator.hasNext) {
      val file = iterator.next()
      val relative = root.toUri.relativize(file.getPath.toUri).getPath
      if (!isTableMetadataPath(relative, hudiTable)) {
        files += file
      }
    }
    files.toList
  }

  private def readFooters(files: Seq[FileStatus], conf: Configuration): Map[String, Seq[FileColumn]] = {
    val pool = Executors.newFixedThreadPool(FOOTER_READ_THREADS)
    try {
      val futures = files.map { file =>
        file.getPath.toString -> pool.submit(new Callable[Seq[FileColumn]] {
          override def call(): Seq[FileColumn] = readFooter(file.getPath, conf)
        })
      }
      futures.map { case (path, future) => path -> future.get(FOOTER_READ_TIMEOUT_MINUTES, TimeUnit.MINUTES) }.toMap
    } finally {
      pool.shutdownNow()
    }
  }

  private[lakeloader] def readFooter(path: Path, conf: Configuration): Seq[FileColumn] = {
    val reader = ParquetFileReader.open(HadoopInputFile.fromPath(path, conf))
    try {
      val footer = reader.getFooter
      val chunkBytes = footer.getBlocks.asScala
        .flatMap(_.getColumns.asScala)
        .groupBy(chunk => chunk.getPath.toArray.toSeq)
        .map { case (columnPath, chunks) => columnPath -> chunks.map(_.getTotalSize).sum }
      footer.getFileMetaData.getSchema.getFields.asScala.toSeq.collect {
        case field if !field.isPrimitive && isVariant(field.asGroupType()) =>
          val group = field.asGroupType()
          val layout =
            if (group.containsField(TYPED_VALUE_FIELD)) compact(group.getType(TYPED_VALUE_FIELD))
            else UNSHREDDED_LAYOUT
          FileColumn(field.getName, layout, columnBytes(field.getName, chunkBytes))
      }
    } finally {
      reader.close()
    }
  }

  /** Splits a VARIANT column's chunk bytes by the role of each leaf column. */
  private[lakeloader] def columnBytes(column: String, chunkBytes: Map[Seq[String], Long]): ColumnBytes =
    chunkBytes.foldLeft(ColumnBytes.zero) { case (total, (columnPath, bytes)) =>
      if (columnPath.headOption.contains(column) && columnPath.size >= 2) {
        val leaf = columnPath.last
        val underTypedValue = columnPath.init.contains(TYPED_VALUE_FIELD)
        total + (leaf match {
          case TYPED_VALUE_FIELD => ColumnBytes(bytes, 0, 0, 0)
          case VARIANT_VALUE_FIELD if underTypedValue => ColumnBytes(0, 0, bytes, 0)
          case VARIANT_VALUE_FIELD => ColumnBytes(0, bytes, 0, 0)
          case VARIANT_METADATA_FIELD if columnPath.size == 2 => ColumnBytes(0, 0, 0, bytes)
          // Leaves inside a typed_value group, such as array elements, are typed data too.
          case _ if underTypedValue => ColumnBytes(bytes, 0, 0, 0)
          case _ => ColumnBytes.zero
        })
      } else {
        total
      }
    }

  /**
   * A VARIANT column is a group with a binary `metadata` field and either a binary `value` field or
   * a `typed_value` field: the shredding spec lets a fully shredded column drop `value`.
   */
  private def isVariant(group: GroupType): Boolean =
    group.containsField(VARIANT_METADATA_FIELD) && group.getType(VARIANT_METADATA_FIELD).isPrimitive &&
      ((group.containsField(VARIANT_VALUE_FIELD) && group.getType(VARIANT_VALUE_FIELD).isPrimitive) ||
        group.containsField(TYPED_VALUE_FIELD))

  private def compact(typedValue: Type): String = typedValue.toString.replaceAll("\\s+", " ").trim

  private[lakeloader] def fingerprint(layout: String): String =
    MessageDigest
      .getInstance("SHA-256")
      .digest(layout.getBytes("UTF-8"))
      .map("%02x".format(_))
      .mkString
      .take(FINGERPRINT_LENGTH)
}
