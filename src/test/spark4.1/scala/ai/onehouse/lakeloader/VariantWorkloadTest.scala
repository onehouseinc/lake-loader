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

import ai.onehouse.lakeloader.configs.{UpdatePatterns, VariantShapes, VariantSpec}
import org.apache.hadoop.fs.Path
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.util.HadoopInputFile
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.{col, max, to_json}
import org.apache.spark.sql.types.VariantType
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import java.io.File
import java.nio.file.Files
import scala.jdk.CollectionConverters._

/** Generates VARIANT workloads on a local Spark 4.1 session and checks the staged rounds. */
class VariantWorkloadTest extends AnyFunSuite with BeforeAndAfterAll {

  private lazy val spark: SparkSession = SparkSession
    .builder()
    .master("local[2]")
    .appName("VariantWorkloadTest")
    .config("spark.ui.enabled", "false")
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()

  override def afterAll(): Unit = spark.stop()

  private val variantSpec =
    VariantSpec(numColumns = 2, payloadSize = 256, numKeys = 8, shape = VariantShapes.Heterogeneous)
  private val variantColumns = Seq("variantField10", "variantField11")

  private def generate(
      path: String,
      pattern: UpdatePatterns.UpdatePatterns,
      spec: VariantSpec = variantSpec): Unit =
    new ChangeDataGenerator(spark, numRounds = 3).generateWorkload(
      path,
      roundsDistribution = List(2000L, 1000L, 1000L),
      numColumns = 10,
      totalPartitions = 2,
      numPartitionsToUpdate = 2,
      updatePatterns = pattern,
      variantSpec = spec)

  /** Top-level field names of each VARIANT column in every parquet file under `dir`. */
  private def variantFields(dir: String): Seq[(String, Set[String])] =
    new File(dir).listFiles().filter(_.getName.endsWith(".parquet")).toSeq.flatMap { file =>
      val reader = ParquetFileReader.open(
        HadoopInputFile.fromPath(new Path(file.toURI), spark.sparkContext.hadoopConfiguration))
      try {
        val schema = reader.getFooter.getFileMetaData.getSchema
        variantColumns.map { name =>
          val group = schema.getType(schema.getFieldIndex(name)).asGroupType()
          s"${file.getName}:$name" -> group.getFields.asScala.map(_.getName).toSet
        }
      } finally {
        reader.close()
      }
    }

  Seq(UpdatePatterns.Uniform, UpdatePatterns.Zipf).foreach { pattern =>
    test(s"$pattern updates get new VARIANT payloads, in the same columns as inserts") {
      val path = Files.createTempDirectory(s"variant-workload-$pattern").toString
      generate(path, pattern)

      val rounds = (0 until 3).map(round => spark.read.parquet(s"$path/$round"))
      rounds.foreach { round =>
        assert(round.columns.takeRight(2).toSeq === variantColumns)
        variantColumns.foreach(name => assert(round.schema(name).dataType === VariantType))
      }

      // Every key's payloads as last written before a round, against what that round wrote.
      (1 until 3).foreach { round =>
        val previous = rounds
          .take(round)
          .reduce(_ union _)
          .groupBy("key")
          .agg(max("round").as("round"))
          .join(rounds.take(round).reduce(_ union _), Seq("key", "round"))
          .select(col("key") +: variantColumns.map(c => to_json(col(c)).as(s"old_$c")): _*)
        val updates = rounds(round)
          .select(col("key") +: variantColumns.map(c => to_json(col(c)).as(s"new_$c")): _*)
          .join(previous, "key")
        assert(updates.count() > 0, s"round $round has no updates")
        variantColumns.foreach { c =>
          assert(
            updates.filter(col(s"new_$c") === col(s"old_$c")).count() === 0,
            s"round $round kept an old $c payload for an updated key")
        }
      }
    }
  }

  test("a drift dataset gives later rounds, and their updates, a larger key set") {
    val path = Files.createTempDirectory("variant-workload-drift").toString
    val counts = List(2000L, 1000L, 1000L)
    val round0 = variantSpec.copy(shape = VariantShapes.Stable, numKeys = 8)
    new ChangeDataGenerator(spark, numRounds = 1).generateWorkload(
      path,
      roundsDistribution = counts,
      numColumns = 10,
      totalPartitions = 2,
      numPartitionsToUpdate = 2,
      variantSpec = round0)
    new ChangeDataGenerator(spark, numRounds = 2).generateWorkload(
      path,
      roundsDistribution = counts,
      numColumns = 10,
      totalPartitions = 2,
      numPartitionsToUpdate = 2,
      startRound = 1,
      variantSpec = round0.copy(numKeys = 16))

    def keyCounts(round: Int): Set[Int] =
      spark.read
        .parquet(s"$path/$round")
        .select(to_json(col("variantField10")).as("json"))
        .collect()
        .map(row => "\"k\\d+\":".r.findAllIn(row.getString(0)).size)
        .toSet
    assert(keyCounts(0) === Set(8))
    assert(keyCounts(1) === Set(16))
    assert(keyCounts(2) === Set(16))
  }

  test("staged rounds are written unshredded, and the session setting is restored") {
    // Stable payloads are the ones Spark's own writer would shred if it were allowed to.
    val stable = variantSpec.copy(shape = VariantShapes.Stable)
    val path = Files.createTempDirectory("variant-workload-unshredded").toString
    val shreddingConf = ChangeDataGenerator.SPARK_VARIANT_WRITE_SHREDDING_CONF
    spark.conf.set(shreddingConf, "true")
    generate(path, UpdatePatterns.Uniform, stable)
    assert(spark.conf.get(shreddingConf) === "true")

    (0 until 3).foreach { round =>
      val fields = variantFields(s"$path/$round")
      assert(fields.nonEmpty)
      fields.foreach { case (column, names) =>
        assert(names === Set("metadata", "value"), s"round $round $column is shredded: $names")
      }
    }

    // Control: the same rows written with Spark's shredding on do get typed columns, so the
    // checks above can fail.
    val shreddedPath = Files.createTempDirectory("variant-workload-shredded").toString
    spark.read.parquet(s"$path/0").write.mode("overwrite").parquet(shreddedPath)
    assert(variantFields(shreddedPath).forall(_._2.contains("typed_value")))
  }
}
