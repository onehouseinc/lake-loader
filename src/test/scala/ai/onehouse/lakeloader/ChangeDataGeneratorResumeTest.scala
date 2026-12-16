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

import ai.onehouse.lakeloader.ChangeDataGenerator.expandRoundsDistribution
import org.apache.spark.sql.SparkSession
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.Files

/** Resuming generation with a later start round, as later rounds of a dataset are generated. */
class ChangeDataGeneratorResumeTest extends AnyFunSuite with BeforeAndAfterAll {

  private lazy val spark: SparkSession = SparkSession
    .builder()
    .master("local[2]")
    .appName("ChangeDataGeneratorResumeTest")
    .config("spark.ui.enabled", "false")
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()

  override def afterAll(): Unit = spark.stop()

  test("per-round counts cover rounds by their absolute number") {
    assert(expandRoundsDistribution(List(100L, 10L), 4) === List(100L, 10L, 10L, 10L))
    assert(expandRoundsDistribution(List(100L, 10L, 20L), 2) === List(100L, 10L))
  }

  test("generation resumes at a later start round and updates keys of earlier rounds") {
    val path = Files.createTempDirectory("generator-resume").toString
    val counts = List(1000L, 400L, 400L)
    new ChangeDataGenerator(spark, numRounds = 1)
      .generateWorkload(path, roundsDistribution = counts, totalPartitions = 2, numPartitionsToUpdate = 2)
    new ChangeDataGenerator(spark, numRounds = 2).generateWorkload(
      path,
      roundsDistribution = counts,
      totalPartitions = 2,
      numPartitionsToUpdate = 2,
      startRound = 1)

    val round0Keys = spark.read.parquet(s"$path/0").select("key")
    (1 to 2).foreach { round =>
      val rows = spark.read.parquet(s"$path/$round")
      assert(rows.count() >= 400, s"round $round is short")
      assert(rows.join(round0Keys, "key").count() > 0, s"round $round updates no round-0 key")
    }
  }
}
