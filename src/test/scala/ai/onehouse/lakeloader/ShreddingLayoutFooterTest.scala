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

import ai.onehouse.lakeloader.layout.ShreddingLayoutInspector
import ai.onehouse.lakeloader.layout.ShreddingLayoutInspector.{Arms, FileKinds}
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.parquet.example.data.Group
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.io.api.Binary
import org.apache.parquet.schema.{MessageType, MessageTypeParser}
import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.Files

/** Runs the inspector over real parquet files laid out like a Hudi table. */
class ShreddingLayoutFooterTest extends AnyFunSuite {

  private val conf = new Configuration()

  private val unshreddedSchema = MessageTypeParser.parseMessageType(
    """message spark_schema {
      |  required binary key (STRING);
      |  optional group v { required binary metadata; required binary value; }
      |}""".stripMargin)

  private val shreddedSchema = MessageTypeParser.parseMessageType(
    """message spark_schema {
      |  required binary key (STRING);
      |  optional group v {
      |    required binary metadata;
      |    optional binary value;
      |    optional group typed_value {
      |      required group k0 { optional binary value; optional binary typed_value (STRING); }
      |    }
      |  }
      |}""".stripMargin)

  // The shredding spec lets a fully shredded column drop its top-level value field.
  private val shreddedWithoutValueSchema = MessageTypeParser.parseMessageType(
    """message spark_schema {
      |  required binary key (STRING);
      |  optional group v {
      |    required binary metadata;
      |    optional group typed_value {
      |      required group k0 { optional binary value; optional binary typed_value (STRING); }
      |    }
      |  }
      |}""".stripMargin)

  private def write(path: Path, schema: MessageType)(fill: Group => Unit): Unit = {
    val writer = ExampleParquetWriter.builder(path).withType(schema).withConf(conf).build()
    try {
      val factory = new SimpleGroupFactory(schema)
      (0 until 50).foreach { i =>
        val row = factory.newGroup().append("key", s"key-$i")
        fill(row.addGroup("v").append("metadata", Binary.fromString("m")))
        writer.write(row)
      }
    } finally {
      writer.close()
    }
  }

  private def writeTable(root: Path): Unit = {
    val partition = new Path(root, "2026-11-30")
    write(new Path(partition, "fg1-0_1-2-3_20261130101010101.parquet"), shreddedSchema) { v =>
      v.addGroup("typed_value").addGroup("k0").append("typed_value", "x" * 40)
    }
    write(new Path(partition, "fg2-0_1-2-3_20261130101010101.parquet"), shreddedWithoutValueSchema) { v =>
      v.addGroup("typed_value").addGroup("k0").append("typed_value", "y" * 40)
    }
    write(new Path(partition, "fg1-0_1-2-3_20261130101010102_1.log.parquet"), unshreddedSchema) { v =>
      v.append("value", Binary.fromString("z" * 40))
    }
    // Neither of these is a data file of the table.
    write(new Path(root, ".hoodie/metadata/files/fg9-0_1-2-3_20261130101010101.parquet"), shreddedSchema) { v =>
      v.addGroup("typed_value").addGroup("k0").append("typed_value", "skip")
    }
    Files.write(new java.io.File(partition.toUri.getPath, ".hoodie_partition_metadata").toPath, "#".getBytes)
  }

  test("reports layouts and bytes per kind of file from real footers") {
    val root = new Path(Files.createTempDirectory("layout-footers").toUri)
    writeTable(root)

    val report = ShreddingLayoutInspector.inspect(root.toString, conf, arm = None)
    val byKind = report.fileKinds.map(kind => kind.fileKind -> kind).toMap
    assert(byKind.keySet === Set(FileKinds.BaseFile.toString, FileKinds.NativeLogFile.toString, FileKinds.Other.toString))
    assert(report.armGuard.isEmpty)

    val baseColumn = byKind(FileKinds.BaseFile.toString).columns.loneElement
    assert(byKind(FileKinds.BaseFile.toString).fileCount === 2)
    assert(baseColumn.column === "v")
    assert(baseColumn.shreddedFileCount === 2)
    // Both base files shred k0 to a string; one of them also keeps a top-level value field.
    assert(baseColumn.layouts.map(_.fileCount).sum === 2)
    assert(baseColumn.layouts.forall(_.layout.contains("required group k0")))
    assert(baseColumn.bytes.typedBytes > 0)
    assert(baseColumn.bytes.metadataBytes > 0)
    assert(baseColumn.shreddedFraction > 0.5)

    val logColumn = byKind(FileKinds.NativeLogFile.toString).columns.loneElement
    assert(byKind(FileKinds.NativeLogFile.toString).fileCount === 1)
    assert(logColumn.layouts.map(layout => (layout.layout, layout.fileCount)) === Seq(("UNSHREDDED", 1)))
    assert(logColumn.bytes.typedBytes === 0)
    assert(logColumn.bytes.residualValueBytes > 0)
    assert(logColumn.shreddedFraction === 0.0)
  }

  test("the unshredded guard fails on typed columns found in real footers") {
    val root = new Path(Files.createTempDirectory("layout-guard").toUri)
    writeTable(root)

    val guard = ShreddingLayoutInspector
      .inspect(root.toString, conf, Some(Arms.Unshredded), shreddingEnabledByConfig = Seq(false))
      .armGuard
      .get
    assert(!guard.passed)
    assert(guard.messages === Seq("2 file columns carry typed_value in the unshredded arm"))
  }

  private implicit class LoneElement[T](values: Seq[T]) {
    def loneElement: T = {
      assert(values.size === 1, s"expected one element, got $values")
      values.head
    }
  }
}
