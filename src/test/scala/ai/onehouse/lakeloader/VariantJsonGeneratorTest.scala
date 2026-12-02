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

import ai.onehouse.lakeloader.configs.{DatagenConfig, VariantShapes, VariantSpec}
import ai.onehouse.lakeloader.parser.ChangeDataGeneratorParser
import ai.onehouse.lakeloader.utils.VariantJsonGenerator
import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import com.fasterxml.jackson.databind.node.JsonNodeType
import org.scalatest.funsuite.AnyFunSuite

import scala.collection.JavaConverters._
import scala.util.Random

class VariantJsonGeneratorTest extends AnyFunSuite {

  private val mapper = new ObjectMapper()

  private def generate(spec: VariantSpec, count: Int, seed: Long = 42L): Seq[JsonNode] = {
    val random = new Random(seed)
    (0 until count).map(_ => mapper.readTree(VariantJsonGenerator.generateJson(spec, random)))
  }

  private def keyTypes(node: JsonNode): Map[String, JsonNodeType] =
    node.fields().asScala.map(e => e.getKey -> e.getValue.getNodeType).toMap

  private def stringBytes(node: JsonNode): Int = node.getNodeType match {
    case JsonNodeType.STRING => node.asText().length
    case JsonNodeType.ARRAY | JsonNodeType.OBJECT => node.elements().asScala.map(stringBytes).sum
    case _ => 0
  }

  test("stable shape keeps the same keys and value types in every record") {
    val records = generate(VariantSpec(numColumns = 1, numKeys = 8), count = 50)
    val expected = Map(
      "k0" -> JsonNodeType.STRING,
      "k1" -> JsonNodeType.NUMBER,
      "k2" -> JsonNodeType.NUMBER,
      "k3" -> JsonNodeType.BOOLEAN,
      "k4" -> JsonNodeType.ARRAY,
      "k5" -> JsonNodeType.STRING,
      "k6" -> JsonNodeType.NUMBER,
      "k7" -> JsonNodeType.NUMBER)
    records.foreach(record => assert(keyTypes(record) === expected))
    assert(records.map(_.get("k0").asText()).distinct.size === records.size)
  }

  test("a seed fixes the whole payload, and decimals keep a fixed scale") {
    val spec = VariantSpec(numColumns = 1, numKeys = 8, nestingDepth = 2)
    assert(
      VariantJsonGenerator.generateJson(spec, new Random(7L)) ===
        VariantJsonGenerator.generateJson(spec, new Random(7L)))
    assert(
      VariantJsonGenerator.generateJson(spec, new Random(7L)) !==
        VariantJsonGenerator.generateJson(spec, new Random(8L)))
    // k2's own type is a decimal; its JSON text must not drift into exponent form or a new scale.
    val random = new Random(42L)
    val decimalText = """"k2":([^,}]+)""".r
    (0 until 200).foreach { _ =>
      val json = VariantJsonGenerator.generateJson(spec, random)
      decimalText.findAllMatchIn(json).map(_.group(1)).foreach { decimal =>
        // Exactly 9 digits, so Spark parses every value into the same VARIANT decimal type.
        assert(decimal.matches("[1-9]\\d{2}\\.\\d{6}"), decimal)
      }
    }
  }

  test("payload size is spent on string and array leaves") {
    Seq(1024, 10240).foreach { payloadSize =>
      val records = generate(VariantSpec(numColumns = 1, payloadSize = payloadSize), count = 20)
      records.foreach { record =>
        val bytes = stringBytes(record)
        assert(bytes >= payloadSize * 0.95 && bytes <= payloadSize, s"$bytes for $payloadSize")
      }
    }
  }

  test("nesting depth puts an object under the last key of each level") {
    val record =
      generate(VariantSpec(numColumns = 1, numKeys = 4, nestingDepth = 3), count = 1).head
    val level2 = record.get("k3")
    val level3 = level2.get("k3")
    assert(level2.getNodeType === JsonNodeType.OBJECT)
    assert(level3.getNodeType === JsonNodeType.OBJECT)
    assert(level3.get("k3").getNodeType === JsonNodeType.BOOLEAN)
  }

  test("heterogeneous shape keeps the keys but mixes the value types") {
    val records = generate(
      VariantSpec(numColumns = 1, numKeys = 8, shape = VariantShapes.Heterogeneous),
      count = 400)
    records.foreach(record =>
      assert(record.fieldNames().asScala.toSet === (0 until 8).map(i => s"k$i").toSet))
    // k3's own type is boolean; about half the records should keep it.
    val keptOwnType = records.count(_.get("k3").getNodeType == JsonNodeType.BOOLEAN)
    assert(keptOwnType > 140 && keptOwnType < 260, s"$keptOwnType of 400 kept the boolean type")
    assert(records.map(_.get("k3").getNodeType).distinct.size > 2)
  }

  test("type consistency sets the share of heterogeneous values that keep their key's type") {
    // k3's own type is boolean; count how many records keep it at each consistency level.
    def keptBoolean(consistency: Double): Int =
      generate(
        VariantSpec(
          numColumns = 1,
          numKeys = 8,
          shape = VariantShapes.Heterogeneous,
          typeConsistency = consistency),
        count = 1000).count(_.get("k3").getNodeType == JsonNodeType.BOOLEAN)
    assert(keptBoolean(1.0) === 1000)
    assert(keptBoolean(0.0) === 0)
    val mostlyKept = keptBoolean(0.9)
    assert(mostlyKept > 860 && mostlyKept < 940, s"$mostlyKept of 1000 kept the boolean type at 0.9")
  }

  test("wide sparse shape samples a few keys per record from a large universe") {
    val records = generate(
      VariantSpec(
        numColumns = 1,
        numKeys = 500,
        shape = VariantShapes.WideSparse,
        keysPerRecord = 10),
      count = 100)
    records.foreach { record =>
      val keys = record.fieldNames().asScala.toSeq
      assert(keys.size === 10)
      keys.foreach(key => assert(key.stripPrefix("k").toInt < 500))
    }
    assert(records.flatMap(_.fieldNames().asScala).distinct.size > 300)
    // A key keeps one value type in every record that carries it.
    val typesPerKey = records.flatMap(keyTypes).groupBy(_._1).mapValues(_.map(_._2).toSet)
    typesPerKey.foreach { case (key, types) => assert(types.size === 1, s"$key has types $types") }
  }

  test("variant column names follow the regular columns") {
    assert(
      VariantJsonGenerator.variantColumnNames(10, 2) === Seq("variantField10", "variantField11"))
  }

  test("parser builds the variant spec from its flags in any order") {
    val config = ChangeDataGeneratorParser.parser
      .parse(
        Seq(
          "-p",
          "/tmp/out",
          "--variant-shape",
          "widesparse",
          "--variant-keys-per-record",
          "20",
          "--variant-num-keys",
          "1000",
          "--num-variant-columns",
          "2",
          "--variant-payload-size",
          "10240",
          "--variant-type-consistency",
          "0.8"),
        DatagenConfig())
      .get
    assert(
      config.variantSpec === VariantSpec(
        numColumns = 2,
        payloadSize = 10240,
        numKeys = 1000,
        nestingDepth = 1,
        shape = VariantShapes.WideSparse,
        keysPerRecord = 20,
        typeConsistency = 0.8))
  }

  test("variant flags are not validated while no variant columns are requested") {
    val config = ChangeDataGeneratorParser.parser
      .parse(Seq("-p", "/tmp/out", "--variant-shape", "WideSparse"), DatagenConfig())
    assert(config.map(_.variantSpec.isEnabled) === Some(false))
  }

  test("WideSparse gets a 200-key universe when --variant-num-keys is not given") {
    val config = ChangeDataGeneratorParser.parser
      .parse(Seq("-p", "/tmp/out", "--num-variant-columns", "1", "--variant-shape", "WideSparse"), DatagenConfig())
      .get
    assert(config.variantSpec.numKeys === 200)
    assert(config.variantSpec.keysPerRecord === 10)
    val stable = ChangeDataGeneratorParser.parser
      .parse(Seq("-p", "/tmp/out", "--num-variant-columns", "1"), DatagenConfig())
      .get
    assert(stable.variantSpec.numKeys === 8)
  }

  test("parser rejects an invalid variant spec") {
    Seq(
      Seq(
        "--num-variant-columns",
        "1",
        "--variant-shape",
        "WideSparse",
        "--variant-num-keys",
        "5",
        "--variant-keys-per-record",
        "6"),
      Seq(
        "--num-variant-columns",
        "1",
        "--variant-shape",
        "WideSparse",
        "--variant-nesting-depth",
        "2",
        "--variant-num-keys",
        "50"),
      Seq("--num-variant-columns", "1", "--variant-payload-size", "16777217"),
      Seq("--num-variant-columns", "1", "--variant-type-consistency", "1.5"),
      Seq("--num-variant-columns", "1", "--variant-type-consistency", "-0.1"),
      Seq("--variant-shape", "Unknown"),
      Seq("--num-variant-columns", "-1")).foreach { flags =>
      assert(
        ChangeDataGeneratorParser.parser
          .parse(Seq("-p", "/tmp/out") ++ flags, DatagenConfig())
          .isEmpty)
    }
  }
}
