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

package ai.onehouse.lakeloader.utils

import ai.onehouse.lakeloader.configs.{KeyTypes, VariantSpec}
import ai.onehouse.lakeloader.configs.KeyTypes.KeyType
import ai.onehouse.lakeloader.utils.MathUtils.sampleFromCDF
import org.apache.spark.sql.{Row, VariantUtil}
import org.apache.spark.sql.types._

import java.sql.{Date, Timestamp}
import java.time.LocalDate
import java.util.UUID
import scala.util.Random
import scala.util.hashing.MurmurHash3

object ComplexDataGenerator extends Serializable {

  private val NULL_PROBABILITY = 0.2

  /**
   * Generate a Row for the given schema, with special handling for the standard
   * key/partition/round/ts fields, and type-based generation for all other fields.
   * Top-level VARIANT fields get a payload shaped by `variantSpec`; `recordSize` is split across
   * the other fields only, so adding VARIANT columns does not shrink the regular ones.
   */
  def generateRow(
      schema: StructType,
      round: Int,
      partitionPaths: List[String],
      partitionDistributionCDF: List[Double],
      keyType: KeyType,
      recordSize: Int,
      random: Random,
      variantSpec: VariantSpec = VariantSpec.disabled): Row = {
    val ts = System.currentTimeMillis()
    val key = keyType match {
      case KeyTypes.TemporallyOrdered =>
        s"${ts}-${UUID.randomUUID()}-${"%03d".format(round)}"
      case KeyTypes.Random =>
        s"${UUID.randomUUID()}-${"%03d".format(round)}"
      case _ => throw new UnsupportedOperationException(s"$keyType not supported")
    }
    val partition = partitionPaths(sampleFromCDF(partitionDistributionCDF, random.nextDouble()))
    val regularFieldCount = schema.fields.count(field => !isVariant(field.dataType))
    val sizeFactor = Math.max(recordSize / Math.max(regularFieldCount, 1), 1)

    val values = schema.fields.map { field =>
      field.name match {
        case "key" => key
        case "partition" => partition
        case "round" => round
        case "ts" => ts
        case _ if isVariant(field.dataType) =>
          VariantUtil.makeVariant(
            VariantJsonGenerator.generateJson(variantSpec, variantRandom(key, field.name)))
        case _ => generateValue(field.dataType, field.nullable, sizeFactor, random)
      }
    }
    Row.fromSeq(values)
  }

  /**
   * Randomness for one VARIANT value, seeded from the record key and column. The shared `random`
   * passed to [[generateRow]] restarts from the same state in every task, so using it would repeat
   * the same payloads in every task and round.
   */
  private def variantRandom(key: String, columnName: String): Random = {
    val high = MurmurHash3.stringHash(key, MurmurHash3.stringHash(columnName)).toLong
    val low = MurmurHash3.stringHash(columnName, MurmurHash3.stringHash(key)).toLong
    new Random((high << 32) | (low & 0xFFFFFFFFL))
  }

  /** Matches VARIANT by type name, so this file still compiles against Spark 3.5. */
  def isVariant(dataType: DataType): Boolean =
    dataType.typeName == VariantJsonGenerator.VARIANT_TYPE_NAME

  /**
   * Recursively generate a random value for the given Spark DataType.
   */
  def generateValue(dataType: DataType, nullable: Boolean, sizeFactor: Int, random: Random): Any = {
    if (nullable && random.nextDouble() < NULL_PROBABILITY) return null

    dataType match {
      case StringType =>
        StringUtils.generateRandomString(Math.max(sizeFactor + random.nextInt(Math.max(sizeFactor, 1)), 1))

      case IntegerType =>
        random.nextInt()

      case LongType =>
        random.nextLong()

      case FloatType =>
        random.nextFloat()

      case DoubleType =>
        random.nextDouble()

      case BooleanType =>
        random.nextBoolean()

      case BinaryType =>
        val bytes = new Array[Byte](Math.max(sizeFactor, 1))
        random.nextBytes(bytes)
        bytes

      case dt: DecimalType =>
        val scale = dt.scale
        val unscaledMax = BigInt(10).pow(dt.precision) - 1
        val bits = (unscaledMax.bitLength + 1).min(63)
        val unscaled = (BigInt(bits, random) % (unscaledMax + 1)).abs
        new java.math.BigDecimal(unscaled.bigInteger, scale)

      case DateType =>
        Date.valueOf(LocalDate.now().minusDays(random.nextInt(365).toLong))

      case TimestampType =>
        new Timestamp(System.currentTimeMillis() - (random.nextInt(365 * 24 * 3600).toLong * 1000L))

      case st: StructType =>
        val childSizeFactor = Math.max(sizeFactor / Math.max(st.fields.length, 1), 1)
        Row.fromSeq(st.fields.map(f => generateValue(f.dataType, f.nullable, childSizeFactor, random)))

      case ArrayType(elementType, containsNull) =>
        val size = 1 + random.nextInt(4)
        val childSizeFactor = Math.max(sizeFactor / 4, 1)
        (0 until size).map(_ => generateValue(elementType, containsNull, childSizeFactor, random)).toArray

      case MapType(keyType, valueType, valueContainsNull) =>
        val size = 1 + random.nextInt(3)
        val childSizeFactor = Math.max(sizeFactor / 4, 1)
        (0 until size).map { _ =>
          val k = keyType match {
            case StringType => StringUtils.generateRandomString(8)
            case _ => generateValue(keyType, nullable = false, childSizeFactor, random)
          }
          k -> generateValue(valueType, valueContainsNull, childSizeFactor, random)
        }.toMap

      case NullType =>
        null

      case other =>
        throw new UnsupportedOperationException(s"Unsupported data type for generation: $other")
    }
  }
}
