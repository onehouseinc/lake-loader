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

import ai.onehouse.lakeloader.configs.{VariantShapes, VariantSpec}

import scala.collection.mutable
import scala.util.Random

/**
 * Generates the JSON payloads backing VARIANT columns, in the shape a [[VariantSpec]] asks for.
 *
 * Keys are named `k<i>`. A key's own value type is fixed by its index and rotates through string,
 * long, decimal, boolean and array of strings.
 * Decimals are written with a fixed scale, so they parse into the same VARIANT decimal type in
 * every record. All randomness comes from the given `Random`, so a seed fixes the whole payload. The payload size budget is split evenly across the
 * string leaves, array leaves and nested objects of each level, so the other leaf types add a few
 * bytes on top of it. When nesting budget is left, the last key of a level holds a nested object.
 */
object VariantJsonGenerator extends Serializable {

  /** Column name prefix used for generated VARIANT columns. */
  val VARIANT_FIELD_PREFIX: String = "variantField"

  /** Spark's `DataType.typeName` for VARIANT, usable without a compile-time Spark 4 dependency. */
  val VARIANT_TYPE_NAME: String = "variant"

  private val ARRAY_LENGTH = 3

  /**
   * Decimal leaves have exactly 9 digits, 6 of them after the point. Spark stores a JSON decimal as
   * the narrowest VARIANT decimal that fits, so a fixed digit count, not only a fixed scale, keeps
   * every value in the same type (DECIMAL4, which holds up to 9 digits).
   */
  private val DECIMAL_SCALE = 6
  private val DECIMAL_MIN_UNSCALED = 100000000
  private val DECIMAL_UNSCALED_RANGE = 900000000

  private object LeafType extends Enumeration {
    val StringLeaf, LongLeaf, DecimalLeaf, BooleanLeaf, ArrayLeaf = Value
  }

  def generateJson(spec: VariantSpec, random: Random): String = spec.shape match {
    case VariantShapes.Stable =>
      generateObject(0 until spec.numKeys, spec.nestingDepth, spec.payloadSize, random, ownType)
    case VariantShapes.Heterogeneous =>
      generateObject(
        0 until spec.numKeys,
        spec.nestingDepth,
        spec.payloadSize,
        random,
        keyIndex => mixedType(keyIndex, spec.typeConsistency, random))
    case VariantShapes.WideSparse =>
      generateObject(
        sampleKeys(spec.numKeys, spec.keysPerRecord, random),
        remainingDepth = 1,
        spec.payloadSize,
        random,
        ownType)
    case other =>
      throw new UnsupportedOperationException(s"Variant shape $other is not supported")
  }

  /** Names of the VARIANT columns appended after the `numColumns` regular columns. */
  def variantColumnNames(numColumns: Int, numVariantColumns: Int): Seq[String] =
    (0 until numVariantColumns).map(i => s"$VARIANT_FIELD_PREFIX${numColumns + i}")

  private def generateObject(
      keyIndexes: Seq[Int],
      remainingDepth: Int,
      sizeBudget: Int,
      random: Random,
      leafTypeOf: Int => LeafType.Value): String = {
    val nestedKey = if (remainingDepth > 1) keyIndexes.lastOption else None
    val leafTypes = keyIndexes.filterNot(nestedKey.contains).map(i => i -> leafTypeOf(i)).toMap
    val sizedSlots = leafTypes.values.count(isSized) + nestedKey.size
    val perSlotSize = Math.max(sizeBudget / Math.max(sizedSlots, 1), 1)
    val entries = keyIndexes.map { keyIndex =>
      val value =
        if (nestedKey.contains(keyIndex)) {
          generateObject(keyIndexes, remainingDepth - 1, perSlotSize, random, leafTypeOf)
        } else {
          generateLeaf(leafTypes(keyIndex), perSlotSize, random)
        }
      s""""k$keyIndex":$value"""
    }
    entries.mkString("{", ",", "}")
  }

  private def ownType(keyIndex: Int): LeafType.Value = LeafType(keyIndex % LeafType.maxId)

  private def mixedType(keyIndex: Int, typeConsistency: Double, random: Random): LeafType.Value = {
    val own = ownType(keyIndex)
    if (random.nextDouble() < typeConsistency) {
      own
    } else {
      // Pick uniformly among the other types by skipping over the key's own type.
      val offset = 1 + random.nextInt(LeafType.maxId - 1)
      LeafType((own.id + offset) % LeafType.maxId)
    }
  }

  private def isSized(leafType: LeafType.Value): Boolean =
    leafType == LeafType.StringLeaf || leafType == LeafType.ArrayLeaf

  private def generateLeaf(leafType: LeafType.Value, size: Int, random: Random): String =
    leafType match {
      case LeafType.StringLeaf => quote(StringUtils.generateRandomString(size, random))
      case LeafType.LongLeaf => random.nextLong().toString
      case LeafType.DecimalLeaf =>
        BigDecimal(BigInt(DECIMAL_MIN_UNSCALED + random.nextInt(DECIMAL_UNSCALED_RANGE)), DECIMAL_SCALE).bigDecimal.toPlainString
      case LeafType.BooleanLeaf => random.nextBoolean().toString
      case LeafType.ArrayLeaf =>
        val elementSize = Math.max(size / ARRAY_LENGTH, 1)
        (0 until ARRAY_LENGTH)
          .map(_ => quote(StringUtils.generateRandomString(elementSize, random)))
          .mkString("[", ",", "]")
    }

  private def sampleKeys(universe: Int, count: Int, random: Random): Seq[Int] = {
    val chosen = mutable.LinkedHashSet[Int]()
    while (chosen.size < count) {
      chosen += random.nextInt(universe)
    }
    chosen.toSeq.sorted
  }

  private def quote(s: String): String = s""""$s""""
}
