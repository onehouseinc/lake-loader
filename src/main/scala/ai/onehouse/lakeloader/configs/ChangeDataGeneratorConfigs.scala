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

package ai.onehouse.lakeloader.configs

import ai.onehouse.lakeloader.configs.KeyTypes.KeyType
import ai.onehouse.lakeloader.configs.UpdatePatterns.UpdatePatterns

case class DatagenConfig(
    outputPath: String = "",
    numberOfRounds: Int = 10,
    roundsDistribution: List[Long] = List(1000000L),
    numberColumns: Int = 10,
    recordSize: Int = 1024,
    updateRatio: Double = 0.5f,
    totalPartitions: Int = -1,
    targetDataFileSize: Int = 128 * 1024 * 1024,
    skipIfExists: Boolean = false,
    startRound: Int = 0,
    keyType: KeyType = KeyTypes.Random,
    updatePattern: UpdatePatterns = UpdatePatterns.Uniform,
    numPartitionsToUpdate: Int = -1,
    zipfianShape: Double = 2.93,
    avroSchemaPath: Option[String] = None,
    partitionDistribution: Option[PartitionDistributionSpec] = None,
    numVariantColumns: Int = 0,
    variantPayloadSize: Int = 1024,
    variantNumKeys: Option[Int] = None,
    variantNestingDepth: Int = 1,
    variantShape: VariantShapes.VariantShape = VariantShapes.Stable,
    variantKeysPerRecord: Int = 10,
    variantTypeConsistency: Double = VariantSpec.DEFAULT_TYPE_CONSISTENCY) {

  /** The VARIANT flags as one spec; validated once all flags are parsed. */
  def variantSpec: VariantSpec =
    VariantSpec(
      numColumns = numVariantColumns,
      payloadSize = variantPayloadSize,
      numKeys = variantNumKeys.getOrElse(VariantSpec.defaultNumKeys(variantShape)),
      nestingDepth = variantNestingDepth,
      shape = variantShape,
      keysPerRecord = variantKeysPerRecord,
      typeConsistency = variantTypeConsistency)
}

/**
 * Shape of the generated VARIANT columns.
 *
 * @param numColumns     number of VARIANT columns appended after the regular columns; 0 disables them
 * @param payloadSize    approximate bytes per VARIANT value, spent on its string and array leaves
 * @param numKeys        keys per object level; for [[VariantShapes.WideSparse]] the size of the key
 *                       universe that each record samples from
 * @param nestingDepth   object nesting depth, 1 means a flat object
 * @param shape          how consistent the keys and value types are across records
 * @param keysPerRecord  keys each record carries, only used by [[VariantShapes.WideSparse]]
 * @param typeConsistency  share of values that keep their key's own type, only used by
 *                         [[VariantShapes.Heterogeneous]]; the rest take one of the other types.
 *                         1.0 makes every value match its key, like Stable; 0.0 makes none match
 */
case class VariantSpec(
    numColumns: Int = 0,
    payloadSize: Int = 1024,
    numKeys: Int = VariantSpec.DEFAULT_NUM_KEYS,
    nestingDepth: Int = 1,
    shape: VariantShapes.VariantShape = VariantShapes.Stable,
    keysPerRecord: Int = 10,
    typeConsistency: Double = VariantSpec.DEFAULT_TYPE_CONSISTENCY) {
  require(numColumns >= 0, s"Number of variant columns cannot be negative, got $numColumns")
  if (isEnabled) {
    require(
      payloadSize >= 1 && payloadSize <= VariantSpec.MAX_PAYLOAD_SIZE,
      s"Variant payload size must be between 1 and ${VariantSpec.MAX_PAYLOAD_SIZE} bytes, got $payloadSize")
    require(numKeys >= 1, s"Variant columns need at least 1 key, got $numKeys")
    require(nestingDepth >= 1, s"Variant nesting depth must be at least 1, got $nestingDepth")
    if (shape == VariantShapes.WideSparse) {
      require(
        nestingDepth == 1,
        s"The $shape variant shape only generates flat objects, got nesting depth $nestingDepth")
      require(
        keysPerRecord >= 1 && keysPerRecord <= numKeys,
        s"Variant keys per record ($keysPerRecord) must be between 1 and the key universe set by " +
          s"--variant-num-keys ($numKeys)")
    }
    require(
      typeConsistency >= 0.0 && typeConsistency <= 1.0,
      s"Variant type consistency must be between 0.0 and 1.0, got $typeConsistency")
  }

  def isEnabled: Boolean = numColumns > 0
}

object VariantSpec {
  val disabled: VariantSpec = VariantSpec()

  /** Keys per object when not given: 8, or a 200-key universe for the sparse shape. */
  def defaultNumKeys(shape: VariantShapes.VariantShape): Int =
    if (shape == VariantShapes.WideSparse) DEFAULT_WIDE_SPARSE_NUM_KEYS else DEFAULT_NUM_KEYS

  val DEFAULT_NUM_KEYS: Int = 8
  val DEFAULT_WIDE_SPARSE_NUM_KEYS: Int = 200

  /**
   * Default share of Heterogeneous values that keep their key's own type. At 0.5 every key has
   * values of several types, which locally led inference to shred no key into a typed column.
   */
  val DEFAULT_TYPE_CONSISTENCY: Double = 0.5

  /** Spark rejects VARIANT values above 16 MiB, so larger payloads would only fail at write time. */
  val MAX_PAYLOAD_SIZE: Int = 16 * 1024 * 1024
}

/**
 * How consistent generated VARIANT payloads are across records. This decides how much of a payload
 * Hudi's shredding inference can move into typed columns.
 *
 *  - `Stable`: every record has the same keys with the same value type per key.
 *  - `Heterogeneous`: the same keys, but each value keeps its key's type only with the probability
 *    set by `--variant-type-consistency` (0.5 by default) and otherwise takes a different type, so
 *    those values cannot go into the key's typed column.
 *  - `WideSparse`: a large key universe of which each record carries only a few keys, each key
 *    keeping one value type.
 */
object VariantShapes extends Enumeration {
  type VariantShape = Value
  val Stable, Heterogeneous, WideSparse = Value
}

/**
 * Per-round split for the CLI partition distribution flag.
 *
 * `firstRound` weights apply to round 0; `subsequentRounds` weights apply to rounds 1..N-1.
 * `None` for a segment means "uniform across totalPartitions" for that batch.
 * Each segment carries only the leading non-zero weights and is zero-padded to totalPartitions
 * when the matrix is built.
 */
case class PartitionDistributionSpec(
    firstRound: Option[List[Double]],
    subsequentRounds: Option[List[Double]])

object KeyTypes extends Enumeration {
  type KeyType = Value
  val Random, TemporallyOrdered = Value
}

object UpdatePatterns extends Enumeration {
  type UpdatePatterns = Value
  val Uniform, Zipf = Value
}

object ChangeDataGeneratorConfigs {
  implicit val keyTypeRead: scopt.Read[KeyType] = scopt.Read.reads { s =>
    try {
      KeyTypes.withName(s)
    } catch {
      case _: NoSuchElementException =>
        throw new IllegalArgumentException(
          s"Invalid key type: $s. Valid values: ${KeyTypes.values.mkString(", ")}")
    }
  }

  implicit val updatePatternsRead: scopt.Read[UpdatePatterns] = scopt.Read.reads { s =>
    try {
      UpdatePatterns.withName(s)
    } catch {
      case _: NoSuchElementException =>
        throw new IllegalArgumentException(
          s"Invalid update pattern: $s. Valid values: ${UpdatePatterns.values.mkString(", ")}")
    }
  }

  implicit val variantShapeRead: scopt.Read[VariantShapes.VariantShape] = scopt.Read.reads { s =>
    VariantShapes.values.find(_.toString.equalsIgnoreCase(s)).getOrElse {
      throw new IllegalArgumentException(
        s"Invalid variant shape: $s. Valid values: ${VariantShapes.values.mkString(", ")}")
    }
  }
}
