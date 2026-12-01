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

package org.apache.spark.sql

import org.apache.spark.sql.functions.expr
import org.apache.spark.sql.types.{DataType, VariantType}
import org.apache.spark.types.variant.VariantBuilder
import org.apache.spark.unsafe.types.VariantVal

/**
 * Spark 4.x implementation of the VARIANT touch points. VARIANT only exists from Spark 4.0, so
 * every API use that would not compile against Spark 3.5 lives here; see the spark3.5 counterpart.
 */
object VariantUtil {

  /** The VARIANT Spark type, for building schemas in code shared with the Spark 3.5 build. */
  def variantType: DataType = VariantType

  /**
   * Builds the external row value for a VARIANT column from a JSON string. Row encoding of VARIANT
   * expects a [[VariantVal]], so the row generator can populate VARIANT without a later pass.
   */
  def makeVariant(json: String): Any = {
    val variant = VariantBuilder.parseJson(json, /* allowDuplicateKeys = */ false)
    new VariantVal(variant.getValue, variant.getMetadata)
  }

  /** Converts the named JSON string columns of `df` into VARIANT columns, in place. */
  def parseJsonColumns(df: DataFrame, columnNames: Seq[String]): DataFrame =
    columnNames.foldLeft(df)((acc, name) => acc.withColumn(name, expr(s"parse_json(`$name`)")))
}
