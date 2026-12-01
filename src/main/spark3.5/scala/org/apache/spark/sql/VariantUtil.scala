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

import org.apache.spark.sql.types.DataType

/**
 * Spark 3.5 stub for the VARIANT touch points. Spark 3.5 has no `VariantType`, `VariantVal` or
 * `parse_json`, so generating VARIANT columns fails fast here; see the spark4.1 counterpart.
 */
object VariantUtil {

  private val UNSUPPORTED_MESSAGE =
    "VARIANT columns need the Spark 4.1 build of lake-loader. Rebuild with -Pspark4.1."

  def variantType: DataType = throw new UnsupportedOperationException(UNSUPPORTED_MESSAGE)

  def makeVariant(json: String): Any = throw new UnsupportedOperationException(UNSUPPORTED_MESSAGE)

  def parseJsonColumns(df: DataFrame, columnNames: Seq[String]): DataFrame =
    throw new UnsupportedOperationException(UNSUPPORTED_MESSAGE)
}
