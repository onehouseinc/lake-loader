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

package org.apache.spark

import org.apache.spark.util.Utils

/**
 * Access to Spark's conf redaction, which is private to the `org.apache.spark` package. It masks
 * entries whose key or value matches `spark.redaction.regex`, the same way the Spark UI does.
 */
object SparkConfRedaction {

  def redact(conf: SparkConf, entries: Seq[(String, String)]): Seq[(String, String)] =
    // toList: Spark 4 returns a scala.collection.Seq, which Scala 2.13 does not treat as a Seq.
    Utils.redact(conf, entries).toList
}
