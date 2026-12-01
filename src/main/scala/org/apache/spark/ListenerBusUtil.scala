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

/**
 * Access to Spark's listener bus, which is private to the `org.apache.spark` package. Listener
 * events are delivered asynchronously, so a listener must wait for the queue to drain before its
 * totals cover every task that has already finished.
 */
object ListenerBusUtil {

  /** Blocks until every event posted so far has been delivered, or the timeout passes. */
  def waitUntilEmpty(sparkContext: SparkContext, timeoutMillis: Long): Unit =
    sparkContext.listenerBus.waitUntilEmpty(timeoutMillis)
}
