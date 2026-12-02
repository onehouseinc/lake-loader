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

package ai.onehouse.lakeloader.metrics

import org.apache.spark.SparkContext
import org.apache.spark.scheduler.{SparkListener, SparkListenerJobStart, SparkListenerTaskEnd}

import java.util.concurrent.ConcurrentHashMap

/**
 * Totals of the Spark tasks that ran for one phase of a run, such as a write round or a compaction.
 *
 * @param peakJvmHeapBytes  highest executor JVM heap use seen while any of the phase's tasks ran.
 *                          Spark samples it per task only when `spark.executor.metrics.pollingInterval`
 *                          is set; otherwise it reads 0 for tasks shorter than a heartbeat.
 *                          In local mode it is the whole driver JVM.
 * Bytes written are left out: Hudi writes files through its own writers, which Spark's output
 * metrics do not see, so the table's size on storage is reported instead.
 */
case class PhaseMetrics(
    phase: String,
    taskCount: Long,
    executorRunTimeMs: Long,
    jvmGcTimeMs: Long,
    peakExecutionMemoryBytes: Long,
    peakJvmHeapBytes: Long,
    memoryBytesSpilled: Long,
    diskBytesSpilled: Long,
    shuffleWriteBytes: Long) {
  def +(other: PhaseMetrics): PhaseMetrics =
    PhaseMetrics(
      phase,
      taskCount + other.taskCount,
      executorRunTimeMs + other.executorRunTimeMs,
      jvmGcTimeMs + other.jvmGcTimeMs,
      Math.max(peakExecutionMemoryBytes, other.peakExecutionMemoryBytes),
      Math.max(peakJvmHeapBytes, other.peakJvmHeapBytes),
      memoryBytesSpilled + other.memoryBytesSpilled,
      diskBytesSpilled + other.diskBytesSpilled,
      shuffleWriteBytes + other.shuffleWriteBytes)
}

/**
 * Attributes Spark task metrics to the phase whose thread launched the job. A thread names its
 * phase with [[PhaseMetricsListener.setPhase]]; that sets a Spark local property, which Spark
 * attaches to every job the thread starts. Tasks of jobs started without a phase go to
 * [[PhaseMetricsListener.UNTAGGED_PHASE]]. Tagging by thread keeps an async compaction's tasks
 * apart from a write round's tasks when the two overlap.
 */
class PhaseMetricsListener extends SparkListener {

  private val phaseByStage = new ConcurrentHashMap[Int, String]()
  private val metricsByPhase = new ConcurrentHashMap[String, PhaseMetrics]()

  override def onJobStart(jobStart: SparkListenerJobStart): Unit = {
    val phase = Option(jobStart.properties)
      .flatMap(properties => Option(properties.getProperty(PhaseMetricsListener.PHASE_PROPERTY)))
      .getOrElse(PhaseMetricsListener.UNTAGGED_PHASE)
    jobStart.stageIds.foreach(stageId => phaseByStage.put(stageId, phase))
  }

  override def onTaskEnd(taskEnd: SparkListenerTaskEnd): Unit = {
    val phase = Option(phaseByStage.get(taskEnd.stageId)).getOrElse(PhaseMetricsListener.UNTAGGED_PHASE)
    val taskMetrics = Option(taskEnd.taskMetrics)
    val peakHeap = Option(taskEnd.taskExecutorMetrics)
      .map(_.getMetricValue(PhaseMetricsListener.JVM_HEAP_METRIC))
      .getOrElse(0L)
    val metrics = PhaseMetrics(
      phase = phase,
      taskCount = 1,
      executorRunTimeMs = taskMetrics.map(_.executorRunTime).getOrElse(0L),
      jvmGcTimeMs = taskMetrics.map(_.jvmGCTime).getOrElse(0L),
      peakExecutionMemoryBytes = taskMetrics.map(_.peakExecutionMemory).getOrElse(0L),
      peakJvmHeapBytes = peakHeap,
      memoryBytesSpilled = taskMetrics.map(_.memoryBytesSpilled).getOrElse(0L),
      diskBytesSpilled = taskMetrics.map(_.diskBytesSpilled).getOrElse(0L),
      shuffleWriteBytes = taskMetrics.map(_.shuffleWriteMetrics.bytesWritten).getOrElse(0L))
    metricsByPhase.merge(phase, metrics, (current, added) => current + added)
  }

  /** Metrics of every phase seen so far. */
  def snapshot(): Map[String, PhaseMetrics] = {
    val result = Map.newBuilder[String, PhaseMetrics]
    metricsByPhase.forEach((phase, metrics) => result += phase -> metrics)
    result.result()
  }
}

object PhaseMetricsListener {

  /** Spark local property naming the phase of the jobs a thread starts. */
  val PHASE_PROPERTY: String = "lakeloader.phase"

  /** Phase for tasks of jobs that no phase was set for. */
  val UNTAGGED_PHASE: String = "untagged"

  private val JVM_HEAP_METRIC = "JVMHeapMemory"

  /** Phase of one write attempt of a round; retries get their own phase so they stay apart. */
  def roundPhase(roundNo: Int, attempt: Int): String =
    if (attempt == 0) s"round-$roundNo" else s"round-$roundNo-attempt-$attempt"

  def compactionPhase(runId: Int): String = s"compaction-$runId"

  /** Tags every Spark job this thread starts from now on with `phase`. */
  def setPhase(sparkContext: SparkContext, phase: String): Unit =
    sparkContext.setLocalProperty(PHASE_PROPERTY, phase)

  def clearPhase(sparkContext: SparkContext): Unit =
    sparkContext.setLocalProperty(PHASE_PROPERTY, null)

  /** How long to wait for queued task events before taking the final snapshot. */
  val DRAIN_TIMEOUT_MS: Long = 60000L
}
