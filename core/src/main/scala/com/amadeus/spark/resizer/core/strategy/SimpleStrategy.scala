package com.amadeus.spark.resizer.core.strategy

import com.amadeus.spark.resizer.core.api._

/**
 * Configuration for SimpleStrategy containing a map of job labels to desired worker counts.
 *
 * @param workersConf Map where keys are job labels and values are the number of workers required
 */
case class SimpleResizeConfig(workersConf: Map[String, Int]) extends ResizeConfig

/**
 * Context information for a resize decision, containing the job label.
 *
 * @param label The identifier for the current job or workload
 */
case class SimpleResizeContext(label: String) extends ResizeContext

/**
 * A simple resize strategy that looks up the desired worker count based on job labels.
 *
 * This strategy uses a static configuration mapping job labels to worker counts.
 * When a resize decision is needed, it looks up the label in the configuration
 * and returns the corresponding worker count.
 */
class SimpleStrategy extends ResizeStrategy[SimpleResizeConfig, SimpleResizeContext] {

  override def name: String = "Job Based Strategy"

  /**
   * Decides whether to resize the cluster based on the job label.
   *
   * @param config The configuration containing label-to-worker mappings
   * @param context The current job context with its label
   * @return DoResize if a valid worker count is found, DontResize otherwise
   */
  override def decide(config: SimpleResizeConfig, context: SimpleResizeContext): ResizeDecision = {
    config.workersConf.get(context.label) match {
      case Some(requiredWorkers) if requiredWorkers > 0 =>
        DoResize(numWorkers = requiredWorkers, reason = s"Resizing to $requiredWorkers for job ${context.label}")
      case Some(invalidWorkers) => DontResize(s"Invalid required workers for label ${context.label}: $invalidWorkers")
      case _                    => DontResize(s"No resize defined label ${context.label}")
    }
  }
}
