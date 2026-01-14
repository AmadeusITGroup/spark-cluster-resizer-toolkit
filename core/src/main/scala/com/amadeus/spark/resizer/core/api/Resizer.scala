package com.amadeus.spark.resizer.core.api

import scala.annotation.tailrec

/**
 * Resizer API - A toolkit for dynamically resizing Spark clusters.
 *
 * This package provides abstractions and implementations for:
 * - Cluster service operations (querying and resizing clusters)
 * - Resize strategies (decision-making logic for when and how to resize)
 * - Fallback strategies (handling resize failures)
 */

// ============================================================================
// Cluster Service Abstractions
// ============================================================================

/**
 * Trait representing a service that can interact with a cluster to perform resize operations.
 *
 * Implementations of this trait should provide cluster-specific logic for:
 * - Retrieving the current number of nodes
 * - Executing resize commands
 *
 * @tparam O The type of outcome returned by resize operations, must extend [[ResizeOutcome]]
 */
trait ClusterService[O <: ResizeOutcome] {

  /** Unique identifier for the cluster */
  val clusterId: String

  /** Human-readable name of the cluster */
  val clusterName: String

  /**
   * Retrieves the current number of worker nodes in the cluster.
   *
   * @return The current number of worker nodes
   */
  def getCurrentNodes: Int

  /**
   * Executes a resize command to change the number of worker nodes.
   *
   * @param nodes The target number of worker nodes
   * @return The outcome of the resize operation
   */
  def runResizeCommand(nodes: Int): O
}

/**
 * Marker trait for cluster configuration.
 *
 * Implementations should contain cluster-specific configuration parameters
 * such as connection details, authentication, and cluster limits.
 */
trait ClusterConfig

/**
 * Trait representing the outcome of a resize operation.
 *
 * Implementations should provide details about whether the resize succeeded
 * and any additional metadata about the operation.
 */
trait ResizeOutcome {

  /**
   * Indicates whether the resize operation completed successfully.
   *
   * @return `true` if the resize was successful, `false` otherwise
   */
  def isSuccessful: Boolean
}

// ============================================================================
// Resize Strategy Abstractions
// ============================================================================

/**
 * Trait representing a strategy for deciding whether and how to resize a cluster.
 *
 * Implementations should encapsulate the decision-making logic based on
 * configuration and current context (e.g., workload, time of day, metrics).
 *
 * @tparam T The type of configuration this strategy uses, must extend [[ResizeConfig]]
 * @tparam K The type of context this strategy considers, must extend [[ResizeContext]]
 */
trait ResizeStrategy[T <: ResizeConfig, K <: ResizeContext] {

  /** The name of this resize strategy for logging and identification purposes */
  def name: String

  /**
   * Makes a resize decision based on the provided configuration and context.
   *
   * @param config The resize configuration containing strategy parameters
   * @param context The current context providing runtime information for the decision
   * @return A [[ResizeDecision]] indicating whether to resize and to what size
   */
  def decide(config: T, context: K): ResizeDecision
}

/**
 * Marker trait for resize context.
 *
 * Implementations should contain runtime information needed to make resize decisions,
 * such as current workload metrics, queue depths, or time-based factors.
 */
trait ResizeContext

/**
 * Marker trait for resize configuration.
 *
 * Implementations should contain parameters that control the resize strategy,
 * such as thresholds, target sizes, and scaling factors.
 */
trait ResizeConfig

/**
 * Sealed trait representing the decision made by a resize strategy.
 *
 * This is a sum type with two possible values:
 * - [[DoResize]]: The cluster should be resized to a specific number of workers
 * - [[DontResize]]: The cluster should remain at its current size
 */
sealed trait ResizeDecision

/**
 * Decision to resize the cluster to a specific number of workers.
 *
 * @param numWorkers The target number of worker nodes
 * @param reason A human-readable explanation for why this resize decision was made
 */
case class DoResize(numWorkers: Int, reason: String) extends ResizeDecision

/**
 * Decision to not resize the cluster.
 *
 * @param reason A human-readable explanation for why no resize is needed
 */
case class DontResize(reason: String) extends ResizeDecision

// ============================================================================
// Resizer Abstractions
// ============================================================================

/**
 * The result of a resize operation, containing both the decision and its outcome.
 *
 * @param decision The resize decision that was made by the strategy
 * @param outcome The optional outcome of the resize operation.
 *                Present when a resize was attempted ([[DoResize]]),
 *                None when no resize was needed ([[DontResize]])
 */
case class ResizeAnswer(decision: ResizeDecision, outcome: Option[ResizeOutcome])

/**
 * Sealed trait representing strategies for handling resize failures.
 *
 * Provides three options:
 * - [[Ignore]]: Continue execution despite failure
 * - [[FailFast]]: Immediately throw an exception on failure
 * - [[RepeatAttempts]]: Retry the resize operation with delays
 */
sealed trait FallbackStrategy

/**
 * Fallback strategy that ignores resize failures.
 *
 * When a resize operation fails, execution continues normally and the
 * failed outcome is returned in the [[ResizeAnswer]].
 */
case object Ignore extends FallbackStrategy

/**
 * Fallback strategy that fails fast on resize failures.
 *
 * When a resize operation fails, a [[RuntimeException]] is thrown immediately,
 * halting execution.
 */
case object FailFast extends FallbackStrategy

/**
 * Fallback strategy that retries resize operations on failure.
 *
 * @param attempts The number of retry attempts to make before giving up
 * @param delaySeconds The delay in seconds between retry attempts
 */
case class RepeatAttempts(attempts: Int, delaySeconds: Int) extends FallbackStrategy

/**
 * Generic Resizer class that orchestrates the cluster resizing process.
 *
 * This class combines a resize strategy with a cluster service to:
 * 1. Evaluate whether a resize is needed based on the provided context
 * 2. Execute the resize operation if decided
 * 3. Handle failures according to the configured fallback strategy
 *
 * @param config The configuration parameters for the resize strategy
 * @param strategy The resize strategy that decides when and how to resize
 * @param clusterService The service used to interact with the cluster
 * @param fallbackStrategy The strategy for handling resize failures
 * @tparam C The type of resize configuration, must extend [[ResizeConfig]]
 * @tparam K The type of resize context, must extend [[ResizeContext]]
 * @tparam O The type of resize outcome, must extend [[ResizeOutcome]]
 */
class Resizer[C <: ResizeConfig, K <: ResizeContext, O <: ResizeOutcome](
  config: C,
  strategy: ResizeStrategy[C, K],
  clusterService: ClusterService[O],
  fallbackStrategy: FallbackStrategy
) {

  /**
   * Executes the resize process based on the provided context.
   *
   * The process follows these steps:
   * 1. Consults the strategy to make a resize decision
   * 2. If [[DoResize]], executes the resize command via the cluster service
   * 3. Handles any failures according to the fallback strategy
   * 4. Returns the decision and outcome wrapped in a [[ResizeAnswer]]
   *
   * @param context The current context containing information needed for the resize decision
   * @return A [[ResizeAnswer]] containing the decision made and the optional outcome
   * @throws RuntimeException if the resize fails and [[FailFast]] strategy is configured
   */
  def resize(context: K): ResizeAnswer = {
    val decision: ResizeDecision = strategy.decide(config, context)

    val answer = decision match {
      case DoResize(numWorkers, _) =>
        val outcome = clusterService.runResizeCommand(numWorkers)

        // Handle the outcome based on success status and fallback strategy
        (outcome.isSuccessful, fallbackStrategy) match {
          case (true, _) =>
            ResizeAnswer(decision = decision, outcome = Some(outcome))

          case (false, Ignore) =>
            ResizeAnswer(decision = decision, outcome = Some(outcome))

          case (false, FailFast) =>
            throw new RuntimeException(
              s"Resize failed for cluster ${clusterService.clusterId} ${clusterService.clusterName}"
            )

          case (false, RepeatAttempts(attempts, delaySeconds)) =>
            val retriedOutcome = retry(attempts, delaySeconds) {
              clusterService.runResizeCommand(numWorkers)
            }
            ResizeAnswer(decision = decision, outcome = Some(retriedOutcome))
        }

      case DontResize(_) =>
        ResizeAnswer(
          decision = decision,
          outcome = None
        )
    }

    answer
  }

  /**
   * Retries a block of code a specified number of times with delays between attempts.
   *
   * @param attempts The number of remaining retry attempts
   * @param delaySeconds The delay in seconds to wait before each retry
   * @param block The code block to execute, passed by-name for lazy evaluation
   * @return The outcome of the last execution of the block
   */
  @tailrec
  private def retry(attempts: Int, delaySeconds: Int)(block: => O): O = {
    if (attempts == 0) block
    else {
      Thread.sleep(delaySeconds * 1000)
      retry(attempts - 1, delaySeconds)(block)
    }
  }

}
