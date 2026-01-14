package com.amadeus.spark.resizer.databricks

import com.amadeus.spark.resizer.core.api._
import com.databricks.sdk.WorkspaceClient
import com.databricks.sdk.service.compute.{ClusterDetails, ResizeCluster}
import com.databricks.sdk.support.Wait
import org.apache.spark.sql.SparkSession
import org.slf4j.{Logger, LoggerFactory}

import scala.util.{Failure, Success, Try}

// ============================================================================
// Databricks Cluster Configuration
// ============================================================================

/**
 * Configuration for Databricks cluster operations.
 *
 * This case class bundles the authentication configuration needed to interact
 * with a Databricks cluster.
 *
 * @param authConfig The authentication configuration for connecting to Databricks API.
 *                   See [[AuthConfig]] for available authentication methods.
 */
case class DbxClusterConfig(authConfig: AuthConfig) extends ClusterConfig

// ============================================================================
// Databricks Resize Outcome Types
// ============================================================================

/**
 * Sealed trait representing the outcome of a Databricks cluster resize operation.
 *
 * This is a sum type with two possible values:
 * - [[DbxResizeSuccess]]: The resize operation completed successfully
 * - [[DbxResizeFailure]]: The resize operation failed with an exception
 */
sealed trait DbxResizeOutcome extends ResizeOutcome
case class DbxResizeSuccess(details: Wait[ClusterDetails, Void]) extends DbxResizeOutcome {
  override def isSuccessful: Boolean = true
}
case class DbxResizeFailure(exception: Throwable) extends DbxResizeOutcome {
  override def isSuccessful: Boolean = false
}

// ============================================================================
// Databricks Cluster Service Implementation
// ============================================================================

/**
 * Service implementation for interacting with Databricks clusters.
 *
 * This class implements [[ClusterService]] for Databricks-specific cluster operations,
 * providing the ability to query current cluster state and execute resize commands
 * through the Databricks SDK.
 *
 * @param config The Databricks cluster configuration containing auth and fallback settings
 * @param dbxApi The Databricks API utilities interface for creating workspace clients
 * @param dbxClusterId The unique identifier of the Databricks cluster to manage
 */
class DatabricksClusterService(config: DbxClusterConfig, dbxApi: DatabricksApiUtilsInterface, dbxClusterId: String)
    extends ClusterService[DbxResizeOutcome] {

  lazy val logger: Logger = LoggerFactory.getLogger(getClass.getName)

  /**
   * The authenticated Databricks workspace client.
   * Lazily initialized on first access.
   */
  val workspace: WorkspaceClient = dbxApi.getWorkspaceClient(config.authConfig)

  /** The unique identifier of the managed cluster */
  override val clusterId: String = dbxClusterId

  /**
   * The human-readable name of the cluster.
   */
  override val clusterName: String = workspace.clusters().get(clusterId).getClusterName

  /**
   * Executes a resize command to change the number of worker nodes in the cluster.
   *
   * This method performs the following steps:
   * 1. Logs the current and desired node counts for debugging
   * 2. Submits a resize request to the Databricks API
   * 3. Returns a success or failure outcome based on the API response
   *
   * Note: This method is non-blocking. The actual resize operation may still be
   * in progress when this method returns. Use the [[DbxResizeSuccess.details]]
   * wait handle to monitor completion if needed.
   *
   * @param wishedNodes The target number of worker nodes for the cluster
   * @return [[DbxResizeSuccess]] if the resize request was accepted,
   *         [[DbxResizeFailure]] if the request failed
   */
  override def runResizeCommand(wishedNodes: Int): DbxResizeOutcome = {
    val currentNodes = getCurrentNodes
    logger.info(s"[DatabricksClusterResizer] Current nodes: $currentNodes, Wished nodes: $wishedNodes")

    // Attempt to submit the resize request to Databricks
    val maybeRequest = Try {
      val request = workspace
        .clusters()
        .resize(
          new ResizeCluster().setClusterId(clusterId).setNumWorkers(wishedNodes)
        )
      request
    }

    // Handle the result of the resize attempt
    maybeRequest match {
      case Success(r) =>
        logger.info(s"Cluster $clusterId with name $clusterName resized successfully")
        DbxResizeSuccess(details = r)
      case Failure(ex) =>
        logger.warn(s"Failed to resize cluster $clusterId with $clusterName: ${ex.getMessage}")
        DbxResizeFailure(exception = ex)
    }

  }

  /**
   * Retrieves the current number of worker nodes in the cluster.
   * @return The current number of worker nodes
   * @throws com.databricks.sdk.core.DatabricksException if the API call fails
   */
  override def getCurrentNodes: Int = {
    workspace.clusters().get(clusterId).getNumWorkers.toInt
  }

}

// ============================================================================
// Databricks Resizer Factory
// ============================================================================

/**
 * Factory object for creating Databricks-specific [[Resizer]] instances.
 *
 * This object provides a convenient builder method that automatically extracts
 * the cluster ID from the Spark session and wires together all the necessary
 * components for cluster resizing.
 */
object DatabricksResizer {

  /**
   * Builds a configured [[Resizer]] instance for the current Databricks cluster.
   *
   * This method automatically extracts the cluster ID from the Spark session's
   * configuration and creates all necessary service components.
   *
   * @param config The resize strategy configuration parameters
   * @param strategy The resize strategy that determines when and how to resize
   * @param dbxConfig The Databricks cluster configuration with authentication
   * @param spark The active Spark session (used to extract the cluster ID)
   * @param dbx The Databricks API utilities interface for creating clients
   * @param fallbackStrategy The strategy for handling resize failures
   * @tparam C The type of resize configuration, must extend [[ResizeConfig]]
   * @tparam K The type of resize context, must extend [[ResizeContext]]
   * @return A fully configured [[Resizer]] ready to perform cluster resize operations
   * @throws java.util.NoSuchElementException if the cluster ID is not found in Spark config
   */
  def build[C <: ResizeConfig, K <: ResizeContext](
    config: C,
    strategy: ResizeStrategy[C, K],
    dbxConfig: DbxClusterConfig,
    spark: SparkSession,
    dbx: DatabricksApiUtilsInterface,
    fallbackStrategy: FallbackStrategy
  ): Resizer[C, K, DbxResizeOutcome] = {
    // Extract the cluster ID from the Spark session configuration
    val clusterId = spark.conf.get("spark.databricks.clusterUsageTags.clusterId")

    // Create the cluster service for interacting with the Databricks API
    val clusterService = new DatabricksClusterService(
      dbxConfig,
      dbx,
      clusterId
    )

    // Assemble and return the complete resizer
    val resizer = new Resizer[C, K, DbxResizeOutcome](
      config,
      strategy,
      clusterService,
      fallbackStrategy
    )
    resizer
  }
}
