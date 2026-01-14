package com.amadeus.spark.resizer.databricks

import com.amadeus.spark.resizer.core.api._
import com.databricks.sdk.WorkspaceClient
import com.databricks.sdk.mixin.ClustersExt
import com.databricks.sdk.service.compute.{ClusterDetails, ResizeCluster}
import com.databricks.sdk.support.Wait
import org.apache.spark.sql.{RuntimeConfig, SparkSession}
import org.mockito.ArgumentCaptor
import org.mockito.ArgumentMatchers.any
import org.mockito.Mockito.{mock, verify, when}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers


/**
  * End-to-end test for the full resize flow.
  * Tests that calling resize on the Resizer triggers the Databricks API resize call
  * with the correct parameters.
  */
class DatabricksResizerE2ETest extends AnyFunSuite with Matchers {

  val testClusterId = "e2e-cluster-123"
  val testClusterName = "e2e-test-cluster"


  // Simple test config and context for the resize strategy
  case class TestResizeConfig(targetNodes: Int) extends ResizeConfig
  case class TestResizeContext(currentLoad: Double) extends ResizeContext

  // Simple strategy that always resizes to the configured target nodes
  class TestResizeStrategy extends ResizeStrategy[TestResizeConfig, TestResizeContext] {
    override def name: String = "TestStrategy"
    override def decide(config: TestResizeConfig, context: TestResizeContext): ResizeDecision = {
      DoResize(config.targetNodes, s"Resizing to ${config.targetNodes} nodes based on load ${context.currentLoad}")
    }
  }

  // Strategy that decides not to resize
  class NoResizeStrategy extends ResizeStrategy[TestResizeConfig, TestResizeContext] {
    override def name: String = "NoResizeStrategy"
    override def decide(config: TestResizeConfig, context: TestResizeContext): ResizeDecision = {
      DontResize("Load is within acceptable range, no resize needed")
    }
  }

  trait E2ETestFixture {
    val mockDbxApi: DatabricksApiUtilsInterface = mock(classOf[DatabricksApiUtilsInterface])
    val mockWorkspaceClient: WorkspaceClient = mock(classOf[WorkspaceClient])
    val mockClustersExt: ClustersExt = mock(classOf[ClustersExt])
    val mockClusterDetails: ClusterDetails = mock(classOf[ClusterDetails])
    val authConfig: AuthConfig = DefaultAuth(host = "https://example.databricks.com")
    val fallbackStrategy: FallbackStrategy = Ignore

    val dbxConfig: DbxClusterConfig = DbxClusterConfig(authConfig)

    // Common setup
    when(mockDbxApi.getWorkspaceClient(authConfig)).thenReturn(mockWorkspaceClient)
    when(mockWorkspaceClient.clusters()).thenReturn(mockClustersExt)
    when(mockClustersExt.get(testClusterId)).thenReturn(mockClusterDetails)
    when(mockClusterDetails.getClusterName).thenReturn(testClusterName)
    when(mockClusterDetails.getNumWorkers).thenReturn(5L)
  }

  test("end-to-end: resize should call Databricks API with correct number of workers") {
    new E2ETestFixture {
      val testWait: Wait[ClusterDetails, Void] = TestUtils.createMockWait()
      val resizeCaptor: ArgumentCaptor[ResizeCluster] = ArgumentCaptor.forClass(classOf[ResizeCluster])

      when(mockClustersExt.resize(any(classOf[ResizeCluster]))).thenReturn(testWait)

      // Create the cluster service
      val clusterService = new DatabricksClusterService(dbxConfig, mockDbxApi, testClusterId)

      // Create the resizer with a strategy that will resize to 10 nodes
      val config = TestResizeConfig(targetNodes = 10)
      val strategy = new TestResizeStrategy()
      val resizer = new Resizer[TestResizeConfig, TestResizeContext, DbxResizeOutcome](
        config,
        strategy,
        clusterService,
        fallbackStrategy
      )

      // Execute the resize
      val context = TestResizeContext(currentLoad = 0.9)
      val result: ResizeAnswer = resizer.resize(context)

      // Verify the result
      result.decision shouldBe a[DoResize]
      result.decision.asInstanceOf[DoResize].numWorkers shouldBe 10
      result.outcome shouldBe defined
      result.outcome.get shouldBe a[DbxResizeSuccess]
      result.outcome.get.isSuccessful shouldBe true

      // Verify the Databricks API was called with the correct parameters
      verify(mockClustersExt).resize(resizeCaptor.capture())
      val capturedRequest: ResizeCluster = resizeCaptor.getValue
      capturedRequest.getClusterId shouldBe testClusterId
      capturedRequest.getNumWorkers shouldBe 10
    }
  }

  test("end-to-end: resize should not call Databricks API when strategy decides not to resize") {
    new E2ETestFixture {
      // Create the cluster service
      val clusterService = new DatabricksClusterService(dbxConfig, mockDbxApi, testClusterId)

      // Create the resizer with a strategy that will NOT resize
      val config = TestResizeConfig(targetNodes = 10)
      val strategy = new NoResizeStrategy()
      val resizer = new Resizer[TestResizeConfig, TestResizeContext, DbxResizeOutcome](
        config,
        strategy,
        clusterService,
        fallbackStrategy
      )

      // Execute the resize
      val context = TestResizeContext(currentLoad = 0.3)
      val result: ResizeAnswer = resizer.resize(context)

      // Verify the result
      result.decision shouldBe a[DontResize]
      result.decision.asInstanceOf[DontResize].reason shouldBe "Load is within acceptable range, no resize needed"
      result.outcome shouldBe None

      // Verify the Databricks API was NOT called
      verify(mockClustersExt, org.mockito.Mockito.never()).resize(any(classOf[ResizeCluster]))
    }
  }

  test("end-to-end: resize should handle API failure and return DbxResizeFailure") {
    new E2ETestFixture {
      val testException = new RuntimeException("Databricks API error: cluster not found")

      when(mockClustersExt.resize(any(classOf[ResizeCluster]))).thenThrow(testException)

      // Create the cluster service
      val clusterService = new DatabricksClusterService(dbxConfig, mockDbxApi, testClusterId)

      // Create the resizer with a strategy that will resize to 10 nodes
      val config = TestResizeConfig(targetNodes = 10)
      val strategy = new TestResizeStrategy()
      val resizer = new Resizer[TestResizeConfig, TestResizeContext, DbxResizeOutcome](
        config,
        strategy,
        clusterService,
        Ignore // Use Ignore fallback strategy to not throw exception
      )

      // Execute the resize
      val context = TestResizeContext(currentLoad = 0.9)
      val result: ResizeAnswer = resizer.resize(context)

      // Verify the result
      result.decision shouldBe a[DoResize]
      result.outcome shouldBe defined
      result.outcome.get shouldBe a[DbxResizeFailure]
      result.outcome.get.isSuccessful shouldBe false
      result.outcome.get.asInstanceOf[DbxResizeFailure].exception shouldBe testException
    }
  }

  test("end-to-end: resize with FailFast strategy should throw exception on API failure") {
    new E2ETestFixture {
      val testException = new RuntimeException("Databricks API error")

      when(mockClustersExt.resize(any(classOf[ResizeCluster]))).thenThrow(testException)

      // Create the cluster service
      val clusterService = new DatabricksClusterService(dbxConfig, mockDbxApi, testClusterId)

      // Create the resizer with FailFast fallback strategy
      val config = TestResizeConfig(targetNodes = 10)
      val strategy = new TestResizeStrategy()
      val resizer = new Resizer[TestResizeConfig, TestResizeContext, DbxResizeOutcome](
        config,
        strategy,
        clusterService,
        FailFast
      )

      // Execute the resize - should throw exception
      val context = TestResizeContext(currentLoad = 0.9)

      val thrown: RuntimeException = intercept[RuntimeException] {
        resizer.resize(context)
      }

      thrown.getMessage should include(testClusterId)
      thrown.getMessage should include(testClusterName)
    }
  }

  test("end-to-end: full flow using DatabricksResizer.build") {
    val mockSpark: SparkSession = mock(classOf[SparkSession])
    val mockRuntimeConfig: RuntimeConfig = mock(classOf[RuntimeConfig])
    val mockDbxApi: DatabricksApiUtilsInterface = mock(classOf[DatabricksApiUtilsInterface])
    val mockWorkspaceClient: WorkspaceClient = mock(classOf[WorkspaceClient])
    val mockClustersExt: ClustersExt = mock(classOf[ClustersExt])
    val mockClusterDetails: ClusterDetails = mock(classOf[ClusterDetails])
    val testWait: Wait[ClusterDetails, Void] = TestUtils.createMockWait()

    val authConfig: AuthConfig = DefaultAuth(host = "https://example.databricks.com")
    val fallbackStrategy: FallbackStrategy = Ignore
    val dbxConfig = DbxClusterConfig(authConfig)

    // Setup mocks
    when(mockSpark.conf).thenReturn(mockRuntimeConfig)
    when(mockRuntimeConfig.get("spark.databricks.clusterUsageTags.clusterId")).thenReturn(testClusterId)
    when(mockDbxApi.getWorkspaceClient(authConfig)).thenReturn(mockWorkspaceClient)
    when(mockWorkspaceClient.clusters()).thenReturn(mockClustersExt)
    when(mockClustersExt.get(testClusterId)).thenReturn(mockClusterDetails)
    when(mockClusterDetails.getClusterName).thenReturn(testClusterName)
    when(mockClusterDetails.getNumWorkers).thenReturn(5L)
    when(mockClustersExt.resize(any(classOf[ResizeCluster]))).thenReturn(testWait)

    // Build the resizer using the factory method
    val config = TestResizeConfig(targetNodes = 15)
    val strategy = new TestResizeStrategy()
    val resizer = DatabricksResizer.build(
      config,
      strategy,
      dbxConfig,
      mockSpark,
      mockDbxApi,
      fallbackStrategy
    )

    // Execute the resize
    val context = TestResizeContext(currentLoad = 0.95)
    val result: ResizeAnswer = resizer.resize(context)

    // Verify the result
    result.decision shouldBe a[DoResize]
    result.decision.asInstanceOf[DoResize].numWorkers shouldBe 15
    result.outcome shouldBe defined
    result.outcome.get.isSuccessful shouldBe true

    // Verify the Databricks API was called
    val resizeCaptor: ArgumentCaptor[ResizeCluster] = ArgumentCaptor.forClass(classOf[ResizeCluster])
    verify(mockClustersExt).resize(resizeCaptor.capture())
    resizeCaptor.getValue.getNumWorkers shouldBe 15
  }
}
