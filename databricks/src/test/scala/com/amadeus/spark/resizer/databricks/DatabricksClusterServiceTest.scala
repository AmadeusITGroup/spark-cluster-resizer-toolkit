package com.amadeus.spark.resizer.databricks

import com.amadeus.spark.resizer.core.api._
import com.databricks.sdk.WorkspaceClient
import com.databricks.sdk.mixin.ClustersExt
import com.databricks.sdk.service.compute.{ClusterDetails, ResizeCluster}
import com.databricks.sdk.support.Wait
import org.mockito.ArgumentMatchers.any
import org.mockito.Mockito.{mock, when}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class DatabricksClusterServiceTest extends AnyFunSuite with Matchers {

  val testClusterId = "cluster-123"
  val testClusterName = "test-cluster"


  trait TestFixture {
    val mockDbxApi: DatabricksApiUtilsInterface = mock(classOf[DatabricksApiUtilsInterface])
    val mockWorkspaceClient: WorkspaceClient = mock(classOf[WorkspaceClient])
    val mockClustersExt: ClustersExt = mock(classOf[ClustersExt])
    val mockClusterDetails: ClusterDetails = mock(classOf[ClusterDetails])
    val authConfig: AuthConfig = DefaultAuth(host = "https://example.databricks.com")
    val dbxConfig: DbxClusterConfig = DbxClusterConfig(authConfig)

    // Common setup
    when(mockDbxApi.getWorkspaceClient(authConfig)).thenReturn(mockWorkspaceClient)
    when(mockWorkspaceClient.clusters()).thenReturn(mockClustersExt)
    when(mockClustersExt.get(testClusterId)).thenReturn(mockClusterDetails)
    when(mockClusterDetails.getClusterName).thenReturn(testClusterName)
  }

  test("clusterId should return the provided cluster ID") {
    new TestFixture {
      val service = new DatabricksClusterService(dbxConfig, mockDbxApi, testClusterId)

      service.clusterId shouldBe testClusterId
    }
  }

  test("clusterName should return the cluster name from API") {
    new TestFixture {
      val service = new DatabricksClusterService(dbxConfig, mockDbxApi, testClusterId)

      service.clusterName shouldBe testClusterName
    }
  }

  test("getCurrentNodes should return current worker count") {
    new TestFixture {
      when(mockClusterDetails.getNumWorkers).thenReturn(5L)

      val service = new DatabricksClusterService(dbxConfig, mockDbxApi, testClusterId)

      service.getCurrentNodes shouldBe 5
    }
  }

  test("runResizeCommand should return DbxResizeSuccess on successful resize") {
    new TestFixture {
      val testWait: Wait[ClusterDetails, Void] = TestUtils.createMockWait()

      when(mockClusterDetails.getNumWorkers).thenReturn(3L)
      when(mockClustersExt.resize(any(classOf[ResizeCluster]))).thenReturn(testWait)

      val service = new DatabricksClusterService(dbxConfig, mockDbxApi, testClusterId)
      val result: DbxResizeOutcome = service.runResizeCommand(10)

      result shouldBe a[DbxResizeSuccess]
      result.isSuccessful shouldBe true
    }
  }

  test("runResizeCommand should return DbxResizeFailure on exception") {
    new TestFixture {
      val testException = new RuntimeException("Resize failed")

      when(mockClusterDetails.getNumWorkers).thenReturn(3L)
      when(mockClustersExt.resize(any(classOf[ResizeCluster]))).thenThrow(testException)

      val service = new DatabricksClusterService(dbxConfig, mockDbxApi, testClusterId)
      val result: DbxResizeOutcome = service.runResizeCommand(10)

      result shouldBe a[DbxResizeFailure]
      result.isSuccessful shouldBe false
      result.asInstanceOf[DbxResizeFailure].exception shouldBe testException
    }
  }
}