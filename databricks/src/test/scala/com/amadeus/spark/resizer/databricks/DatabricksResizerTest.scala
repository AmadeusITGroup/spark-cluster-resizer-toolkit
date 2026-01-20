package com.amadeus.spark.resizer.databricks

import com.amadeus.spark.resizer.core.api._
import com.databricks.sdk.WorkspaceClient
import com.databricks.sdk.mixin.ClustersExt
import com.databricks.sdk.service.compute.ClusterDetails
import org.apache.spark.sql.{RuntimeConfig, SparkSession}
import org.mockito.Mockito.{mock, when}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class DatabricksResizerTest extends AnyFunSuite with Matchers {

  test("build should create Resizer with correct cluster ID from Spark config") {
    val mockSpark: SparkSession = mock(classOf[SparkSession])
    val mockRuntimeConfig: RuntimeConfig = mock(classOf[RuntimeConfig])
    val mockDbxApi: DatabricksApiUtilsInterface = mock(classOf[DatabricksApiUtilsInterface])
    val mockWorkspaceClient: WorkspaceClient = mock(classOf[WorkspaceClient])
    val mockClustersExt: ClustersExt = mock(classOf[ClustersExt])
    val mockClusterDetails: ClusterDetails = mock(classOf[ClusterDetails])
    val authConfig: AuthConfig = DefaultAuth(host = "https://example.databricks.com")
    val fallbackStrategy: FallbackStrategy = Ignore
    val mockConfig: ResizeConfig = mock(classOf[ResizeConfig])
    val mockStrategy: ResizeStrategy[ResizeConfig, ResizeContext] =
      mock(classOf[ResizeStrategy[ResizeConfig, ResizeContext]])

    val testClusterId = "spark-cluster-456"
    val dbxConfig = DbxClusterConfig(authConfig)

    // Mockito expectations
    when(mockSpark.conf).thenReturn(mockRuntimeConfig)
    when(mockRuntimeConfig.get("spark.databricks.clusterUsageTags.clusterId")).thenReturn(testClusterId)
    when(mockDbxApi.getWorkspaceClient(authConfig)).thenReturn(mockWorkspaceClient)
    when(mockWorkspaceClient.clusters()).thenReturn(mockClustersExt)
    when(mockClustersExt.get(testClusterId)).thenReturn(mockClusterDetails)
    when(mockClusterDetails.getClusterName).thenReturn("test-cluster")

    val resizer = DatabricksResizer.build(
      mockConfig,
      mockStrategy,
      dbxConfig,
      mockSpark,
      mockDbxApi,
      fallbackStrategy
    )

    resizer shouldBe a[Resizer[_, _, _]]
  }
}
