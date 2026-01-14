package com.amadeus.spark.resizer.databricks

import com.databricks.sdk.service.compute.ClusterDetails
import com.databricks.sdk.support.Wait
import org.mockito.ArgumentMatchers.any
import org.mockito.Mockito.{mock, when}

object TestUtils {

  /**
   * Helper to create a mock Wait instance for Databricks cluster operations.
   * The Wait object is configured to return itself when onProgress is called,
   * simulating the fluent API pattern used by the Databricks SDK.
   */
  def createMockWait(): Wait[ClusterDetails, Void] = {
    val mockWait = mock(classOf[Wait[ClusterDetails, Void]])
    when(mockWait.onProgress(any())).thenReturn(mockWait)
    mockWait
  }
}

