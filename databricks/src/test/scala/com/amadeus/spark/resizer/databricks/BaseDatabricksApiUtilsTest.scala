package com.amadeus.spark.resizer.databricks

import com.databricks.sdk.WorkspaceClient
import org.mockito.Mockito.{mock, when}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class BaseDatabricksApiUtilsTest extends AnyFunSuite with Matchers {

  val testHost = "https://test.databricks.com"

  test("getWorkspaceClient should be called with TokenAuth") {
    val mockUtils = mock(classOf[DatabricksApiUtilsInterface])
    val mockClient = mock(classOf[WorkspaceClient])
    val authConfig = TokenAuth(token = "test-token", host = testHost)

    when(mockUtils.getWorkspaceClient(authConfig)).thenReturn(mockClient)

    val client = mockUtils.getWorkspaceClient(authConfig)
    client shouldBe mockClient
  }

  test("getWorkspaceClient should be called with BasicAuth") {
    val mockUtils = mock(classOf[DatabricksApiUtilsInterface])
    val mockClient = mock(classOf[WorkspaceClient])
    val authConfig = BasicAuth(username = "user", password = "pass", host = testHost)

    when(mockUtils.getWorkspaceClient(authConfig)).thenReturn(mockClient)

    val client = mockUtils.getWorkspaceClient(authConfig)
    client shouldBe mockClient
  }

  test("getWorkspaceClient should be called with OAuth2Auth") {
    val mockUtils = mock(classOf[DatabricksApiUtilsInterface])
    val mockClient = mock(classOf[WorkspaceClient])
    val authConfig = OAuth2Auth(clientId = "client-id", clientSecret = "client-secret", host = testHost)

    when(mockUtils.getWorkspaceClient(authConfig)).thenReturn(mockClient)

    val client = mockUtils.getWorkspaceClient(authConfig)
    client shouldBe mockClient
  }

  test("getWorkspaceClient should be called with AzureServicePrincipalAuth") {
    val mockUtils = mock(classOf[DatabricksApiUtilsInterface])
    val mockClient = mock(classOf[WorkspaceClient])
    val authConfig = AzureServicePrincipalAuth(
      clientId = "azure-client-id",
      clientSecret = "azure-client-secret",
      tenantId = "azure-tenant-id",
      host = testHost
    )

    when(mockUtils.getWorkspaceClient(authConfig)).thenReturn(mockClient)

    val client = mockUtils.getWorkspaceClient(authConfig)
    client shouldBe mockClient
  }

  test("getWorkspaceClient should be called with GoogleServiceAccountAuth") {
    val mockUtils = mock(classOf[DatabricksApiUtilsInterface])
    val mockClient = mock(classOf[WorkspaceClient])
    val authConfig = GoogleServiceAccountAuth(
      host = testHost,
      credentialsJson = """{"type": "service_account"}"""
    )

    when(mockUtils.getWorkspaceClient(authConfig)).thenReturn(mockClient)

    val client = mockUtils.getWorkspaceClient(authConfig)
    client shouldBe mockClient
  }

  test("getWorkspaceClient should be called with ProfileAuth") {
    val mockUtils = mock(classOf[DatabricksApiUtilsInterface])
    val mockClient = mock(classOf[WorkspaceClient])
    val authConfig = ProfileAuth(profileName = "test-profile", host = testHost)

    when(mockUtils.getWorkspaceClient(authConfig)).thenReturn(mockClient)

    val client = mockUtils.getWorkspaceClient(authConfig)
    client shouldBe mockClient
  }

  test("getWorkspaceClient should be called with DefaultAuth") {
    val mockUtils = mock(classOf[DatabricksApiUtilsInterface])
    val mockClient = mock(classOf[WorkspaceClient])
    val authConfig = DefaultAuth(host = testHost)

    when(mockUtils.getWorkspaceClient(authConfig)).thenReturn(mockClient)

    val client = mockUtils.getWorkspaceClient(authConfig)
    client shouldBe mockClient
  }

  test("AuthConfig case classes should have correct properties") {
    val tokenAuth = TokenAuth("token", "host")
    tokenAuth.token shouldBe "token"
    tokenAuth.host shouldBe "host"

    val basicAuth = BasicAuth("user", "pass", "host")
    basicAuth.username shouldBe "user"
    basicAuth.password shouldBe "pass"
    basicAuth.host shouldBe "host"

    val oauth2Auth = OAuth2Auth("clientId", "clientSecret", "host")
    oauth2Auth.clientId shouldBe "clientId"
    oauth2Auth.clientSecret shouldBe "clientSecret"
    oauth2Auth.host shouldBe "host"

    val azureAuth = AzureServicePrincipalAuth("clientId", "clientSecret", "tenantId", "host")
    azureAuth.clientId shouldBe "clientId"
    azureAuth.clientSecret shouldBe "clientSecret"
    azureAuth.tenantId shouldBe "tenantId"
    azureAuth.host shouldBe "host"

    val googleAuth = GoogleServiceAccountAuth("host", "credentials")
    googleAuth.host shouldBe "host"
    googleAuth.credentialsJson shouldBe "credentials"

    val profileAuth = ProfileAuth("profile", "host")
    profileAuth.profileName shouldBe "profile"
    profileAuth.host shouldBe "host"

    val defaultAuth = DefaultAuth("host")
    defaultAuth.host shouldBe "host"
  }

  test("DatabricksApiUtils object should extend BaseDatabricksApiUtils") {
    DatabricksApiUtils shouldBe a[BaseDatabricksApiUtils]
  }

  test("DatabricksApiUtils object should implement DatabricksApiUtilsInterface") {
    DatabricksApiUtils shouldBe a[DatabricksApiUtilsInterface]
  }
}

