package com.amadeus.spark.resizer.databricks

import com.databricks.sdk.WorkspaceClient
import com.databricks.sdk.core.DatabricksConfig
import org.apache.log4j.Logger

// ============================================================================
// Databricks API Utils Interface
// ============================================================================

/**
 * Interface defining the contract for Databricks API utility implementations.
 *
 * Implementations of this trait provide methods to create authenticated
 * [[WorkspaceClient]] instances for interacting with the Databricks API.
 */
trait DatabricksApiUtilsInterface {

  /**
   * Creates a Databricks WorkspaceClient with the specified authentication configuration.
   *
   * @param authConfig The authentication configuration to use for the client
   * @return A configured [[WorkspaceClient]] ready for API calls
   */
  def getWorkspaceClient(authConfig: AuthConfig): WorkspaceClient
}

// ============================================================================
// Authentication Configuration Types
// ============================================================================

/**
 * Sealed trait representing the various authentication methods supported by Databricks.
 *
 * This is a sum type with the following authentication options:
 * - [[TokenAuth]]: Personal Access Token authentication
 * - [[BasicAuth]]: Username/password authentication
 * - [[OAuth2Auth]]: OAuth 2.0 client credentials authentication
 * - [[AzureServicePrincipalAuth]]: Azure Active Directory service principal authentication
 * - [[GoogleServiceAccountAuth]]: Google Cloud service account authentication
 * - [[ProfileAuth]]: Databricks CLI profile-based authentication
 * - [[DefaultAuth]]: Default credential chain authentication
 *
 * @see [[https://docs.databricks.com/dev-tools/auth.html Databricks Authentication Documentation]]
 */
sealed trait AuthConfig

/**
 * Authentication using a Databricks Personal Access Token (PAT).
 *
 * This is the simplest authentication method, suitable for development
 * and testing scenarios.
 *
 * @param token The Databricks Personal Access Token
 * @param host The Databricks workspace URL (e.g., "https://adb-xxx.azuredatabricks.net")
 * @see [[https://docs.databricks.com/dev-tools/auth.html#personal-access-tokens PAT Documentation]]
 */
case class TokenAuth(token: String, host: String) extends AuthConfig

/**
 * Authentication using username and password credentials.
 *
 * Note: This method is generally discouraged in favor of more secure
 * authentication methods like OAuth2 or service principals.
 *
 * @param username The Databricks username
 * @param password The Databricks password
 * @param host The Databricks workspace URL
 */
case class BasicAuth(username: String, password: String, host: String) extends AuthConfig

/**
 * Authentication using OAuth 2.0 client credentials flow.
 *
 * This method is suitable for machine-to-machine authentication
 * using service principals or OAuth applications.
 *
 * @param clientId The OAuth client ID
 * @param clientSecret The OAuth client secret
 * @param host The Databricks workspace URL
 * @see [[https://docs.databricks.com/dev-tools/auth.html#oauth-m2m OAuth M2M Documentation]]
 */
case class OAuth2Auth(clientId: String, clientSecret: String, host: String) extends AuthConfig

/**
 * Authentication using Azure Active Directory service principal.
 *
 * This is the recommended authentication method for Azure Databricks
 * in production environments, providing enterprise-grade security.
 *
 * @param clientId The Azure AD application (client) ID
 * @param clientSecret The Azure AD client secret
 * @param tenantId The Azure AD tenant ID
 * @param host The Azure Databricks workspace URL
 * @see [[https://docs.databricks.com/dev-tools/auth.html#azure-service-principal Azure SP Documentation]]
 */
case class AzureServicePrincipalAuth(clientId: String, clientSecret: String, tenantId: String, host: String)
    extends AuthConfig

/**
 * Authentication using Google Cloud service account credentials.
 *
 * This method is used for Google Cloud Databricks (GCP) workspaces,
 * authenticating via service account JSON credentials.
 *
 * @param host The GCP Databricks workspace URL
 * @param credentialsJson The Google Cloud service account credentials in JSON format
 * @see [[https://docs.databricks.com/dev-tools/auth.html#google-service-account GCP SA Documentation]]
 */
case class GoogleServiceAccountAuth(host: String, credentialsJson: String) extends AuthConfig

/**
 * Authentication using a Databricks CLI configuration profile.
 *
 * This method reads credentials from the ~/.databrickscfg file,
 * useful for local development with multiple workspace configurations.
 *
 * @param profileName The name of the profile in the Databricks CLI configuration
 * @param host The Databricks workspace URL
 * @see [[https://docs.databricks.com/dev-tools/cli/index.html#connection-profiles CLI Profiles Documentation]]
 */
case class ProfileAuth(profileName: String, host: String) extends AuthConfig

/**
 * Authentication using the default credential chain.
 *
 * This method relies on the Databricks SDK's default credential discovery,
 * which checks environment variables, configuration files, and managed identities.
 *
 * @param host The Databricks workspace URL
 */
case class DefaultAuth(host: String) extends AuthConfig

// ============================================================================
// Base Databricks API Utils Implementation
// ============================================================================

/**
 * Base trait providing common Databricks API utility functionality.
 *
 * This trait implements [[DatabricksApiUtilsInterface]] and provides a
 * factory method for creating [[WorkspaceClient]] instances with various
 * authentication configurations.
 */
trait BaseDatabricksApiUtils extends DatabricksApiUtilsInterface {
  lazy val logger: Logger = Logger.getLogger(getClass.getName)

  /**
   * Creates a Databricks WorkspaceClient configured with the specified authentication.
   *
   * This method supports multiple authentication strategies through pattern matching
   * on the [[AuthConfig]] sealed trait. Each authentication type maps to the
   * corresponding Databricks SDK configuration methods.
   *
   * @param authConfig The authentication configuration specifying how to authenticate.
   *                   Can be one of: [[TokenAuth]], [[BasicAuth]], [[OAuth2Auth]],
   *                   [[AzureServicePrincipalAuth]], [[GoogleServiceAccountAuth]],
   *                   [[ProfileAuth]], or [[DefaultAuth]]
   * @return A fully configured [[WorkspaceClient]] ready to make API calls
   * @throws com.databricks.sdk.core.DatabricksException if authentication fails
   */
  override def getWorkspaceClient(authConfig: AuthConfig): WorkspaceClient = {
    // Log the authentication type being used (without sensitive details)
    logger.info(s"Creating WorkspaceClient with ${authConfig.getClass.getSimpleName}")

    val config = authConfig match {
      // Personal Access Token authentication
      case TokenAuth(token, host) =>
        new DatabricksConfig()
          .setHost(host)
          .setToken(token)

      // Username/password authentication
      case BasicAuth(username, password, host) =>
        new DatabricksConfig()
          .setHost(host)
          .setUsername(username)
          .setPassword(password)

      // OAuth 2.0 client credentials authentication
      case OAuth2Auth(clientId, clientSecret, host) =>
        new DatabricksConfig()
          .setHost(host)
          .setClientId(clientId)
          .setClientSecret(clientSecret)

      // Azure AD service principal authentication
      case AzureServicePrincipalAuth(clientId, clientSecret, tenantId, host) =>
        new DatabricksConfig()
          .setHost(host)
          .setAzureClientId(clientId)
          .setAzureClientSecret(clientSecret)
          .setAzureTenantId(tenantId)

      // Google Cloud service account authentication
      case GoogleServiceAccountAuth(host, credentialsJson) =>
        new DatabricksConfig()
          .setHost(host)
          .setGoogleCredentials(credentialsJson)

      // Databricks CLI profile authentication
      case ProfileAuth(profileName, host) =>
        new DatabricksConfig()
          .setHost(host)
          .setProfile(profileName)

      // Default credential chain authentication
      case DefaultAuth(host) =>
        new DatabricksConfig()
          .setHost(host)
    }

    // Create and return the WorkspaceClient with the configured authentication
    new WorkspaceClient(config)
  }
}

/**
 * Object providing Databricks API utility methods.
 */
object DatabricksApiUtils extends BaseDatabricksApiUtils
