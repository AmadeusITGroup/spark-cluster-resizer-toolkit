package com.amadeus.spark.resizer.databricks

import com.azure.identity.DefaultAzureCredential
import com.azure.security.keyvault.secrets.SecretClientBuilder
import com.databricks.dbutils_v1.{DBUtilsHolder, DBUtilsV1}
import org.apache.log4j.Logger

/**
 * Utility object for retrieving secrets from various secrets backends.
 *
 * The supported backends include:
 * - Databricks secret scopes
 * - Azure Key Vault
 */
object KeyVaultUtils {
  lazy val logger: Logger = Logger.getLogger(getClass.getName)

  /**
   * Retrieves a client ID and secret pair from a Databricks secret scope.
   *
   * This method uses Databricks' built-in secret management system (DBUtils)
   * to fetch secrets stored in a specified scope. This is the preferred method
   * when running within a Databricks environment.
   *
   * @param scopeName The name of the Databricks secret scope containing the secrets
   * @param idKey The key name for the client ID secret within the scope
   * @param secretKey The key name for the client secret within the scope
   * @return A tuple containing (clientId, clientSecret)
   * @throws Exception if the secret keys don't exist in the specified scope
   * @see [[https://docs.databricks.com/security/secrets/index.html Databricks Secrets Documentation]]
   */
  def getFromDatabricksSecrets(scopeName: String, idKey: String, secretKey: String): (String, String) = {
    val dbutils: DBUtilsV1 = DBUtilsHolder.dbutils

    val id = dbutils.secrets.get(scope = scopeName, key = idKey)
    val secret = dbutils.secrets.get(scope = scopeName, key = secretKey)

    logger.debug(s"Retrieved client ID from Databricks secrets: $id")
    logger.debug(s"Retrieved client secret from Databricks secrets: ${secret.take(4)}****")

    (id, secret)
  }

  /**
   * Retrieves a client ID and secret pair directly from Azure Key Vault.
   *
   * This method connects to Azure Key Vault using the provided Azure credentials
   * and retrieves the specified secrets. Use this method when accessing secrets
   * from outside Databricks or when direct Azure Key Vault access is required.
   *
   * @param credential The Azure credential used to authenticate with Key Vault.
   *                   Typically obtained from [[com.azure.identity.DefaultAzureCredentialBuilder]]
   * @param keyVaultUrl The URL of the Azure Key Vault (e.g., "https://my-vault.vault.azure.net")
   * @param secretId The name of the secret containing the client ID in Key Vault
   * @param secretKey The name of the secret containing the client secret in Key Vault
   * @return A tuple containing (clientId, clientSecret)
   * @throws com.azure.core.exception.ResourceNotFoundException if the secret names don't exist
   * @throws com.azure.core.exception.HttpResponseException if authentication or access fails
   * @see [[https://docs.microsoft.com/en-us/azure/key-vault/ Azure Key Vault Documentation]]
   */
  def getFromAzureKeyVault(
    credential: DefaultAzureCredential,
    keyVaultUrl: String,
    secretId: String,
    secretKey: String
  ): (String, String) = {
    val secretClient = new SecretClientBuilder()
      .vaultUrl(keyVaultUrl)
      .credential(credential)
      .buildClient()

    val id = secretClient.getSecret(secretId).getValue
    val secret = secretClient.getSecret(secretKey).getValue

    logger.debug(s"Retrieved client ID from Azure Key Vault: $id")
    logger.debug(s"Retrieved client secret from Azure Key Vault: ${secret.take(4)}****")

    (id, secret)
  }

}
