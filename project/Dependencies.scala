import sbt.*

object DepsVersion {
  val azureSecurityKeyvaultSecrets = "4.6.3"
  val azureIdentity = "1.10.0"
  val databricksApiSdk = "0.54.0"
  val databricksDbUtils = "0.0.6"
  val sparkSQL = "3.4.1"
  val scalaTest = "3.2.10"
  val mockitoScala = "1.17.14"
}

object Library {
  val azureSecurityKeyvaultSecrets = "com.azure" % "azure-security-keyvault-secrets" % DepsVersion.azureSecurityKeyvaultSecrets
  val azureIdentity = "com.azure" % "azure-identity" % DepsVersion.azureIdentity
  val databricksApiSdk = "com.databricks" % "databricks-sdk-java" % DepsVersion.databricksApiSdk
  val databricksDbUtils = "com.databricks" %% "dbutils-api" % DepsVersion.databricksDbUtils
  val sparkSQL = "org.apache.spark" %% "spark-sql" % DepsVersion.sparkSQL
  val scalaTest = "org.scalatest" %% "scalatest" % DepsVersion.scalaTest
  val mockitoScala = "org.mockito" %% "mockito-scala-scalatest" % DepsVersion.mockitoScala
}

object Dependencies {

  val databricksDeps: Seq[ModuleID] = Seq(
    Library.azureSecurityKeyvaultSecrets % Compile,
    Library.azureIdentity % Compile,
    Library.databricksApiSdk % Compile,
    Library.databricksDbUtils % Compile,
    Library.sparkSQL % Compile
  )

  val testDeps: Seq[ModuleID] = Seq(
    Library.scalaTest % Test,
    Library.mockitoScala % Test
  )

}