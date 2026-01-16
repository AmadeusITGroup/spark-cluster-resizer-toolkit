ThisBuild / scalaVersion := "2.12.15"

// Publishing settings
inThisBuild(List(
  organization := "io.github.amadeusitgroup",
  homepage := Some(url("https://github.com/AmadeusITGroup/spark-cluster-resizer-toolkit")),
  licenses := List("Apache-2.0" -> url("http://www.apache.org/licenses/LICENSE-2.0")),
  versionScheme := Some("semver-spec"),
  developers := List(
    Developer("kasper189", "Davide SANAPO", "davide.sanapo@amadeus.com", url("https://www.linkedin.com/in/davidesanapo")),
    Developer("generoso", "Generoso PAGANO", "generoso.pagano@amadeus.com", url("https://www.linkedin.com/in/generoso-pagano-b4244230/")),
    Developer("anzdani", "Daniele ANNUZZI", "daniele.annuzzi@amadeus.com", url("https://www.linkedin.com/in/danieleannuzzi/"))
  )
))

val commonSettings = Seq(
  Compile / javacOptions ++= Seq("-source", "1.8", "-target", "1.8"),
  scalacOptions ++= Seq(
    "-Ypartial-unification",
    "-deprecation",
    "-feature",
    "-encoding",
    "UTF-8",
    "-target:jvm-1.8"
  )
)

val testSettings = Seq(
  libraryDependencies ++= Dependencies.testDeps,
  Test / scalacOptions ++= Seq("-Yrangepos"),
  Test / parallelExecution := false, // Necessary for tests using Spark
  Test / fork := true, // Allow to have specific memory settings for running tests with Spark
  Test / javaOptions ++= Seq(), // don't set it up, will be ignored as test are run in forked JVMs, use .sbtopts instead
  Test / testOptions += Tests.Argument(TestFrameworks.ScalaTest, "-oD", "-u", "target/test-reports")
)

lazy val root = (project in file("."))
  .settings(
    name := "spark-cluster-resizer-toolkit",
    publish / skip := true, // root not published
    commonSettings,
    testSettings
  )
  .aggregate(core, databricks)

lazy val core = (project in file("core"))
  .settings(
    name := "spark-cluster-resizer-toolkit-core",
    Test / fork := true,
    Test / parallelExecution := false,
    libraryDependencies ++= Dependencies.testDeps,
    scalacOptions ++= Seq(
      "-deprecation",
      "-feature",
      "-unchecked",
      "-Xlint"
    )
  )

lazy val databricks = (project in file("databricks"))
  .settings(
    name := "spark-cluster-resizer-toolkit-databricks",
    Test / fork := true,
    Test / parallelExecution := false,
    libraryDependencies ++= Dependencies.databricksDeps ++ Dependencies.testDeps,
    coverageExcludedFiles := ".*BaseDatabricksApiUtils.*;.*KeyVaultUtils.*"
  )
  .dependsOn(core)
