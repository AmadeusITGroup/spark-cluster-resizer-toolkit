# Cluster Resizer Toolkit for Apache Spark

[![License](http://img.shields.io/:license-Apache%202-brightgreen.svg)](http://www.apache.org/licenses/LICENSE-2.0.txt)
[![Build](https://github.com/AmadeusITGroup/spark-cluster-resizer-toolkit/actions/workflows/build.yml/badge.svg)](https://github.com/AmadeusITGroup/spark-cluster-resizer-toolkit/actions/workflows/build.yml)
[![codecov](https://codecov.io/gh/AmadeusITGroup/spark-cluster-resizer-toolkit/graph/badge.svg?token=t7FvviGBbU)](https://codecov.io/gh/AmadeusITGroup/spark-cluster-resizer-toolkit)

A flexible toolkit for dynamically resizing Apache Spark clusters at runtime.
This library provides a pluggable architecture that allows you to define custom resize strategies
and integrate with various cloud providers.

## Overview

The Cluster Resizer Toolkit enables Spark applications to dynamically resize their underlying compute clusters
based on workload requirements. Key features include:

- **Pluggable Strategy Pattern**: Define custom logic to determine when and how to resize clusters
- **Multiple Authentication Methods**: Support for various authentication mechanisms (tokens, OAuth2, service principals, etc.)
- **Configurable Fallback Behavior**: Handle resize failures gracefully with ignore, fail-fast, or retry strategies
- **Cloud Provider Abstraction**: Currently supports Databricks, with architecture designed for easy extension

## Architecture

The toolkit is organized into two main modules:

### Core Module

#### API Package

The `api` package (`com.amadeus.spark.resizer.core.api`) contains the core abstractions that define the resizing framework.
These are platform-agnostic interfaces that can be implemented for any cloud provider.

The central abstraction is the `Resizer` which orchestrates the resize process by combining a `ResizeStrategy`
(with its corresponding `ResizeConfig`) and a `ClusterService`. Its `resize` method takes a `ResizeContext`
and returns a `ResizeAnswer` containing the `ResizeDecision` (either `DoResize` or `DontResize`) and an
optional `ResizeOutcome`, while handling failures according to the configured `FallbackStrategy`.

##### Core Traits and Classes

| Abstraction | Description |
|-------------|-------------|
| `ClusterService[O]` | Interface for interacting with cluster infrastructure. Provides methods to get current node count and execute resize commands. |
| `ClusterConfig` | Marker trait for cluster-specific configuration such as connection details, authentication, and cluster limits. |
| `ResizeStrategy[T, K]` | Interface for implementing resize decision logic. Takes a config and context, returns a resize decision. |
| `ResizeConfig` | Marker trait for strategy-specific configuration. |
| `ResizeContext` | Marker trait for runtime context passed to the strategy (e.g., job name, workload info). |
| `ResizeOutcome` | Represents the result of a resize operation, including success/failure status. |
| `ResizeDecision` | Sealed trait with two cases: `DoResize(numWorkers, reason)` or `DontResize(reason)`. |
| `ResizeAnswer` | The result of a resize operation, containing the decision and optional outcome. |
| `Resizer[C, K, O]` | The main orchestrator class that coordinates the resize strategy and cluster service. |
| `FallbackStrategy` | Sealed trait defining how to handle resize failures: `Ignore`, `FailFast`, or `RepeatAttempts`. |

##### Fallback Strategies

The toolkit supports three fallback behaviors when a resize operation fails:

| Strategy | Behavior |
|----------|----------|
| `Ignore` | Log the failure and continue execution |
| `FailFast` | Throw a `RuntimeException` immediately |
| `RepeatAttempts(attempts, delaySeconds)` | Retry the operation with configurable attempts and delay |


#### Strategy Package

The `strategy` package (`com.amadeus.spark.resizer.core.strategy`) includes example implementations of generic resize
strategies, that don't depend on any specific cloud provider.

##### SimpleStrategy
`SimpleStrategy` is a basic implementation of `ResizeStrategy` that resizes the cluster
based on predefined worker counts for specific job names.

### Databricks Module

The `databricks` package (`com.amadeus.spark.resizer.databricks`) provides a complete implementation or a resizer
for Databricks clusters.

#### Components

| Component | Description |
|-----------|-------------|
| `DatabricksResizer` | Factory object to build a configured `Resizer` for Databricks. Automatically extracts cluster ID from Spark configuration. |
| `DatabricksClusterService` | Implementation of `ClusterService` that uses the Databricks SDK to resize clusters. |
| `DatabricksApiUtils` | Utility for creating authenticated `WorkspaceClient` instances with various authentication methods. |
| `KeyVaultUtils` | Helper for retrieving secrets. |

#### Authentication Types

The package supports multiple authentication methods via `AuthConfig`:

| Auth Type | Use Case |
|-----------|----------|
| `DefaultAuth` | Use environment-based authentication |
| `TokenAuth` | Personal access token |
| `BasicAuth` | Username/password authentication |
| `OAuth2Auth` | OAuth2 client credentials |
| `AzureServicePrincipalAuth` | Azure service principal |
| `GoogleServiceAccountAuth` | Google Cloud service account |
| `ProfileAuth` | Databricks CLI profile |

#### Resize Outcomes

| Outcome | Description |
|---------|-------------|
| `DbxResizeSuccess` | Contains the `Wait[ClusterDetails, Void]` object for tracking progress |
| `DbxResizeFailure` | Contains the exception that caused the failure |


## User Guide

### Installation

Add the following dependency to your `build.sbt` (change the version, using the latest release: ![GitHub Release](https://img.shields.io/github/v/release/AmadeusITGroup/spark-cluster-resizer-toolkit))

```scala
libraryDependencies += "io.github.amadeusitgroup" %% "spark-cluster-resizer-toolkit-core"       % "0.0.1"
libraryDependencies += "io.github.amadeusitgroup" %% "spark-cluster-resizer-toolkit-databricks" % "0.0.1"
```

### Quick Start

Here's a complete example showing how to use the toolkit in a Spark application with the built-in `SimpleStrategy`.

```scala
import com.amadeus.spark.resizer.core.api._
import com.amadeus.spark.resizer.core.strategy._
import com.amadeus.spark.resizer.databricks._
import org.apache.spark.sql.SparkSession

object MySparkApp {

  def main(args: Array[String]): Unit = {
    // Initialize SparkSession
    val spark = SparkSession
      .builder()
      .appName("Basic Spark Application")
      .master("local[*]") // Use local mode with all available cores
      .getOrCreate()

    try {
      // Example operation: Create a DataFrame and perform a transformation
      val data = Seq(1, 2, 3, 4, 5)
      val df = spark.createDataFrame(data.map(Tuple1(_))).toDF("number")

      val dbxConfig = DbxClusterConfig(
        authConfig = DefaultAuth(
          host = "https://adb-1234567890123456.7.azuredatabricks.net"
        )
      )

      val resizeStrategy = new SimpleStrategy()

      val dbxResizer = DatabricksResizer.build(
        config = SimpleResizeConfig(
          Map(
            "readData" -> 3,
            "processData" -> 5,
            "writeData" -> 2
          )
        ),
        strategy = resizeStrategy,
        dbxConfig = dbxConfig,
        spark,
        dbx = DatabricksApiUtils,
        fallbackStrategy = Ignore
      )

      // Do the resize for the specific job
      val out: ResizeAnswer = dbxResizer.resize(SimpleResizeContext("processData"))

      // Perform a simple transformation and show the result
      val transformedDf = df.withColumn("squared", df("number") * df("number"))
      transformedDf.show()
    } finally {
      // Stop the SparkSession
      spark.stop()
    }
  }

}
```

## Contributor Guide

### Development Setup

1. **Prerequisites**:
    - Java 8 or higher
    - Scala 2.12.15
    - SBT 1.x

2. **Clone the repository**:
   ```bash
   git clone <repository-url>
   cd spark-cluster-resizer-toolkit
   ```

3. **Compile the project**:
   ```bash
   sbt compile
   ```

4. **Run tests**:
   ```bash
   sbt test
   ```

5. **Run tests with coverage**:
   ```bash
   sbt coverage test coverageReport
   ```

### Adding a New Resize Strategy

To create a custom resize strategy, implement the `ResizeStrategy` trait,
plus corresponding `ResizeConfig` and `ResizeContext` classes.

See the `SimpleStrategy` implementation for reference.

### Adding a New Cloud Provider

To add support for a new cloud provider (e.g., AWS EMR, Google Dataproc), create a new module that implements the following abstractions:

- **`ResizeOutcome`**: Define provider-specific outcome types (success/failure cases) that extend this marker trait
- **`ClusterConfig`**: Configuration specific to your cloud provider (authentication, connection settings, etc.)
- **`ClusterService`**: Implementation that interacts with your provider's API to get current cluster state and execute resize commands
- **Builder object**: Factory for creating configured `Resizer` instances with your provider-specific implementations

See the `DatabricksClusterService` implementation for reference.

## License

See [LICENSE.md](LICENSE.md) for details.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for guidelines on how to contribute to this project.

## Releasing

To release a new version of this project, see [this](RELEASING.md).
