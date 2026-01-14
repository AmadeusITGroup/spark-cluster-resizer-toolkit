package com.amadeus.spark.resizer.core.api

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class ResizerTest extends AnyFunSuite with Matchers {

  // Test implementations of abstract types
  case class TestResizeOutcome(success: Boolean) extends ResizeOutcome {
    override def isSuccessful: Boolean = success
  }

  case class TestResizeConfig(maxWorkers: Int) extends ResizeConfig

  case class TestResizeContext(currentLoad: Double) extends ResizeContext

  class TestClusterService(
    override val clusterId: String,
    override val clusterName: String,
    currentNodes: Int,
    resizeOutcome: TestResizeOutcome
  ) extends ClusterService[TestResizeOutcome] {
    var resizeCallCount: Int = 0
    var lastRequestedNodes: Int = 0

    override def getCurrentNodes: Int = currentNodes

    override def runResizeCommand(nodes: Int): TestResizeOutcome = {
      resizeCallCount += 1
      lastRequestedNodes = nodes
      resizeOutcome
    }
  }

  class TestResizeStrategy(decision: ResizeDecision) extends ResizeStrategy[TestResizeConfig, TestResizeContext] {
    override def name: String = "TestStrategy"
    override def decide(config: TestResizeConfig, context: TestResizeContext): ResizeDecision = decision
  }

  // Tests for ResizeDecision sealed trait
  test("DoResize should hold number of workers and reason") {
    val decision = DoResize(numWorkers = 10, reason = "High load detected")
    decision.numWorkers shouldBe 10
    decision.reason shouldBe "High load detected"
  }

  test("DontResize should hold reason") {
    val decision = DontResize(reason = "Load is stable")
    decision.reason shouldBe "Load is stable"
  }

  // Tests for FallbackStrategy
  test("Ignore fallback strategy should be a valid FallbackStrategy") {
    val strategy: FallbackStrategy = Ignore
    strategy shouldBe Ignore
  }

  test("FailFast fallback strategy should be a valid FallbackStrategy") {
    val strategy: FallbackStrategy = FailFast
    strategy shouldBe FailFast
  }

  test("RepeatAttempts should hold attempts and delay") {
    val strategy = RepeatAttempts(attempts = 3, delaySeconds = 5)
    strategy.attempts shouldBe 3
    strategy.delaySeconds shouldBe 5
  }

  // Tests for ResizeAnswer
  test("ResizeAnswer should hold decision and outcome") {
    val decision = DoResize(5, "test")
    val outcome = TestResizeOutcome(success = true)
    val answer = ResizeAnswer(decision, Some(outcome))

    answer.decision shouldBe decision
    answer.outcome shouldBe Some(outcome)
  }

  test("ResizeAnswer with no outcome should have None") {
    val decision = DontResize("no resize needed")
    val answer = ResizeAnswer(decision, None)

    answer.decision shouldBe decision
    answer.outcome shouldBe None
  }

  // Tests for Resizer class - DoResize scenarios
  test("Resizer should execute resize command when decision is DoResize and outcome is successful") {
    val config = TestResizeConfig(maxWorkers = 20)
    val context = TestResizeContext(currentLoad = 0.8)
    val outcome = TestResizeOutcome(success = true)
    val clusterService = new TestClusterService("cluster-1", "test-cluster", 5, outcome)
    val strategy = new TestResizeStrategy(DoResize(10, "Scaling up"))

    val resizer = new Resizer(config, strategy, clusterService, Ignore)
    val answer = resizer.resize(context)

    answer.decision shouldBe DoResize(10, "Scaling up")
    answer.outcome shouldBe Some(outcome)
    clusterService.resizeCallCount shouldBe 1
    clusterService.lastRequestedNodes shouldBe 10
  }

  test("Resizer should return outcome when DoResize fails with Ignore fallback") {
    val config = TestResizeConfig(maxWorkers = 20)
    val context = TestResizeContext(currentLoad = 0.8)
    val outcome = TestResizeOutcome(success = false)
    val clusterService = new TestClusterService("cluster-1", "test-cluster", 5, outcome)
    val strategy = new TestResizeStrategy(DoResize(10, "Scaling up"))

    val resizer = new Resizer(config, strategy, clusterService, Ignore)
    val answer = resizer.resize(context)

    answer.decision shouldBe DoResize(10, "Scaling up")
    answer.outcome shouldBe Some(outcome)
    clusterService.resizeCallCount shouldBe 1
  }

  test("Resizer should throw RuntimeException when DoResize fails with FailFast fallback") {
    val config = TestResizeConfig(maxWorkers = 20)
    val context = TestResizeContext(currentLoad = 0.8)
    val outcome = TestResizeOutcome(success = false)
    val clusterService = new TestClusterService("cluster-1", "test-cluster", 5, outcome)
    val strategy = new TestResizeStrategy(DoResize(10, "Scaling up"))

    val resizer = new Resizer(config, strategy, clusterService, FailFast)

    val exception = intercept[RuntimeException] {
      resizer.resize(context)
    }
    exception.getMessage should include("cluster-1")
    exception.getMessage should include("test-cluster")
    clusterService.resizeCallCount shouldBe 1
  }

  test("Resizer should retry when DoResize fails with RepeatAttempts fallback") {
    val config = TestResizeConfig(maxWorkers = 20)
    val context = TestResizeContext(currentLoad = 0.8)
    val outcome = TestResizeOutcome(success = false)
    val clusterService = new TestClusterService("cluster-1", "test-cluster", 5, outcome)
    val strategy = new TestResizeStrategy(DoResize(10, "Scaling up"))

    // Using 0 delay to speed up tests
    val resizer = new Resizer(config, strategy, clusterService, RepeatAttempts(attempts = 2, delaySeconds = 0))
    val answer = resizer.resize(context)

    answer.decision shouldBe DoResize(10, "Scaling up")
    answer.outcome.get.isSuccessful shouldBe false
    // Initial call + 1 retry call (retry function only executes block once at the end)
    clusterService.resizeCallCount shouldBe 2
  }

  // Tests for Resizer class - DontResize scenarios
  test("Resizer should not execute resize command when decision is DontResize") {
    val config = TestResizeConfig(maxWorkers = 20)
    val context = TestResizeContext(currentLoad = 0.2)
    val outcome = TestResizeOutcome(success = true)
    val clusterService = new TestClusterService("cluster-1", "test-cluster", 5, outcome)
    val strategy = new TestResizeStrategy(DontResize("Load is low"))

    val resizer = new Resizer(config, strategy, clusterService, Ignore)
    val answer = resizer.resize(context)

    answer.decision shouldBe DontResize("Load is low")
    answer.outcome shouldBe None
    clusterService.resizeCallCount shouldBe 0
  }

  test("Resizer should return None outcome for DontResize regardless of fallback strategy") {
    val config = TestResizeConfig(maxWorkers = 20)
    val context = TestResizeContext(currentLoad = 0.2)
    val outcome = TestResizeOutcome(success = true)
    val clusterService = new TestClusterService("cluster-1", "test-cluster", 5, outcome)
    val strategy = new TestResizeStrategy(DontResize("Stable load"))

    val resizerIgnore = new Resizer(config, strategy, clusterService, Ignore)
    val resizerFailFast = new Resizer(config, strategy, clusterService, FailFast)
    val resizerRetry = new Resizer(config, strategy, clusterService, RepeatAttempts(3, 1))

    resizerIgnore.resize(context).outcome shouldBe None
    resizerFailFast.resize(context).outcome shouldBe None
    resizerRetry.resize(context).outcome shouldBe None
  }

  // Tests for ClusterService trait
  test("ClusterService implementation should provide cluster info and resize capability") {
    val outcome = TestResizeOutcome(success = true)
    val clusterService = new TestClusterService("cluster-123", "my-cluster", 10, outcome)

    clusterService.clusterId shouldBe "cluster-123"
    clusterService.clusterName shouldBe "my-cluster"
    clusterService.getCurrentNodes shouldBe 10
    clusterService.runResizeCommand(15) shouldBe outcome
    clusterService.lastRequestedNodes shouldBe 15
  }

  // Tests for ResizeStrategy trait
  test("ResizeStrategy implementation should provide name and decision") {
    val strategy = new TestResizeStrategy(DoResize(5, "test reason"))
    val config = TestResizeConfig(maxWorkers = 10)
    val context = TestResizeContext(currentLoad = 0.5)

    strategy.name shouldBe "TestStrategy"
    strategy.decide(config, context) shouldBe DoResize(5, "test reason")
  }

  // Tests for ResizeOutcome trait
  test("ResizeOutcome should correctly report success status") {
    val successOutcome = TestResizeOutcome(success = true)
    val failOutcome = TestResizeOutcome(success = false)

    successOutcome.isSuccessful shouldBe true
    failOutcome.isSuccessful shouldBe false
  }

  // Edge cases
  test("Resizer should handle zero workers in DoResize") {
    val config = TestResizeConfig(maxWorkers = 20)
    val context = TestResizeContext(currentLoad = 0.0)
    val outcome = TestResizeOutcome(success = true)
    val clusterService = new TestClusterService("cluster-1", "test-cluster", 5, outcome)
    val strategy = new TestResizeStrategy(DoResize(0, "Scaling to zero"))

    val resizer = new Resizer(config, strategy, clusterService, Ignore)
    val answer = resizer.resize(context)

    answer.decision shouldBe DoResize(0, "Scaling to zero")
    clusterService.lastRequestedNodes shouldBe 0
  }

  test("Resizer with RepeatAttempts should retry correct number of times") {
    var callCount = 0
    val config = TestResizeConfig(maxWorkers = 20)
    val context = TestResizeContext(currentLoad = 0.8)

    class CountingClusterService extends ClusterService[TestResizeOutcome] {
      override val clusterId: String = "cluster-1"
      override val clusterName: String = "test-cluster"
      override def getCurrentNodes: Int = 5
      override def runResizeCommand(nodes: Int): TestResizeOutcome = {
        callCount += 1
        TestResizeOutcome(success = false)
      }
    }

    val clusterService = new CountingClusterService()
    val strategy = new TestResizeStrategy(DoResize(10, "Scaling up"))
    val resizer = new Resizer(config, strategy, clusterService, RepeatAttempts(attempts = 3, delaySeconds = 0))

    resizer.resize(context)

    // 1 initial call + 1 retry call (retry function only executes block once at the end)
    callCount shouldBe 2
  }
}

