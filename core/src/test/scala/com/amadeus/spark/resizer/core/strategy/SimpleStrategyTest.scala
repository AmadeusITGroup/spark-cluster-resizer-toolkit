package com.amadeus.spark.resizer.core.strategy

import com.amadeus.spark.resizer.core.api.{DoResize, DontResize}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class SimpleStrategyTest extends AnyFunSuite with Matchers {

  val strategy = new SimpleStrategy()

  test("SimpleStrategy should have correct name") {
    strategy.name shouldBe "Job Based Strategy"
  }

  test("SimpleStrategy should return DoResize when label exists with positive workers") {
    val config = SimpleResizeConfig(workersConf = Map("job1" -> 5, "job2" -> 10))
    val context = SimpleResizeContext(label = "job1")

    val decision = strategy.decide(config, context)

    decision shouldBe a[DoResize]
    val doResize = decision.asInstanceOf[DoResize]
    doResize.numWorkers shouldBe 5
    doResize.reason shouldBe "Resizing to 5 for job job1"
  }

  test("SimpleStrategy should return DoResize with correct workers for different labels") {
    val config = SimpleResizeConfig(workersConf = Map("job1" -> 5, "job2" -> 10))
    val context = SimpleResizeContext(label = "job2")

    val decision = strategy.decide(config, context)

    decision shouldBe a[DoResize]
    val doResize = decision.asInstanceOf[DoResize]
    doResize.numWorkers shouldBe 10
    doResize.reason shouldBe "Resizing to 10 for job job2"
  }

  test("SimpleStrategy should return DontResize when label has zero workers") {
    val config = SimpleResizeConfig(workersConf = Map("job1" -> 0))
    val context = SimpleResizeContext(label = "job1")

    val decision = strategy.decide(config, context)

    decision shouldBe a[DontResize]
    val dontResize = decision.asInstanceOf[DontResize]
    dontResize.reason shouldBe "Invalid required workers for label job1: 0"
  }

  test("SimpleStrategy should return DontResize when label has negative workers") {
    val config = SimpleResizeConfig(workersConf = Map("job1" -> -5))
    val context = SimpleResizeContext(label = "job1")

    val decision = strategy.decide(config, context)

    decision shouldBe a[DontResize]
    val dontResize = decision.asInstanceOf[DontResize]
    dontResize.reason shouldBe "Invalid required workers for label job1: -5"
  }

  test("SimpleStrategy should return DontResize when label does not exist in config") {
    val config = SimpleResizeConfig(workersConf = Map("job1" -> 5))
    val context = SimpleResizeContext(label = "unknown-job")

    val decision = strategy.decide(config, context)

    decision shouldBe a[DontResize]
    val dontResize = decision.asInstanceOf[DontResize]
    dontResize.reason shouldBe "No resize defined label unknown-job"
  }

  test("SimpleStrategy should return DontResize when workersConf is empty") {
    val config = SimpleResizeConfig(workersConf = Map.empty)
    val context = SimpleResizeContext(label = "job1")

    val decision = strategy.decide(config, context)

    decision shouldBe a[DontResize]
    val dontResize = decision.asInstanceOf[DontResize]
    dontResize.reason shouldBe "No resize defined label job1"
  }
}
