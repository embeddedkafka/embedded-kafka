package io.github.embeddedkafka.ops

import io.github.embeddedkafka.EmbeddedKafkaConfig
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpecLike

import scala.concurrent.duration.{DurationInt, FiniteDuration}

class AdminOpsSpec extends AnyWordSpecLike with Matchers {

  private object Probe extends AdminOps[EmbeddedKafkaConfig] {
    def topicCreation: FiniteDuration    = topicCreationTimeout
    def topicDeletion: FiniteDuration    = topicDeletionTimeout
    def topicList: FiniteDuration        = topicListTimeout
    def topicDescribe: FiniteDuration    = topicDescribeTimeout
    def adminClientClose: FiniteDuration = adminClientCloseTimeout
  }

  "the admin timeout setters" should {
    "update the topic creation timeout" in {
      check(Probe.setTopicCreationTimeout, Probe.topicCreation)
    }

    "update the topic deletion timeout" in {
      check(Probe.setTopicDeletionTimeout, Probe.topicDeletion)
    }

    "update the topic list timeout" in {
      check(Probe.setTopicListTimeout, Probe.topicList)
    }

    "update the topic describe timeout" in {
      check(Probe.setTopicDescribeTimeout, Probe.topicDescribe)
    }

    "update the admin client close timeout" in {
      check(Probe.setAdminClientCloseTimeout, Probe.adminClientClose)
    }
  }

  private def check(
      setTimeout: FiniteDuration => Unit,
      getTimeout: => FiniteDuration
  ): Unit = {
    val original   = getTimeout
    val newTimeout = original + 1.second
    setTimeout(newTimeout)
    val _ = getTimeout shouldBe newTimeout
    setTimeout(original)
  }
}
