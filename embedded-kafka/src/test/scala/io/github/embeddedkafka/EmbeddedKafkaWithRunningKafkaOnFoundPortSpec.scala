package io.github.embeddedkafka

import io.github.embeddedkafka.EmbeddedKafka._
import io.github.embeddedkafka.EmbeddedKafkaSpecSupport.{
  Available,
  NotAvailable
}

class EmbeddedKafkaWithRunningKafkaOnFoundPortSpec
    extends EmbeddedKafkaSpecSupport {
  "the withRunningKafkaOnFoundPort method" should {
    "start and stop Kafka broker and controller successfully on non-zero ports" in {
      val userDefinedConfig =
        EmbeddedKafkaConfig(kafkaPort = 12345, controllerPort = 54321)
      val actualConfig = withRunningKafkaOnFoundPort(userDefinedConfig) {
        actualConfig =>
          val _ = actualConfig shouldBe userDefinedConfig
          everyServerIsAvailable(actualConfig)
          actualConfig
      }
      noServerIsAvailable(actualConfig)
    }

    "start and stop multiple Kafka broker and controller successfully on arbitrary available ports" in {
      val userDefinedConfig =
        EmbeddedKafkaConfig(kafkaPort = 0, controllerPort = 0)
      val actualConfig1 = withRunningKafkaOnFoundPort(userDefinedConfig) {
        actualConfig1 =>
          everyServerIsAvailable(actualConfig1)
          publishStringMessageToKafka("topic", "message1")(actualConfig1)
          val _ = consumeFirstStringMessageFrom("topic")(
            actualConfig1
          ) shouldBe "message1"
          val actualConfig2 = withRunningKafkaOnFoundPort(userDefinedConfig) {
            actualConfig2 =>
              everyServerIsAvailable(actualConfig2)
              publishStringMessageToKafka("topic", "message2")(actualConfig2)
              val _ = consumeFirstStringMessageFrom("topic")(
                actualConfig2
              ) shouldBe "message2"
              val allConfigs =
                Seq(userDefinedConfig, actualConfig1, actualConfig2)
              // Confirm both actual configs are running on separate non-zero ports, but otherwise equal
              val _ = allConfigs.map(_.kafkaPort).distinct should have size 3
              val _ =
                allConfigs.map(_.controllerPort).distinct should have size 3
              val _ = allConfigs
                .map(config =>
                  EmbeddedKafkaConfigImpl(
                    kafkaPort = 0,
                    controllerPort = 0,
                    config.customBrokerProperties,
                    config.customProducerProperties,
                    config.customConsumerProperties,
                    config.features
                  )
                )
                .distinct should have size 1
              actualConfig2
          }
          noServerIsAvailable(actualConfig2)
          actualConfig1
      }
      noServerIsAvailable(actualConfig1)
    }

    "release both assigned ports when the body throws" in {
      val requested = EmbeddedKafkaConfig(kafkaPort = 0, controllerPort = 0)
      val failure   = new RuntimeException("test body failed")
      var assigned  = requested

      val thrown = intercept[RuntimeException] {
        withRunningKafkaOnFoundPort[Unit](requested) { actual =>
          assigned = actual
          everyServerIsAvailable(actual)
          throw failure
        }
      }

      val _ = thrown should be theSameInstanceAs failure
      noServerIsAvailable(assigned)
    }

    "work with a simple example using implicits" in {
      val userDefinedConfig =
        EmbeddedKafkaConfig(kafkaPort = 0, controllerPort = 0)
      withRunningKafkaOnFoundPort(userDefinedConfig) { implicit actualConfig =>
        publishStringMessageToKafka("topic", "message")
        consumeFirstStringMessageFrom("topic") shouldBe "message"
      }
    }

    "preserve configured features in actualConfig" in {
      val features          = Map("group.version" -> 0.toShort)
      val userDefinedConfig =
        EmbeddedKafkaConfig(
          kafkaPort = 0,
          controllerPort = 0,
          features = features
        )
      withRunningKafkaOnFoundPort(userDefinedConfig) { actualConfig =>
        actualConfig.features shouldBe features
      }
    }
  }

  private def everyServerIsAvailable(config: EmbeddedKafkaConfig): Unit = {
    expectedServerStatus(config.controllerPort, Available)
    expectedServerStatus(config.kafkaPort, Available)
  }

  private def noServerIsAvailable(config: EmbeddedKafkaConfig): Unit = {
    expectedServerStatus(config.controllerPort, NotAvailable)
    expectedServerStatus(config.kafkaPort, NotAvailable)
  }
}
