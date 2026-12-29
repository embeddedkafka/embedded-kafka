package io.github.embeddedkafka

import io.github.embeddedkafka.EmbeddedKafka._
import org.apache.kafka.clients.admin.{AdminClient, AdminClientConfig}
import org.apache.kafka.clients.consumer.{ConsumerConfig, GroupProtocol}
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.metadata.storage.FormatterException
import org.apache.kafka.server.common.{
  Feature,
  GroupVersion,
  KRaftVersion,
  MetadataVersion
}
import org.apache.kafka.server.config.{ReplicationConfigs, ServerConfigs}

import java.util.Collections
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.language.postfixOps
import scala.util.Random

class EmbeddedKafkaCustomConfigSpec extends EmbeddedKafkaSpecSupport {
  final val TwoMegabytes   = 2097152
  final val ThreeMegabytes = 3145728

  "the custom config" should {
    "allow pass additional producer parameters" in {
      val customBrokerConfig =
        Map(
          ReplicationConfigs.REPLICA_FETCH_MAX_BYTES_CONFIG -> s"$ThreeMegabytes",
          ServerConfigs.MESSAGE_MAX_BYTES_CONFIG -> s"$ThreeMegabytes"
        )

      val customProducerConfig =
        Map(ProducerConfig.MAX_REQUEST_SIZE_CONFIG -> s"$ThreeMegabytes")
      val customConsumerConfig =
        Map(
          ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG -> s"$ThreeMegabytes"
        )

      implicit val customKafkaConfig: EmbeddedKafkaConfig =
        EmbeddedKafkaConfig(
          customBrokerProperties = customBrokerConfig,
          customProducerProperties = customProducerConfig,
          customConsumerProperties = customConsumerConfig
        )

      val bigMessage = generateMessageOfLength(TwoMegabytes)
      val topic      = "big-message-topic"

      withRunningKafka {
        publishStringMessageToKafka(topic, bigMessage)
        consumeFirstStringMessageFrom(topic) shouldBe bigMessage
      }
    }

    "enable all production features by default" in {
      // Since we target single node brokers, `kafkaOps` configures `QuorumConfig.QUORUM_VOTERS_CONFIG` to a static
      // quorum by default. This forces feature `kraft.version` to `0`, despite the production value being `1`.

      val expectedMv = MetadataVersion.latestProduction()

      withRunningKafkaOnFoundPort(
        EmbeddedKafkaConfig(kafkaPort = 0, controllerPort = 0)
      ) { actualConfig =>
        val finalized = finalizedFeatures(actualConfig)

        val _ = finalized(MetadataVersion.FEATURE_NAME) shouldBe
          expectedMv.featureLevel()
        val _ = finalized(GroupVersion.FEATURE_NAME) shouldBe
          GroupVersion.GV_1.featureLevel()

        Feature.PRODUCTION_FEATURES.asScala
          .filterNot(_.featureName() == KRaftVersion.FEATURE_NAME)
          .foreach { feature =>
            val expectedLevel = feature.defaultLevel(expectedMv)
            val actualLevel   =
              finalized.getOrElse(feature.featureName(), 0.toShort)
            val _ = withClue(s"feature ${feature.featureName()}: ") {
              actualLevel shouldBe expectedLevel
            }
          }

        finalized.getOrElse(
          KRaftVersion.FEATURE_NAME,
          0.toShort
        ) shouldBe 0.toShort
      }
    }

    "support the consumer rebalance protocol (KIP-848) by default" in {
      val userConfig = EmbeddedKafkaConfig(
        kafkaPort = 0,
        controllerPort = 0,
        customConsumerProperties = Map(
          ConsumerConfig.GROUP_PROTOCOL_CONFIG -> GroupProtocol.CONSUMER.name
        )
      )
      val topic   = "consumer-protocol-topic"
      val message = "hello-kip-848"

      withRunningKafkaOnFoundPort(userConfig) { implicit actualConfig =>
        publishStringMessageToKafka(topic, message)

        withConsumer[String, String, Unit] { consumer =>
          consumer.subscribe(Collections.singletonList(topic))

          eventually {
            val records = consumer
              .poll(duration2JavaDuration(1.second))
              .asScala
              .toList
            val _ = records should have size 1
            val _ = records.head.value() shouldBe message
          }
        }(
          actualConfig,
          Codecs.stringDeserializer,
          Codecs.stringDeserializer
        )
      }
    }

    "Broker can start from existing directory" in {
      val userConfig = EmbeddedKafkaConfig(
        kafkaPort = 0,
        controllerPort = 0,
        customConsumerProperties = Map(
          ConsumerConfig.GROUP_PROTOCOL_CONFIG -> GroupProtocol.CONSUMER.name
        )
      )
      val topic   = "restarting-topic"
      val message = "hello-from-previous-run"

      withTempDir("kafka") { kafkaLogsDir =>
        // Broker run 1
        withRunningServers(userConfig, kafkaLogsDir) { implicit actualConfig =>
          publishStringMessageToKafka(topic, message)
        }

        // Broker run 2
        withRunningServers(userConfig, kafkaLogsDir) { implicit actualConfig =>
          withConsumer[String, String, Unit] { consumer =>
            consumer.subscribe(Collections.singletonList(topic))

            eventually {
              val records = consumer
                .poll(duration2JavaDuration(1.second))
                .asScala
                .toList
              val _ = records should have size 1
              val _ = records.head.value() shouldBe message
            }
          }(
            actualConfig,
            Codecs.stringDeserializer,
            Codecs.stringDeserializer
          )
        }
      }
    }

    "allow overriding individual features" in {
      val expectedMv = MetadataVersion.latestProduction()
      val userConfig = EmbeddedKafkaConfig(
        kafkaPort = 0,
        controllerPort = 0,
        features = Map(
          GroupVersion.FEATURE_NAME -> GroupVersion.GV_0.featureLevel()
        )
      )

      withRunningKafkaOnFoundPort(userConfig) { actualConfig =>
        val finalized = finalizedFeatures(actualConfig)

        val _ =
          finalized.getOrElse(GroupVersion.FEATURE_NAME, 0.toShort) shouldBe
            GroupVersion.GV_0.featureLevel()

        Feature.PRODUCTION_FEATURES.asScala
          .filterNot(f =>
            f.featureName() == KRaftVersion.FEATURE_NAME ||
              f.featureName() == GroupVersion.FEATURE_NAME
          )
          .foreach { feature =>
            val expectedLevel = feature.defaultLevel(expectedMv)
            val actualLevel   =
              finalized.getOrElse(feature.featureName(), 0.toShort)
            val _ = withClue(s"feature ${feature.featureName()}: ") {
              actualLevel shouldBe expectedLevel
            }
          }
      }
    }

    "allow overriding metadata.version" in {
      val targetMv   = MetadataVersion.IBP_4_0_IV0
      val userConfig = EmbeddedKafkaConfig(
        kafkaPort = 0,
        controllerPort = 0,
        features = Map(MetadataVersion.FEATURE_NAME -> targetMv.featureLevel())
      )

      withRunningKafkaOnFoundPort(userConfig) { actualConfig =>
        val finalized = finalizedFeatures(actualConfig)
        val _         = finalized(MetadataVersion.FEATURE_NAME) shouldBe
          targetMv.featureLevel()
        finalized(GroupVersion.FEATURE_NAME) shouldBe
          GroupVersion.GV_1.featureLevel()
      }
    }

    "fail fast for unknown feature names" in {
      val userConfig = EmbeddedKafkaConfig(
        kafkaPort = 0,
        controllerPort = 0,
        features = Map("unknown.feature" -> 1.toShort)
      )

      a[FormatterException] shouldBe thrownBy {
        withRunningKafkaOnFoundPort(userConfig)(_ => ())
      }
    }

    "fail fast for unsupported feature levels" in {
      val userConfig = EmbeddedKafkaConfig(
        kafkaPort = 0,
        controllerPort = 0,
        features = Map(GroupVersion.FEATURE_NAME -> 99.toShort)
      )

      an[IllegalArgumentException] shouldBe thrownBy {
        withRunningKafkaOnFoundPort(userConfig)(_ => ())
      }
    }
  }

  private def finalizedFeatures(
      config: EmbeddedKafkaConfig
  ): Map[String, Short] = {
    loanAndClose(
      AdminClient.create(
        Map[String, Object](
          AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG -> s"localhost:${config.kafkaPort}"
        ).asJava
      )
    ) { adminClient =>
      val metadata = adminClient.describeFeatures().featureMetadata().get()
      metadata
        .finalizedFeatures()
        .asScala
        .map {
          case (name, range) => name -> range.minVersionLevel()
        }
        .toMap
    }
  }

  def generateMessageOfLength(length: Int): String =
    Iterator.continually(Random.nextPrintableChar()) take length mkString
}
