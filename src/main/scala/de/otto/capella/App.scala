package de.otto.capella

import com.typesafe.scalalogging.LazyLogging
import de.otto.capella.config.AdditionalKafkaPropertiesLoader
import de.otto.capella.config.AppArgs
import de.otto.capella.config.CapellaConfig
import de.otto.capella.config.CapellaConfigFactory
import de.otto.capella.config.ChannelConfigs
import de.otto.capella.config.CliConf
import de.otto.capella.config.CodomainConfig
import de.otto.capella.config.KafkaClusterSettings
import de.otto.capella.config.RelationConfigs
import de.otto.capella.http.Server
import de.otto.capella.kafka.ClusterName
import de.otto.capella.kafka.ConsumerMap
import de.otto.capella.kafka.ConsumerName
import de.otto.capella.kafka.MessageDeserializer
import de.otto.capella.kafka.MessageIdDeserializer
import de.otto.capella.statestore.RocksDBConfig
import de.otto.capella.statestore.RocksDBStateStore
import de.otto.capella.statestore.StateStore
import de.otto.capella.util.ExceptionUtil.stackTraceAsString
import org.apache.commons.lang3.time.DurationFormatUtils
import org.rocksdb.RocksDBException
import ox.ExitCode
import ox.Ox
import ox.OxApp
import ox.kafka.ConsumerSettings
import ox.kafka.ConsumerSettings.AutoOffsetReset
import ox.par
import ox.pipe
import ox.resilience.ResultPolicy
import ox.resilience.RetryConfig
import ox.resilience.retry
import ox.scheduling.Schedule
import ox.supervised
import ox.useInScope

import scala.concurrent.duration.*
import scala.util.control.NonFatal

object App extends OxApp, LazyLogging:

    private def retryConfig: RetryConfig[Throwable, ExitCode] =
        val retrySchedule: Schedule = Schedule.fixedInterval(1.minute)
        val retryPolicy: ResultPolicy[Throwable, ExitCode] =
            ResultPolicy.retryWhen:
                case _: RocksDBException =>
                    false
                case NonFatal(e) =>
                    logger.error("Nonfatal error occured, will try to recover:", e)
                    true
                case _ =>
                    false
        RetryConfig(retrySchedule, retryPolicy)

    override def run(args: Vector[String])(using Ox): ExitCode =
        val startTime: Long = System.currentTimeMillis()
        try
            retry(retryConfig):
                supervised:
                    // Setup infra...
                    val cliConfig = CliConf(args)

                    val cpuCount: Int = Runtime.getRuntime.availableProcessors()

                    val config: CapellaConfig = CapellaConfigFactory(cliConfig.capellaConfigFile.toOption)
                    logger.info(s"Starting Capella (${config.name}) with $cpuCount CPUs...")

                    val additionalKafkaProps: Map[ClusterName, Map[String, String]] =
                        AdditionalKafkaPropertiesLoader(cliConfig.capellaAdditionalKafkaProperties.toOption)
                    logger.info("Additional Kafka properties loaded successfully")

                    val clusterSettings: Map[ClusterName, KafkaClusterSettings] =
                        config.kafkaClusters
                            .map(cc => cc.name -> KafkaClusterSettings(cc, additionalKafkaProps(cc.name)))
                            .toMap

                    val channelConfigs: ChannelConfigs = ChannelConfigs(config.domain.channels)
                    val relationConfigs: RelationConfigs = RelationConfigs(config.domain.relations)
                    val codomainConfig: CodomainConfig = config.codomain
                    logger.info("Domain and codomain settings initialized successfully")

                    val dbPath: String =
                        cliConfig.capellaStateStorePath.getOrElse(sys.env(AppArgs.STATE_STORE_PATH_ENV_VAR))
                    val dbConfig: RocksDBConfig = config.rocksDB
                    val store: StateStore =
                        useInScope(acquireRocksDbStateStore(dbConfig, dbPath))(releaseRocksDbStateStore)
                    logger.info("State store initialized successfully")

                    val kafkaConsumers: ConsumerMap =
                        channelConfigs.channels
                            .map: dConfig =>
                                val cluster = clusterSettings(dConfig.kafka.cluster)
                                val additionalProps =
                                    cluster.additionalProperties ++ dConfig.kafka.additionalConsumerPropertiesAsMap
                                val baseSettings: ConsumerSettings[MessageId, Option[Message]] =
                                    ConsumerSettings
                                        .default(dConfig.kafka.consumerGroup)
                                        .bootstrapServers(cluster.config.bootstrapServers.split(",").map(_.trim)*)
                                        .keyDeserializer(MessageIdDeserializer)
                                        .valueDeserializer(MessageDeserializer)
                                        .autoOffsetReset(AutoOffsetReset.Earliest)
                                val consumerSettings: ConsumerSettings[MessageId, Option[Message]] =
                                    additionalProps.foldLeft(baseSettings)((s, k2v) => s.property(k2v._1, k2v._2))
                                // for now, we go with consumer name == domain name
                                ConsumerName(dConfig.name.toString) -> consumerSettings.toThreadSafeConsumerWrapper
                            .toMap
                    logger.info("Kafka consumers initialized successfully")

                    // ...and run application
                    logger.info("Starting processing...")
                    def startHttpServer(): Unit = Server().start()
                    def startAppWorkflow(): Unit =
                        AppWorkflow.run(
                            channelConfigs,
                            relationConfigs,
                            codomainConfig,
                            store,
                            clusterSettings,
                            kafkaConsumers,
                            Parallelism(cpuCount),
                            config.domain.logThroughput
                        )
                    par(startHttpServer(), startAppWorkflow())
                        .pipe: _ =>
                            logger.info(commonShutdownMessage(startTime))
                            ExitCode.Success
        catch
            case _: InterruptedException =>
                logger.info(commonShutdownMessage(startTime))
                ExitCode.Failure(0)
            case ex: RocksDBException =>
                logger.error(s"${commonShutdownMessage(startTime)} due to a database error: ${ex.stackTraceAsString}")
                ExitCode.Failure(10)
            case ex =>
                logger.error(s"${commonShutdownMessage(startTime)} due to a serious error: ${ex.stackTraceAsString}")
                ExitCode.Failure(1)

    private def commonShutdownMessage(startTime: Long): String =
        val upTime = DurationFormatUtils.formatDuration(System.currentTimeMillis() - startTime, "d'd' H'h' m'm' s's'")
        s"Capella has been shut down after $upTime"

    private def acquireRocksDbStateStore(dbConfig: RocksDBConfig, dbPath: String): RocksDBStateStore =
        RocksDBStateStore(dbConfig, dbPath)

    private def releaseRocksDbStateStore(db: RocksDBStateStore): Unit =
        db.shutdown()
