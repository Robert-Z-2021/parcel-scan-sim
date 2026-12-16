import org.apache.kafka.common.serialization.Serdes
import org.apache.kafka.streams.{KafkaStreams, StreamsBuilder, StreamsConfig}
import org.apache.kafka.streams.kstream.Consumed
import java.util.Properties
import java.util.regex.Pattern

// Live shift aggregator reading accepted transitions and exception alerts side by side.
object StreamMetricsMain {
  private val ReasonPattern = Pattern.compile("\"reason\":\"([^\"]+)\"")

  // Pull the exception reason code from JSON payloads emitted by state-engine-java.
  private def extractReason(json: String): String = {
    val matcher = ReasonPattern.matcher(json)
    if (matcher.find()) matcher.group(1) else "UNKNOWN"
  }

  def main(args: Array[String]): Unit = {
    val props = new Properties()
    props.put(StreamsConfig.APPLICATION_ID_CONFIG, "stream-metrics-v1")
    props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092")
    props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass.getName)
    props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass.getName)

    val builder = new StreamsBuilder()

    // Running counts of accepted parcel lifecycle transitions.
    builder.stream("parcel.state.updated", Consumed.`with`(Serdes.String(), Serdes.String()))
      .groupBy((_, status) => status).count().toStream
      .foreach((status, total) => println(s"[SCALA METRICS] STATUS $status => $total"))

    // Running counts of field and protocol alerts.
    builder.stream("parcel.exceptions", Consumed.`with`(Serdes.String(), Serdes.String()))
      .groupBy((_, payload) => extractReason(payload)).count().toStream
      .foreach((reason, total) => println(s"[SCALA METRICS] EXCEPTION $reason => $total"))

    val streams = new KafkaStreams(builder.build(), props)
    Runtime.getRuntime.addShutdownHook(new Thread(() => streams.close()))
    println("[SCALA METRICS] v1.0 counting live statuses and exceptions...")
    streams.start()
  }
}
