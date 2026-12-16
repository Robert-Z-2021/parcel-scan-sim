import org.apache.kafka.common.serialization.Serdes
import org.apache.kafka.streams.{KafkaStreams, StreamsBuilder, StreamsConfig}
import org.apache.kafka.streams.kstream.Consumed

import java.util.Properties

object StreamMetricsMain {
  def main(args: Array[String]): Unit = {
    val props = new Properties()
    props.put(StreamsConfig.APPLICATION_ID_CONFIG, "stream-metrics-v1")
    props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092")
    props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass.getName)
    props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass.getName)

    val builder = new StreamsBuilder()
    builder
      .stream("parcel.state.updated", Consumed.`with`(Serdes.String(), Serdes.String()))
      .groupBy((_, status) => status)
      .count()
      .toStream
      .foreach((status, total) => println(s"[SCALA METRICS] $status => $total"))

    val streams = new KafkaStreams(builder.build(), props)
    Runtime.getRuntime.addShutdownHook(new Thread(() => streams.close()))
    println("[SCALA METRICS] counting live parcel statuses...")
    streams.start()
  }
}
