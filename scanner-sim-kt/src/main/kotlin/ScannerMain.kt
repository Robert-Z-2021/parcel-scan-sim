import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.serialization.StringSerializer
import java.time.Instant
import java.util.Properties

fun main() {
    val props = Properties().apply {
        put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092")
        put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
        put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
    }

    val tracking = "TRK-90002"
    val scans = listOf(
        Triple("SCN-101", "PICKED_UP", "HUB-AUS-01"),
        Triple("SCN-102", "ORIGIN_SORT", "HUB-AUS-01"),
        Triple("SCN-102", "ORIGIN_SORT", "HUB-AUS-01"), // simulated double trigger pull
        Triple("SCN-103", "LINEHAUL_DEPARTED", "HUB-AUS-01"),
        Triple("SCN-104", "OUT_FOR_DELIVERY", "STA-SAT-04"),
        Triple("SCN-105", "DELIVERED", "STA-SAT-04")
    )

    KafkaProducer<String, String>(props).use { producer ->
        for ((scanId, status, facility) in scans) {
            val payload = """{"scanId":"$scanId","trackingNumber":"$tracking","status":"$status","facility":"$facility","eventTime":"${Instant.now()}"}"""
            producer.send(ProducerRecord("parcel.scans.raw", tracking, payload)).get()
            println("[KOTLIN SCANNER] sent $scanId -> $status ($facility)")
            Thread.sleep(300)
        }
    }
}
