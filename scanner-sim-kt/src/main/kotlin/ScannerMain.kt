import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.serialization.StringSerializer
import java.time.Instant
import java.time.temporal.ChronoUnit
import java.util.Properties

data class ScanEvent(
    val scanId: String,
    val trackingNumber: String,
    val status: String,
    val facility: String,
    val eventTime: Instant
)

fun main() {
    val props = Properties().apply {
        put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092")
        put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
        put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
    }

    val base = Instant.now().minus(15, ChronoUnit.MINUTES)

    val scans = listOf(
        ScanEvent("SCN-101", "TRK-90002", "PICKED_UP", "HUB-AUS-01", base),
        ScanEvent("SCN-102", "TRK-90002", "ORIGIN_SORT", "HUB-AUS-01", base.plusSeconds(60)),
        ScanEvent("SCN-102", "TRK-90002", "ORIGIN_SORT", "HUB-AUS-01", base.plusSeconds(60)),
        ScanEvent("SCN-103", "TRK-90002", "LINEHAUL_DEPARTED", "HUB-AUS-01", base.plusSeconds(120)),
        ScanEvent("SCN-104", "TRK-90002", "OUT_FOR_DELIVERY", "STA-SAT-04", base.plusSeconds(180)),
        ScanEvent("SCN-105", "TRK-90002", "DELIVERED", "STA-SAT-04", base.plusSeconds(240)),
        ScanEvent("SCN-201", "TRK-90003", "PICKED_UP", "HUB-AUS-01", base),
        ScanEvent("SCN-202", "TRK-90003", "DELIVERED", "STA-SAT-04", base.plusSeconds(60)),
        ScanEvent("SCN-301", "TRK-90004", "PICKED_UP", "HUB-AUS-01", base),
        ScanEvent("SCN-303", "TRK-90004", "LINEHAUL_DEPARTED", "HUB-AUS-01", base.plusSeconds(600)),
        ScanEvent("SCN-302", "TRK-90004", "ORIGIN_SORT", "HUB-AUS-01", base.plusSeconds(120)),
        ScanEvent("SCN-401", "TRK-90005", "PICKED_UP", "HUB-AUS-01", base),
        ScanEvent("SCN-402", "TRK-90005", "ORIGIN_SORT", "HUB-DFW-02", base.plusSeconds(90))
    )

    KafkaProducer<String, String>(props).use { producer ->
        for (scan in scans) {
            val payload = """{"scanId":"${scan.scanId}","trackingNumber":"${scan.trackingNumber}","status":"${scan.status}","facility":"${scan.facility}","eventTime":"${scan.eventTime}"}"""
            producer.send(ProducerRecord("parcel.scans.raw", scan.trackingNumber, payload)).get()
            println("[KOTLIN SCANNER] sent ${scan.scanId} (${scan.trackingNumber}) -> ${scan.status} @ ${scan.facility}")
            Thread.sleep(300)
        }
    }
}
