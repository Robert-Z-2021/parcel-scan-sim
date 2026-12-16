import org.apache.kafka.clients.consumer.*
import org.apache.kafka.clients.producer.*
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.*
import java.time.*
import java.time.temporal.ChronoUnit
import java.util.*
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean
import java.util.regex.Pattern
import kotlin.concurrent.thread
import kotlin.random.Random

// One physical parcel sharing a shelf/stop.
data class Box(val trk: String, val shelf: String, val piece: Int, val of: Int)

// Raw trigger pull or shift event sent to parcel.scans.raw.
data class Ev(val id: String, val trk: String, val shelf: String, val st: String, val hub: String, val rt: String, val ts: Instant)

fun main() {
    val rng = Random(System.nanoTime())
    val tag = UUID.randomUUID().toString().take(6)
    val base = Instant.now().minus(40, ChronoUnit.MINUTES)

    // Randomize daily route size with 1-3 boxes on multi-piece stops.
    val stopCount = rng.nextInt(28, 56)
    val boxes = mutableListOf<Box>()
    for (i in 0 until stopCount) {
        val shelf = (((i / 10) + 1) * 100 + (i % 10) + 1).toString()
        val pieces = if (rng.nextInt(100) < 28) rng.nextInt(2, 4) else 1
        for (p in 1..pieces) boxes.add(Box("TRK-$tag-$shelf-$p", shelf, p, pieces))
    }

    // Direct partition assignment avoids rebalance lag so every handheld ack is captured.
    val ackCounts = ConcurrentHashMap<String, Int>()
    val ackPat = Pattern.compile("\"ack\":\"([^\"]+)\"")
    val ackProps = Properties().apply {
        put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092")
        put(ConsumerConfig.GROUP_ID_CONFIG, "ack-$tag")
        put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java.name)
        put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java.name)
    }
    val running = AtomicBoolean(true)
    val ackThread = thread(start = true) {
        KafkaConsumer<String, String>(ackProps).use { c ->
            val parts = c.partitionsFor("parcel.scan.acks").map { TopicPartition(it.topic(), it.partition()) }
            c.assign(parts)
            c.seekToEnd(parts)
            while (running.get()) {
                for (r in c.poll(Duration.ofMillis(120))) {
                    val m = ackPat.matcher(r.value())
                    ackCounts.merge(if (m.find()) m.group(1) else "UNKNOWN", 1, Int::plus)
                }
            }
        }
    }
    Thread.sleep(600)

    val pProps = Properties().apply {
        put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092")
        put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
        put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
    }
    val stages = listOf(
        "PICKED_UP" to "HUB-AUS-01",
        "ORIGIN_SORT" to "HUB-AUS-01",
        "LINEHAUL_DEPARTED" to "HUB-AUS-01",
        "OUT_FOR_DELIVERY" to "STA-SAT-04",
        "DELIVERED" to "STA-SAT-04"
    )
    val deadZone = mutableListOf<Ev>()
    var sent = 0

    KafkaProducer<String, String>(pProps).use { prod ->
        fun send(e: Ev) {
            val body = """{"scanId":"${e.id}","trackingNumber":"${e.trk}","shelf":"${e.shelf}","status":"${e.st}","facility":"${e.hub}","route":"${e.rt}","eventTime":"${e.ts}"}"""
            prod.send(ProducerRecord("parcel.scans.raw", e.trk, body))
            sent++
        }

        // Send morning manifest first, followed by one unmanifested box and one laser misread.
        boxes.forEach { b -> send(Ev("MAN-$tag-${b.shelf}-${b.piece}", b.trk, b.shelf, "MANIFESTED", "HUB-AUS-01", "RTE-104", base)) }
        send(Ev("UNMAN-$tag-1", "TRK-$tag-EXTRA", "999", "PICKED_UP", "HUB-AUS-01", "RTE-104", base.plusSeconds(10)))
        send(Ev("LASER-$tag-1", "UNKNOWN_BARCODE", "000", "BAD_READ", "HUB-AUS-01", "RTE-104", base.plusSeconds(20)))

        // Mid-shift battery reboot replays 4 recent stops to verify backend idempotency.
        val batteryIdx = rng.nextInt(boxes.size / 3, (boxes.size * 2) / 3)
        val batteryReplay = mutableListOf<Ev>()

        boxes.shuffled(rng).forEachIndexed { idx, b ->
            val roll = rng.nextInt(100)
            val seq = stages.mapIndexed { sIdx, (st, hub) ->
                val h = if (roll < 4 && st == "ORIGIN_SORT") "HUB-DFW-02" else hub
                val r = if (roll in 4..7 && st == "PICKED_UP") "RTE-209" else "RTE-104"
                Ev("S-$tag-${b.shelf}-${b.piece}-$sIdx", b.trk, b.shelf, st, h, r, base.plusSeconds(60L + sIdx * 90L))
            }
            if (roll in 8..11 && b.of > 1 && b.piece == b.of) {
                seq.dropLast(1).forEach(::send) // Leave final piece undelivered to test PARTIAL_STOP.
            } else if (idx in batteryIdx until (batteryIdx + 4)) {
                seq.forEach { e -> send(e); batteryReplay.add(e) }
            } else if (roll in 12..17) {
                // Hold two scans offline and flush them late out of arrival order.
                send(seq[0]); deadZone.add(seq[2]); deadZone.add(seq[1]); send(seq[3]); send(seq[4])
            } else {
                seq.forEach { e ->
                    send(e)
                    if (rng.nextInt(100) < 10) send(e) // Accidental trigger bounce.
                }
                if (rng.nextInt(100) < 10) {
                    // Frozen UI double-tap creates a fresh scanId after delivery.
                    send(seq.last().copy(id = "UITAP-$tag-${b.shelf}-${b.piece}", ts = seq.last().ts.plusSeconds(2)))
                }
            }
            if (idx == batteryIdx + 4) batteryReplay.forEach(::send)
            Thread.sleep(10)
        }
        deadZone.forEach(::send)
        send(Ev("END-$tag", "RTE-104", "ALL", "CLOSE_SHIFT", "HUB-AUS-01", "RTE-104", base.plusSeconds(3600)))
        prod.flush()
    }

    Thread.sleep(2500)
    running.set(false)
    ackThread.join()
    println("[SHIFT $tag] stops=$stopCount packages=${boxes.size} sent=$sent acks=$ackCounts")
}
