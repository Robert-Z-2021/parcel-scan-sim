import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class StateEngineMain {
    private static final Pattern SCAN_ID = Pattern.compile("\"scanId\":\"([^\"]+)\"");
    private static final Pattern STATUS = Pattern.compile("\"status\":\"([^\"]+)\"");
    private static final Pattern FACILITY = Pattern.compile("\"facility\":\"([^\"]+)\"");
    private static final Pattern EVENT_TIME = Pattern.compile("\"eventTime\":\"([^\"]+)\"");

    private static final Map<String, Set<String>> ALLOWED_NEXT = Map.of(
        "NONE", Set.of("PICKED_UP"),
        "PICKED_UP", Set.of("ORIGIN_SORT"),
        "ORIGIN_SORT", Set.of("LINEHAUL_DEPARTED"),
        "LINEHAUL_DEPARTED", Set.of("OUT_FOR_DELIVERY"),
        "OUT_FOR_DELIVERY", Set.of("DELIVERED"),
        "DELIVERED", Set.of()
    );

    private static final Map<String, Map<String, String>> EXPECTED_FACILITY = Map.of(
        "TRK-90005", Map.of(
            "PICKED_UP", "HUB-AUS-01",
            "ORIGIN_SORT", "HUB-AUS-01"
        )
    );

    private record TimedScan(String scanId, String status, String facility, Instant eventTime) {}

    private static String extract(Pattern pattern, String json) {
        Matcher m = pattern.matcher(json);
        return m.find() ? m.group(1) : "UNKNOWN";
    }

    private static boolean isValidTimeline(List<TimedScan> timeline) {
        String state = "NONE";
        for (TimedScan scan : timeline) {
            if (!ALLOWED_NEXT.getOrDefault(state, Set.of()).contains(scan.status())) {
                return false;
            }
            state = scan.status();
        }
        return true;
    }

    public static void main(String[] args) {
        Properties cProps = new Properties();
        cProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        cProps.put(ConsumerConfig.GROUP_ID_CONFIG, "state-engine-v1");
        cProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
        cProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        cProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        Properties pProps = new Properties();
        pProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        pProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        pProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        Set<String> seenIds = new HashSet<>();
        Map<String, List<TimedScan>> timelines = new HashMap<>();
        Map<String, List<TimedScan>> pendingGap = new HashMap<>();

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(cProps);
             KafkaProducer<String, String> producer = new KafkaProducer<>(pProps)) {
            consumer.subscribe(List.of("parcel.scans.raw"));
            System.out.println("[JAVA ENGINE] listening (dedup + state + eventTime + misload)...");

            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(250));
                for (ConsumerRecord<String, String> record : records) {
                    String tracking = record.key();
                    String scanId = extract(SCAN_ID, record.value());
                    if (!seenIds.add(scanId)) {
                        System.out.println("[JAVA ENGINE] dropped duplicate trigger: " + scanId);
                        continue;
                    }

                    String status = extract(STATUS, record.value());
                    String facility = extract(FACILITY, record.value());
                    Instant eventTime = Instant.parse(extract(EVENT_TIME, record.value()));

                    String expected = EXPECTED_FACILITY.getOrDefault(tracking, Map.of()).get(status);
                    if (expected != null && !expected.equals(facility)) {
                        String alert = "{\"scanId\":\"" + scanId
                            + "\",\"trackingNumber\":\"" + tracking
                            + "\",\"status\":\"" + status
                            + "\",\"expectedFacility\":\"" + expected
                            + "\",\"actualFacility\":\"" + facility
                            + "\",\"reason\":\"MISLOAD_FACILITY\"}";
                        producer.send(new ProducerRecord<>("parcel.exceptions", tracking, alert));
                        System.out.println("[JAVA ENGINE] MISLOAD " + tracking + " at " + facility + " (expected " + expected + ")");
                        continue;
                    }

                    TimedScan incoming = new TimedScan(scanId, status, facility, eventTime);
                    List<TimedScan> candidate = new ArrayList<>(timelines.getOrDefault(tracking, List.of()));
                    candidate.addAll(pendingGap.getOrDefault(tracking, List.of()));
                    candidate.add(incoming);
                    candidate.sort(Comparator.comparing(TimedScan::eventTime));

                    if (isValidTimeline(candidate)) {
                        Set<String> accepted = new HashSet<>();
                        for (TimedScan s : timelines.getOrDefault(tracking, List.of())) {
                            accepted.add(s.scanId());
                        }
                        timelines.put(tracking, candidate);
                        pendingGap.remove(tracking);

                        for (TimedScan s : candidate) {
                            if (accepted.add(s.scanId())) {
                                producer.send(new ProducerRecord<>("parcel.state.updated", tracking, s.status()));
                                System.out.println("[JAVA ENGINE] forwarded " + tracking + " -> " + s.status() + " (" + s.scanId() + ")");
                            }
                        }
                    } else if ("DELIVERED".equals(status)) {
                        String reason = "{\"scanId\":\"" + scanId
                            + "\",\"trackingNumber\":\"" + tracking
                            + "\",\"attempted\":\"" + status
                            + "\",\"reason\":\"INVALID_TRANSITION\"}";
                        producer.send(new ProducerRecord<>("parcel.exceptions", tracking, reason));
                        System.out.println("[JAVA ENGINE] EXCEPTION " + tracking + ": illegal jump to " + status);
                    } else {
                        pendingGap.computeIfAbsent(tracking, k -> new ArrayList<>()).add(incoming);
                        System.out.println("[JAVA ENGINE] buffered out-of-order scan " + scanId + " (" + tracking + " -> " + status + ")");
                    }
                }
            }
        }
    }
}
