import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.*;
import java.io.IOException;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.regex.*;

// Single-terminal state engine validating scans, logging accepted state, and replying with acks.
public class StateEngineMain {
    static final Path LOG = Path.of("data", "shift-log.jsonl");
    static final Pattern SCAN_ID = Pattern.compile("\"scanId\":\"([^\"]+)\"");
    static final Pattern TRK = Pattern.compile("\"trackingNumber\":\"([^\"]+)\"");
    static final Pattern SHELF = Pattern.compile("\"shelf\":\"([^\"]+)\"");
    static final Pattern ST = Pattern.compile("\"status\":\"([^\"]+)\"");
    static final Pattern HUB = Pattern.compile("\"facility\":\"([^\"]+)\"");
    static final Pattern RT = Pattern.compile("\"route\":\"([^\"]+)\"");
    static final Pattern TS = Pattern.compile("\"eventTime\":\"([^\"]+)\"");
    // Legal parcel lifecycle transitions; DELIVERED is terminal.
    static final Map<String, Set<String>> NEXT = Map.of(
        "NONE", Set.of("PICKED_UP"), "PICKED_UP", Set.of("ORIGIN_SORT"),
        "ORIGIN_SORT", Set.of("LINEHAUL_DEPARTED"), "LINEHAUL_DEPARTED", Set.of("OUT_FOR_DELIVERY"),
        "OUT_FOR_DELIVERY", Set.of("DELIVERED"), "DELIVERED", Set.of()
    );
    record Entry(String shelf, String hub, String rt) {}
    record Scan(String id, String shelf, String st, String hub, String rt, Instant ts) {}

    static String get(Pattern p, String j) {
        var m = p.matcher(j);
        return m.find() ? m.group(1) : "UNKNOWN";
    }
    static boolean valid(List<Scan> list) {
        String st = "NONE";
        for (Scan s : list) {
            if (!NEXT.getOrDefault(st, Set.of()).contains(s.st())) return false;
            st = s.st();
        }
        return true;
    }
    static boolean done(List<Scan> l) { return !l.isEmpty() && "DELIVERED".equals(l.get(l.size() - 1).st()); }
    static void emit(KafkaProducer<String, String> p, String topic, String trk, String shelf, String id, String k, String v) {
        p.send(new ProducerRecord<>(topic, trk, "{\"scanId\":\"%s\",\"trackingNumber\":\"%s\",\"shelf\":\"%s\",\"%s\":\"%s\"}".formatted(id, trk, shelf, k, v)));
    }
    static void save(String trk, Scan s) throws IOException {
        Files.createDirectories(LOG.getParent());
        var line = "{\"scanId\":\"%s\",\"trackingNumber\":\"%s\",\"shelf\":\"%s\",\"status\":\"%s\",\"facility\":\"%s\",\"route\":\"%s\",\"eventTime\":\"%s\"}\n"
            .formatted(s.id(), trk, s.shelf(), s.st(), s.hub(), s.rt(), s.ts());
        Files.writeString(LOG, line, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
    }
    // Replay persisted manifest and scan records on startup so restarts keep delivered stops.
    static int replay(Set<String> seen, Map<String, Entry> man, Map<String, List<Scan>> tl) throws IOException {
        if (!Files.exists(LOG)) return 0;
        int n = 0;
        for (String line : Files.readAllLines(LOG)) {
            if (line.isBlank()) continue;
            String id = get(SCAN_ID, line), trk = get(TRK, line), sh = get(SHELF, line), st = get(ST, line), hub = get(HUB, line), rt = get(RT, line);
            if (!seen.add(id)) continue;
            if ("MANIFESTED".equals(st)) man.put(trk, new Entry(sh, hub, rt));
            else tl.computeIfAbsent(trk, k -> new ArrayList<>()).add(new Scan(id, sh, st, hub, rt, Instant.parse(get(TS, line))));
            n++;
        }
        tl.values().forEach(l -> l.sort(Comparator.comparing(Scan::ts)));
        return n;
    }
    public static void main(String[] args) throws IOException {
        var cp = new Properties();
        cp.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        cp.put(ConsumerConfig.GROUP_ID_CONFIG, "state-engine-v1");
        cp.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
        cp.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        cp.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        var pp = new Properties();
        pp.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        pp.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        pp.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        Set<String> seen = new HashSet<>();
        Map<String, Entry> man = new LinkedHashMap<>();
        Map<String, List<Scan>> tl = new HashMap<>(), pend = new HashMap<>();
        System.out.println("[JAVA ENGINE] replayed " + replay(seen, man, tl) + " records (" + man.size() + " manifested)");

        try (var c = new KafkaConsumer<String, String>(cp); var p = new KafkaProducer<String, String>(pp)) {
            c.subscribe(List.of("parcel.scans.raw"));
            System.out.println("[JAVA ENGINE] v1.0 dynamic shift sync ready...");
            while (true) {
                for (var r : c.poll(Duration.ofMillis(200))) {
                    String j = r.value(), trk = r.key(), id = get(SCAN_ID, j), sh = get(SHELF, j), st = get(ST, j), hub = get(HUB, j), rt = get(RT, j);
                    Instant ts = Instant.parse(get(TS, j));
                    // Ignore repeated scanId pulls from trigger bounces or reboot retries.
                    if (!seen.add(id)) { emit(p, "parcel.scan.acks", trk, sh, id, "ack", "DUPLICATE_IGNORED"); continue; }
                    // Register boxes assigned to today's shift before route scans arrive.
                    if ("MANIFESTED".equals(st)) {
                        man.put(trk, new Entry(sh, hub, rt));
                        save(trk, new Scan(id, sh, st, hub, rt, ts));
                        emit(p, "parcel.scan.acks", trk, sh, id, "ack", "MANIFEST_ACK");
                        continue;
                    }
                    // Roll up delivered pieces per shelf to catch open and partial stops.
                    if ("CLOSE_SHIFT".equals(st)) {
                        Map<String, int[]> byShelf = new LinkedHashMap<>();
                        for (var e : man.entrySet()) {
                            if (!rt.equals(e.getValue().rt())) continue;
                            int[] t = byShelf.computeIfAbsent(e.getValue().shelf(), k -> new int[2]);
                            t[0]++;
                            if (done(tl.getOrDefault(e.getKey(), List.of()))) t[1]++;
                            else emit(p, "parcel.exceptions", e.getKey(), e.getValue().shelf(), id, "reason", "UNCLOSED_STOP");
                        }
                        int open = 0, part = 0;
                        for (var se : byShelf.entrySet()) {
                            if (se.getValue()[1] == 0) open++;
                            else if (se.getValue()[1] < se.getValue()[0]) {
                                part++;
                                emit(p, "parcel.exceptions", "STOP-" + se.getKey(), se.getKey(), id, "reason", "PARTIAL_STOP");
                            }
                        }
                        emit(p, "parcel.scan.acks", trk, "ALL", id, "ack", "CLOSED_OPEN_" + open + "_PARTIAL_" + part);
                        System.out.println("[JAVA ENGINE] CLOSE_SHIFT stops=" + byShelf.size() + " open=" + open + " partial=" + part);
                        continue;
                    }
                    // Reject unreadable barcode pulls before touching parcel state.
                    if ("UNKNOWN_BARCODE".equals(trk) || "BAD_READ".equals(st)) {
                        emit(p, "parcel.exceptions", trk, sh, id, "reason", "SCANNER_READ_ERROR");
                        emit(p, "parcel.scan.acks", trk, sh, id, "ack", "REJECTED_BAD_SCAN");
                        continue;
                    }
                    // Block unmanifested boxes from bypassing hub and route checks.
                    Entry m = man.get(trk);
                    if (m == null) { emit(p, "parcel.exceptions", trk, sh, id, "reason", "UNMANIFESTED_PACKAGE"); emit(p, "parcel.scan.acks", trk, sh, id, "ack", "REJECTED_UNMANIFESTED"); continue; }
                    List<Scan> ex = tl.getOrDefault(trk, List.of());
                    // Lock completed deliveries against frozen-screen double-taps.
                    if (done(ex)) { emit(p, "parcel.scan.acks", trk, sh, id, "ack", "REJECTED_ALREADY_DELIVERED"); continue; }
                    // Catch hub and route misloads before dispatch.
                    if (("PICKED_UP".equals(st) || "ORIGIN_SORT".equals(st)) && !m.hub().equals(hub)) { emit(p, "parcel.exceptions", trk, sh, id, "reason", "MISLOAD_FACILITY"); emit(p, "parcel.scan.acks", trk, sh, id, "ack", "REJECTED_MISLOAD"); continue; }
                    if (!m.rt().equals(rt)) { emit(p, "parcel.exceptions", trk, sh, id, "reason", "MISLOAD_ROUTE"); emit(p, "parcel.scan.acks", trk, sh, id, "ack", "REJECTED_MISLOAD"); continue; }
                    // Merge with buffered dead-zone scans and sort by device eventTime.
                    Scan in = new Scan(id, sh, st, hub, rt, ts);
                    List<Scan> cand = new ArrayList<>(ex);
                    cand.addAll(pend.getOrDefault(trk, List.of()));
                    cand.add(in);
                    cand.sort(Comparator.comparing(Scan::ts));
                    if (valid(cand)) {
                        Set<String> old = new HashSet<>();
                        ex.forEach(s -> old.add(s.id()));
                        tl.put(trk, cand);
                        pend.remove(trk);
                        for (Scan s : cand) if (old.add(s.id())) {
                            save(trk, s);
                            p.send(new ProducerRecord<>("parcel.state.updated", trk, s.st()));
                            emit(p, "parcel.scan.acks", trk, s.shelf(), s.id(), "ack", "ACCEPTED");
                        }
                    } else if ("DELIVERED".equals(st)) {
                        emit(p, "parcel.exceptions", trk, sh, id, "reason", "INVALID_TRANSITION");
                        emit(p, "parcel.scan.acks", trk, sh, id, "ack", "REJECTED_INVALID_JUMP");
                    } else {
                        pend.computeIfAbsent(trk, k -> new ArrayList<>()).add(in);
                        emit(p, "parcel.scan.acks", trk, sh, id, "ack", "BUFFERED_OUT_OF_ORDER");
                    }
                }
            }
        }
    }
}
