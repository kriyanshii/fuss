package dongtingworker;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

public final class Convergence {
    private Convergence() {}

    public static String verify(String nodeUrl, String historyPath, String trialDir) throws Exception {
        if (historyPath == null || historyPath.isEmpty()) {
            historyPath = System.getenv("FUSS_HISTORY_PATH");
        }
        if (historyPath == null || historyPath.isEmpty()) {
            fail(trialDir, "FUSS_HISTORY_PATH is empty");
        }
        List<String> lines = Files.readAllLines(Path.of(historyPath), StandardCharsets.UTF_8);
        Map<String, TreeSet<String>> writes = new LinkedHashMap<>();
        TreeSet<String> confirmedKeys = new TreeSet<>();
        int confirmedWrites = 0;
        for (String line : lines) {
            if (line.isBlank()) {
                continue;
            }
            Codec.Request req;
            try {
                req = Codec.parseRequest(line);
            } catch (RuntimeException e) {
                fail(trialDir, "bad history line: " + e.getMessage());
                return "";
            }
            // History records use op/status/key/value. Reuse the request parser
            // and read status from a second parse of the object via a tiny scan.
            String status = extract(line, "status");
            String op = req.op;
            // StatusOK writes are confirmed. StatusInfo writes may still have
            // committed after a timeout, so the live value may be either.
            if (!"ok".equals(status) && !"info".equals(status)) {
                continue;
            }
            if (!"put".equals(op) && !"cas".equals(op)) {
                continue;
            }
            String value = req.value;
            writes.computeIfAbsent(req.key, k -> new TreeSet<>()).add(value);
            if ("ok".equals(status)) {
                confirmedKeys.add(req.key);
                confirmedWrites++;
            }
        }
        if (confirmedWrites == 0) {
            fail(trialDir, "history " + historyPath + " has 0 StatusOK writes");
        }

        StringBuilder dump = new StringBuilder();
        String servers = nodeUrl;
        if (trialDir != null && !trialDir.isEmpty()) {
            servers = Main.loadServers(trialDir);
        } else if (nodeUrl != null && nodeUrl.contains(",")) {
            servers = nodeUrl;
        } else {
            servers = "1," + nodeUrl;
        }
        try (Kv kv = new Kv(servers, 2000)) {
            kv.ping();
            List<String> keys = new ArrayList<>(writes.keySet());
            keys.sort(String::compareTo);
            for (String key : keys) {
                String got = kv.get(key);
                if (got == null) {
                    if (confirmedKeys.contains(key)) {
                        fail(trialDir, "node " + nodeUrl + " missing key " + key);
                    }
                    continue;
                }
                if (!writes.get(key).contains(got)) {
                    fail(trialDir, "node " + nodeUrl + " key " + key + " value " + got
                            + " is not in the StatusOK/StatusInfo write set " + writes.get(key));
                }
                dump.append(key).append('=').append(got).append('\n');
            }
        } catch (Exception e) {
            fail(trialDir, "node " + nodeUrl + " read failed: " + e.getMessage());
        }
        MessageDigest md = MessageDigest.getInstance("SHA-256");
        byte[] sum = md.digest(dump.toString().getBytes(StandardCharsets.UTF_8));
        StringBuilder hex = new StringBuilder();
        for (byte b : sum) {
            hex.append(String.format("%02x", b));
        }
        hex.append('\n');
        return hex.toString();
    }

    private static String extract(String json, String field) {
        String needle = "\"" + field + "\"";
        int i = json.indexOf(needle);
        if (i < 0) {
            return "";
        }
        int colon = json.indexOf(':', i + needle.length());
        if (colon < 0) {
            return "";
        }
        int q1 = json.indexOf('"', colon + 1);
        if (q1 < 0) {
            return "";
        }
        int q2 = json.indexOf('"', q1 + 1);
        if (q2 < 0) {
            return "";
        }
        return json.substring(q1 + 1, q2);
    }

    private static void fail(String trialDir, String msg) throws Exception {
        if (trialDir != null && !trialDir.isEmpty()) {
            Files.writeString(Path.of(trialDir, "verify-errors.log"), msg + "\n",
                    StandardCharsets.UTF_8, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        }
        System.err.println("examples/dongting: " + msg);
        throw new IllegalStateException(msg);
    }
}
