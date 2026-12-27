package dongtingworker;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

public final class Main {
    public static void main(String[] args) throws Exception {
        PrintStream protocol = System.out;
        System.setOut(System.err);

        String endpointsDir = "";
        String pingAddr = "";
        boolean pingCluster = false;
        String httpListen = "";
        String dongtingAddr = "";
        boolean verify = false;
        String nodeUrl = "";
        String history = "";
        String trialDir = "";

        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "-endpoints-dir":
                    endpointsDir = args[++i];
                    break;
                case "-ping":
                    pingAddr = args[++i];
                    break;
                case "-ping-cluster":
                    pingCluster = true;
                    break;
                case "-http-bridge":
                    httpListen = args[++i];
                    break;
                case "-dongting":
                    dongtingAddr = args[++i];
                    break;
                case "-verify-convergence":
                    verify = true;
                    break;
                case "-node-url":
                    nodeUrl = args[++i];
                    break;
                case "-history":
                    history = args[++i];
                    break;
                case "-trial-dir":
                    trialDir = args[++i];
                    break;
                default:
                    System.err.println("unknown arg: " + args[i]);
                    System.exit(2);
            }
        }

        if (pingCluster || !pingAddr.isEmpty()) {
            String servers = pingCluster ? loadServers(endpointsDir) : ("1," + pingAddr);
            try (Kv kv = new Kv(servers, 2000)) {
                kv.ping();
            }
            return;
        }
        if (!httpListen.isEmpty()) {
            String servers = !endpointsDir.isEmpty() ? loadServers(endpointsDir)
                    : (dongtingAddr.isEmpty() ? "" : "1," + dongtingAddr);
            if (servers.isEmpty()) {
                throw new IllegalArgumentException("-http-bridge requires -dongting or -endpoints-dir");
            }
            HttpBridge.serve(httpListen, servers);
            return;
        }
        if (verify) {
            String digest = Convergence.verify(nodeUrl, history, trialDir);
            protocol.print(digest);
            protocol.flush();
            return;
        }

        String servers = loadServers(endpointsDir);
        runPipe(protocol, servers);
    }

    static String loadServers(String dir) throws Exception {
        if (dir != null && !dir.isEmpty()) {
            Path spec = Path.of(dir, "dongting_servers");
            if (Files.exists(spec)) {
                String text = Files.readString(spec).trim();
                if (!text.isEmpty()) {
                    return text;
                }
            }
        }
        List<String> out = new ArrayList<>();
        if (dir != null && !dir.isEmpty()) {
            for (int i = 0; i < 3; i++) {
                Path p = Path.of(dir, "service_" + i);
                if (Files.exists(p)) {
                    String port = Files.readString(p).trim();
                    if (!port.isEmpty()) {
                        out.add("127.0.0.1:" + port);
                    }
                }
            }
        }
        if (out.isEmpty()) {
            String env = System.getenv("DONGTING_ADDRS");
            if (env != null && !env.isBlank()) {
                for (String part : env.split(",")) {
                    String a = part.trim();
                    if (!a.isEmpty()) {
                        out.add(a);
                    }
                }
            }
        }
        if (out.isEmpty()) {
            String fuss = System.getenv("FUSS_CLIENT_ADDRS");
            if (fuss != null && !fuss.isBlank()) {
                for (String part : fuss.split(",")) {
                    String a = part.trim();
                    if (!a.isEmpty()) {
                        out.add(a);
                    }
                }
            }
        }
        if (out.size() != 3) {
            throw new IllegalArgumentException("need 3 Dongting service endpoints, got " + out.size());
        }
        return Kv.serversFromEndpoints(out);
    }

    private static void runPipe(PrintStream protocol, String servers) throws Exception {
        Kv kv = null;
        BufferedReader in = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
        String line;
        while ((line = in.readLine()) != null) {
            if (line.isBlank()) {
                continue;
            }
            Codec.Request req;
            try {
                req = Codec.parseRequest(line);
            } catch (RuntimeException e) {
                protocol.println(Codec.info(0, "bad json: " + e.getMessage()));
                protocol.flush();
                continue;
            }
            try {
                if ("init".equals(req.op)) {
                    if (kv != null) {
                        kv.close();
                    }
                    kv = new Kv(servers, 2000);
                    protocol.println(Codec.okInit(req.id));
                    protocol.flush();
                    continue;
                }
                if ("shutdown".equals(req.op)) {
                    if (kv != null) {
                        kv.close();
                        kv = null;
                    }
                    protocol.println(Codec.ok(req.id));
                    protocol.flush();
                    return;
                }
                if (kv == null) {
                    kv = new Kv(servers, req.timeoutMs > 0 ? req.timeoutMs : 2000);
                }
                protocol.println(handle(kv, req));
                protocol.flush();
            } catch (IllegalArgumentException e) {
                protocol.println(Codec.fail(req.id, e.getMessage()));
                protocol.flush();
            } catch (Exception e) {
                protocol.println(Codec.info(req.id, e.getClass().getSimpleName() + ": " + e.getMessage()));
                protocol.flush();
                if (kv != null) {
                    try {
                        kv.close();
                    } catch (Exception ignored) {
                    }
                    kv = null;
                }
            }
        }
        if (kv != null) {
            kv.close();
        }
    }

    private static String handle(Kv kv, Codec.Request req) {
        switch (req.op) {
            case "put":
                kv.put(req.key, req.value);
                return Codec.ok(req.id);
            case "get":
                String got = kv.get(req.key);
                if (got == null) {
                    return Codec.okGet(req.id, false, "");
                }
                return Codec.okGet(req.id, true, got);
            case "cas":
                String neu = req.neu.isEmpty() ? req.value : req.neu;
                boolean ok = kv.cas(req.key, req.old, neu);
                return ok ? Codec.ok(req.id) : Codec.fail(req.id, "cas mismatch");
            case "delete":
                Kv.checkKey(req.key);
                kv.remove(req.key);
                return Codec.ok(req.id);
            default:
                return Codec.fail(req.id, "unsupported op");
        }
    }
}
