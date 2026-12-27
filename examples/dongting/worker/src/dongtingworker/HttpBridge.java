package dongtingworker;

import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CountDownLatch;

/** GET /kv/&lt;key&gt; for Fuss pipe_kv read-back after workers stop. */
public final class HttpBridge {
    private HttpBridge() {}

    public static void serve(String listen, String servers) throws Exception {
        String[] hp = listen.split(":");
        String host = hp[0];
        int port = Integer.parseInt(hp[1]);
        Kv kv = connect(servers);
        HttpServer server = HttpServer.create(new InetSocketAddress(host, port), 0);
        server.createContext("/kv/", exchange -> {
            try {
                if (!"GET".equals(exchange.getRequestMethod())) {
                    exchange.sendResponseHeaders(405, -1);
                    return;
                }
                String path = exchange.getRequestURI().getPath();
                String key = path.substring("/kv/".length());
                if (key.isEmpty() || key.indexOf('/') >= 0) {
                    byte[] body = "bad key".getBytes(StandardCharsets.UTF_8);
                    exchange.sendResponseHeaders(400, body.length);
                    try (OutputStream os = exchange.getResponseBody()) {
                        os.write(body);
                    }
                    return;
                }
                String value;
                try {
                    value = kv.get(key);
                } catch (Exception e) {
                    byte[] body = String.valueOf(e.getMessage()).getBytes(StandardCharsets.UTF_8);
                    exchange.sendResponseHeaders(503, body.length);
                    try (OutputStream os = exchange.getResponseBody()) {
                        os.write(body);
                    }
                    return;
                }
                if (value == null) {
                    exchange.sendResponseHeaders(404, -1);
                    return;
                }
                byte[] body = value.getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "text/plain");
                exchange.sendResponseHeaders(200, body.length);
                try (OutputStream os = exchange.getResponseBody()) {
                    os.write(body);
                }
            } catch (IOException e) {
                exchange.close();
            }
        });
        server.start();
        System.err.println("dongtingworker http bridge on " + listen + " -> " + servers);
        CountDownLatch stop = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            server.stop(0);
            kv.close();
            stop.countDown();
        }));
        stop.await();
    }

    private static Kv connect(String servers) throws Exception {
        Exception last = null;
        for (int i = 0; i < 60; i++) {
            try {
                Kv kv = new Kv(servers, 2000);
                kv.ping();
                return kv;
            } catch (Exception e) {
                last = e;
                Thread.sleep(500);
            }
        }
        throw last != null ? last : new IllegalStateException("bridge connect failed");
    }
}
