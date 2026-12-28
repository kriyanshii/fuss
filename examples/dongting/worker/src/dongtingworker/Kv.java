package dongtingworker;

import com.github.dtprj.dongting.dtkv.KvClient;
import com.github.dtprj.dongting.dtkv.KvNode;
import com.github.dtprj.dongting.net.NioClientConfig;
import com.github.dtprj.dongting.raft.RaftClientConfig;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

/** KvClient helper. Keys never contain '.'; values are never empty. */
public final class Kv implements AutoCloseable {
    public static final int GROUP_ID = 1;
    public static final int[] MEMBERS = {1, 2, 3};

    private final KvClient client;
    private final List<String> endpoints;

    public Kv(List<String> endpoints, long timeoutMs) throws Exception {
        this(serversFromEndpoints(endpoints), timeoutMs);
    }

    public Kv(String servers, long timeoutMs) throws Exception {
        if (servers == null || servers.isBlank()) {
            throw new IllegalArgumentException("no Dongting service endpoints");
        }
        this.endpoints = new ArrayList<>();
        for (String part : servers.split(";")) {
            String p = part.trim();
            if (p.isEmpty()) {
                continue;
            }
            int comma = p.indexOf(',');
            if (comma <= 0 || comma == p.length() - 1) {
                throw new IllegalArgumentException("bad servers entry: " + p);
            }
            this.endpoints.add(p.substring(comma + 1));
        }
        long rpc = timeoutMs > 0 ? timeoutMs : 2000;
        RaftClientConfig raft = new RaftClientConfig();
        raft.rpcTimeoutMillis = rpc;
        NioClientConfig nio = new NioClientConfig("dongtingworker");
        nio.connectTimeoutMillis = (int) Math.min(rpc, 3000);
        this.client = new KvClient(new com.github.dtprj.dongting.dtkv.KvClientConfig(), raft, nio);
        this.client.start();
        this.client.getRaftClient().clientAddNode(servers);
        this.client.getRaftClient().getGroupInfoManager().addOrUpdateGroup(GROUP_ID, MEMBERS);
    }

    static String serversFromEndpoints(List<String> endpoints) {
        if (endpoints == null || endpoints.isEmpty()) {
            throw new IllegalArgumentException("no Dongting service endpoints");
        }
        StringBuilder servers = new StringBuilder();
        for (int i = 0; i < endpoints.size(); i++) {
            if (i > 0) {
                servers.append(';');
            }
            servers.append(i + 1).append(',').append(endpoints.get(i));
        }
        return servers.toString();
    }

    public List<String> endpoints() {
        return endpoints;
    }

    public static void checkKey(String key) {
        if (key == null || key.isEmpty()) {
            throw new IllegalArgumentException("empty key");
        }
        if (key.indexOf('.') >= 0) {
            throw new IllegalArgumentException("key contains '.'");
        }
    }

    public static void checkValue(String value) {
        if (value == null || value.isEmpty()) {
            throw new IllegalArgumentException("empty value");
        }
    }

    public void put(String key, String value) {
        checkKey(key);
        checkValue(value);
        client.put(GROUP_ID, bytes(key), bytes(value));
    }

    public String get(String key) {
        checkKey(key);
        KvNode node = client.get(GROUP_ID, bytes(key));
        if (node == null || node.data == null) {
            return null;
        }
        return new String(node.data, StandardCharsets.UTF_8);
    }

    public boolean cas(String key, String old, String neu) {
        checkKey(key);
        byte[] expect = (old == null || old.isEmpty()) ? null : bytes(old);
        if (neu == null || neu.isEmpty()) {
            throw new IllegalArgumentException("empty cas new value");
        }
        return client.compareAndSet(GROUP_ID, bytes(key), expect, bytes(neu));
    }

    public void remove(String key) {
        checkKey(key);
        client.remove(GROUP_ID, bytes(key));
    }

    public void ping() {
        client.get(GROUP_ID, bytes("fussready"));
    }

    @Override
    public void close() {
        client.stop(new com.github.dtprj.dongting.common.DtTime(3, TimeUnit.SECONDS));
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }
}
