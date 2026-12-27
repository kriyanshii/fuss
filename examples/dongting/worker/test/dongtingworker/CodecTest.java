package dongtingworker;

public final class CodecTest {
    public static void main(String[] args) {
        Codec.Request init = Codec.parseRequest(
                "{\"id\":0,\"op\":\"init\",\"worker_id\":0,\"addrs\":[\"127.0.0.1:8001\"]}");
        check(init.id == 0, "init id");
        check("init".equals(init.op), "init op");
        check(init.addrs.size() == 1 && "127.0.0.1:8001".equals(init.addrs.get(0)), "init addrs");

        Codec.Request put = Codec.parseRequest(
                "{\"id\":1,\"op\":\"put\",\"target\":\"127.0.0.1:8001\",\"key\":\"k0\",\"value\":\"v0\",\"timeout_ms\":2000}");
        check(put.id == 1 && "k0".equals(put.key) && "v0".equals(put.value), "put fields");
        check(put.timeoutMs == 2000, "timeout");

        Codec.Request cas = Codec.parseRequest(
                "{\"id\":4,\"op\":\"cas\",\"key\":\"k0\",\"old\":\"v0\",\"new\":\"v1\"}");
        check("v0".equals(cas.old) && "v1".equals(cas.neu), "cas fields");

        Codec.Request escaped = Codec.parseRequest(
                "{\"id\":2,\"op\":\"get\",\"key\":\"k0\",\"value\":\"a\\\"b\"}");
        check("a\"b".equals(escaped.value), "escaped value");

        String get = Codec.okGet(2, true, "v0");
        check(get.contains("\"found\":true") && get.contains("\"value\":\"v0\""), "ok get");
        String miss = Codec.okGet(3, false, "");
        check(miss.contains("\"found\":false") && !miss.contains("\"value\""), "ok miss");
        check(Codec.okInit(0).contains("\"protocol\":1"), "init reply");
        check(Codec.escape("a\"b").equals("a\\\"b"), "escape");

        boolean threw = false;
        try {
            Codec.parseRequest("not-json");
        } catch (RuntimeException e) {
            threw = true;
        }
        check(threw, "reject non-json");
        System.out.println("CodecTest PASS");
    }

    private static void check(boolean ok, String name) {
        if (!ok) {
            throw new AssertionError(name);
        }
    }
}
