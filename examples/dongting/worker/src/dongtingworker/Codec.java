package dongtingworker;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Minimal NDJSON codec for Fuss pipe_kv protocol 1. JDK only. */
public final class Codec {
    private Codec() {}

    public static final class Request {
        public long id;
        public String op = "";
        public int workerId;
        public List<String> addrs = new ArrayList<>();
        public String target = "";
        public String key = "";
        public String value = "";
        public String old = "";
        public String neu = "";
        public long timeoutMs;
    }

    public static Request parseRequest(String line) {
        Object parsed = new Parser(line).parseValue();
        if (!(parsed instanceof Map)) {
            throw new IllegalArgumentException("request is not a JSON object");
        }
        @SuppressWarnings("unchecked")
        Map<String, Object> obj = (Map<String, Object>) parsed;
        Request req = new Request();
        req.id = asLong(obj.get("id"), 0);
        req.op = asString(obj.get("op"));
        req.workerId = (int) asLong(obj.get("worker_id"), 0);
        req.target = asString(obj.get("target"));
        req.key = asString(obj.get("key"));
        req.value = asString(obj.get("value"));
        req.old = asString(obj.get("old"));
        req.neu = asString(obj.get("new"));
        req.timeoutMs = asLong(obj.get("timeout_ms"), 0);
        Object addrs = obj.get("addrs");
        if (addrs instanceof List) {
            for (Object a : (List<?>) addrs) {
                req.addrs.add(asString(a));
            }
        }
        return req;
    }

    public static String ok(long id) {
        return "{\"id\":" + id + ",\"status\":\"ok\"}";
    }

    public static String okInit(long id) {
        return "{\"id\":" + id + ",\"status\":\"ok\",\"protocol\":1}";
    }

    public static String okGet(long id, boolean found, String value) {
        StringBuilder sb = new StringBuilder();
        sb.append("{\"id\":").append(id).append(",\"status\":\"ok\",\"found\":").append(found);
        if (found) {
            sb.append(",\"value\":\"").append(escape(value)).append('"');
        }
        sb.append('}');
        return sb.toString();
    }

    public static String fail(long id, String error) {
        return "{\"id\":" + id + ",\"status\":\"fail\",\"error\":\"" + escape(error) + "\"}";
    }

    public static String info(long id, String error) {
        return "{\"id\":" + id + ",\"status\":\"info\",\"error\":\"" + escape(error) + "\"}";
    }

    public static String escape(String s) {
        if (s == null) {
            return "";
        }
        StringBuilder sb = new StringBuilder(s.length() + 8);
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"':
                    sb.append("\\\"");
                    break;
                case '\\':
                    sb.append("\\\\");
                    break;
                case '\n':
                    sb.append("\\n");
                    break;
                case '\r':
                    sb.append("\\r");
                    break;
                case '\t':
                    sb.append("\\t");
                    break;
                default:
                    if (c < 0x20) {
                        sb.append(String.format("\\u%04x", (int) c));
                    } else {
                        sb.append(c);
                    }
            }
        }
        return sb.toString();
    }

    private static String asString(Object v) {
        return v == null ? "" : String.valueOf(v);
    }

    private static long asLong(Object v, long fallback) {
        if (v instanceof Number) {
            return ((Number) v).longValue();
        }
        if (v instanceof String && !((String) v).isEmpty()) {
            return Long.parseLong((String) v);
        }
        return fallback;
    }

    private static final class Parser {
        private final String s;
        private int i;

        Parser(String s) {
            this.s = s == null ? "" : s;
        }

        Object parseValue() {
            skipWs();
            if (i >= s.length()) {
                throw new IllegalArgumentException("empty JSON");
            }
            char c = s.charAt(i);
            if (c == '{') {
                return parseObject();
            }
            if (c == '[') {
                return parseArray();
            }
            if (c == '"') {
                return parseString();
            }
            if (c == 't' || c == 'f' || c == 'n') {
                return parseLiteral();
            }
            return parseNumber();
        }

        private Map<String, Object> parseObject() {
            expect('{');
            Map<String, Object> out = new LinkedHashMap<>();
            skipWs();
            if (peek('}')) {
                i++;
                return out;
            }
            while (true) {
                skipWs();
                String key = parseString();
                skipWs();
                expect(':');
                Object val = parseValue();
                out.put(key, val);
                skipWs();
                if (peek('}')) {
                    i++;
                    return out;
                }
                expect(',');
            }
        }

        private List<Object> parseArray() {
            expect('[');
            List<Object> out = new ArrayList<>();
            skipWs();
            if (peek(']')) {
                i++;
                return out;
            }
            while (true) {
                out.add(parseValue());
                skipWs();
                if (peek(']')) {
                    i++;
                    return out;
                }
                expect(',');
            }
        }

        private String parseString() {
            expect('"');
            StringBuilder sb = new StringBuilder();
            while (i < s.length()) {
                char c = s.charAt(i++);
                if (c == '"') {
                    return sb.toString();
                }
                if (c == '\\') {
                    if (i >= s.length()) {
                        throw new IllegalArgumentException("unterminated escape");
                    }
                    char e = s.charAt(i++);
                    switch (e) {
                        case '"':
                        case '\\':
                        case '/':
                            sb.append(e);
                            break;
                        case 'b':
                            sb.append('\b');
                            break;
                        case 'f':
                            sb.append('\f');
                            break;
                        case 'n':
                            sb.append('\n');
                            break;
                        case 'r':
                            sb.append('\r');
                            break;
                        case 't':
                            sb.append('\t');
                            break;
                        case 'u':
                            if (i + 4 > s.length()) {
                                throw new IllegalArgumentException("bad unicode escape");
                            }
                            int cp = Integer.parseInt(s.substring(i, i + 4), 16);
                            sb.append((char) cp);
                            i += 4;
                            break;
                        default:
                            throw new IllegalArgumentException("bad escape \\" + e);
                    }
                } else {
                    sb.append(c);
                }
            }
            throw new IllegalArgumentException("unterminated string");
        }

        private Object parseLiteral() {
            if (s.startsWith("true", i)) {
                i += 4;
                return Boolean.TRUE;
            }
            if (s.startsWith("false", i)) {
                i += 5;
                return Boolean.FALSE;
            }
            if (s.startsWith("null", i)) {
                i += 4;
                return null;
            }
            throw new IllegalArgumentException("bad literal at " + i);
        }

        private Number parseNumber() {
            int start = i;
            if (peek('-')) {
                i++;
            }
            while (i < s.length() && Character.isDigit(s.charAt(i))) {
                i++;
            }
            if (i == start || (i == start + 1 && s.charAt(start) == '-')) {
                throw new IllegalArgumentException("bad number at " + start);
            }
            return Long.parseLong(s.substring(start, i));
        }

        private void skipWs() {
            while (i < s.length()) {
                char c = s.charAt(i);
                if (c == ' ' || c == '\n' || c == '\r' || c == '\t') {
                    i++;
                } else {
                    return;
                }
            }
        }

        private boolean peek(char c) {
            return i < s.length() && s.charAt(i) == c;
        }

        private void expect(char c) {
            skipWs();
            if (!peek(c)) {
                throw new IllegalArgumentException("expected '" + c + "' at " + i);
            }
            i++;
        }
    }
}
