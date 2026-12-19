package com.zifang.z.beat.config;

import com.zifang.util.json.JsonUtil;

import java.io.IOException;
import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

/**
 * z-beat 配置：一个 JSON 文件描述本机要持续吃哪些文件、发到哪里、状态存在哪。
 */
public final class BeatConfig {

    public final String instanceId;
    public final Output output;
    public final Registry registry;
    public final Http http;
    public final List<LogInput> inputs;

    private BeatConfig(String instanceId, Output output, Registry registry, Http http,
                       List<LogInput> inputs) {
        this.instanceId = instanceId;
        this.output = output;
        this.registry = registry;
        this.http = http;
        this.inputs = Collections.unmodifiableList(inputs);
    }

    public static BeatConfig load(Path path) throws IOException {
        if (path == null) {
            throw new IllegalArgumentException("配置文件路径不能为空");
        }
        String text = new String(Files.readAllBytes(path), StandardCharsets.UTF_8);
        String trimmed = text.trim();
        if (trimmed.isEmpty()) {
            throw new IllegalArgumentException("配置文件为空: " + path);
        }
        try {
            // parseToMap 把嵌套对象解析成 JsonObject（不是 Map），先 toPlainValue 转成纯 Map/List 再取配置。
            Object plain = JsonUtil.toPlainValue(JsonUtil.parse(trimmed));
            if (!(plain instanceof Map)) {
                throw new IllegalArgumentException("配置根节点必须是 JSON 对象");
            }
            @SuppressWarnings("unchecked")
            Map<String, Object> root = (Map<String, Object>) plain;
            return fromMap(root);
        } catch (IllegalArgumentException e) {
            throw e;
        } catch (RuntimeException e) {
            throw new IllegalArgumentException("配置解析失败: " + e.getMessage(), e);
        }
    }

    @SuppressWarnings("unchecked")
    public static BeatConfig fromMap(Map<String, Object> root) {
        if (root == null) {
            throw new IllegalArgumentException("配置根节点必须是 JSON 对象");
        }
        String instanceId = str(root, "instanceId", defaultHostname());
        if (instanceId.trim().isEmpty()) {
            throw new IllegalArgumentException("instanceId 不能为空");
        }
        Output output = Output.fromMap(map(root, "output"));
        Registry registry = Registry.fromMap(map(root, "registry"));
        Http http = Http.fromMap(map(root, "http"));

        Object inputsObj = root.get("inputs");
        if (!(inputsObj instanceof List)) {
            throw new IllegalArgumentException("inputs 必须是数组且至少包含一个输入");
        }
        List<LogInput> inputs = new ArrayList<>();
        int idx = 0;
        for (Object item : (List<Object>) inputsObj) {
            if (!(item instanceof Map)) {
                throw new IllegalArgumentException("inputs[" + idx + "] 必须是对象");
            }
            Map<String, Object> m = (Map<String, Object>) item;
            String type = str(m, "type", "log");
            if (!"log".equalsIgnoreCase(type)) {
                throw new IllegalArgumentException("inputs[" + idx + "].type 暂只支持 log，收到: " + type);
            }
            inputs.add(LogInput.fromMap(m, idx));
            idx++;
        }
        if (inputs.isEmpty()) {
            throw new IllegalArgumentException("inputs 至少包含一个输入");
        }
        return new BeatConfig(instanceId, output, registry, http, inputs);
    }

    private static String defaultHostname() {
        try {
            return InetAddress.getLocalHost().getHostName();
        } catch (Exception e) {
            return "localhost";
        }
    }

    public static final class Output {
        public final String host;
        public final int port;
        public final String authTokenEnv;
        public final String authTokenFile;
        public final int connectTimeoutMs;
        public final int batchSize;
        public final long flushIntervalMs;
        public final int maxBatchBytes;
        public final long retryBackoffMs;
        public final long maxRetryBackoffMs;
        public final long heartbeatIntervalMs;

        private Output(String host, int port, String authTokenEnv, String authTokenFile,
                       int connectTimeoutMs, int batchSize, long flushIntervalMs,
                       int maxBatchBytes, long retryBackoffMs, long maxRetryBackoffMs,
                       long heartbeatIntervalMs) {
            this.host = host;
            this.port = port;
            this.authTokenEnv = authTokenEnv;
            this.authTokenFile = authTokenFile;
            this.connectTimeoutMs = connectTimeoutMs;
            this.batchSize = batchSize;
            this.flushIntervalMs = flushIntervalMs;
            this.maxBatchBytes = maxBatchBytes;
            this.retryBackoffMs = retryBackoffMs;
            this.maxRetryBackoffMs = maxRetryBackoffMs;
            this.heartbeatIntervalMs = heartbeatIntervalMs;
        }

        static Output fromMap(Map<String, Object> m) {
            String host = str(m, "host", "");
            if (host.trim().isEmpty()) {
                throw new IllegalArgumentException("output.host 必填");
            }
            int port = intVal(m, "port", 14300);
            if (port <= 0 || port > 65535) {
                throw new IllegalArgumentException("output.port 非法: " + port);
            }
            String env = str(m, "authTokenEnv", "Z_BEAT_COLLECTOR_TOKEN");
            String file = str(m, "authTokenFile", "");
            int connectTimeoutMs = positiveInt(m, "connectTimeoutMs", 3000);
            int batchSize = positiveInt(m, "batchSize", 512);
            long flushIntervalMs = positiveLong(m, "flushIntervalMs", 1000L);
            int maxBatchBytes = positiveInt(m, "maxBatchBytes", 1024 * 1024);
            long backoff = positiveLong(m, "retryBackoffMs", 500L);
            long maxBackoff = positiveLong(m, "maxRetryBackoffMs", 30000L);
            if (maxBackoff < backoff) {
                maxBackoff = backoff;
            }
            long heartbeat = positiveLong(m, "heartbeatIntervalMs", 10000L);
            return new Output(host.trim(), port, env == null ? "" : env.trim(),
                    file == null ? "" : file.trim(), connectTimeoutMs, batchSize,
                    flushIntervalMs, maxBatchBytes, backoff, maxBackoff, heartbeat);
        }

        /**
         * 解析共享密钥：只从环境变量或文件读，配置里不放明文密钥。
         * 返回 null 表示未配置（不发送 AUTH 帧）。
         */
        public String resolveAuthToken() {
            String value = null;
            if (!authTokenEnv.isEmpty()) {
                value = System.getenv(authTokenEnv);
                if (value == null || value.trim().isEmpty()) {
                    value = System.getProperty(authTokenEnv);
                }
            }
            if ((value == null || value.trim().isEmpty()) && !authTokenFile.isEmpty()) {
                try {
                    value = new String(Files.readAllBytes(Path.of(authTokenFile)), StandardCharsets.UTF_8).trim();
                } catch (IOException e) {
                    throw new IllegalArgumentException("读取 output.authTokenFile 失败: " + e.getMessage(), e);
                }
            }
            if (value == null || value.trim().isEmpty()) {
                return null;
            }
            return value.trim();
        }
    }

    public static final class Registry {
        public final String path;

        private Registry(String path) {
            this.path = path;
        }

        static Registry fromMap(Map<String, Object> m) {
            return new Registry(str(m, "path", "data/registry.json"));
        }
    }

    public static final class Http {
        public final boolean enabled;
        public final String host;
        public final int port;

        private Http(boolean enabled, String host, int port) {
            this.enabled = enabled;
            this.host = host;
            this.port = port;
        }

        static Http fromMap(Map<String, Object> m) {
            boolean enabled = boolVal(m, "enabled", true);
            String host = str(m, "host", "127.0.0.1");
            int port = intVal(m, "port", 5066);
            if (enabled && (port < 0 || port > 65535)) {
                throw new IllegalArgumentException("http.port 非法: " + port);
            }
            return new Http(enabled, host, port);
        }
    }

    public static final class LogInput {
        public final String id;
        public final List<String> paths;
        public final Map<String, String> fields;
        public final Multiline multiline;
        public final JsonOptions json;
        public final long scanIntervalMs;
        public final long closeInactiveMs;
        public final int maxLineBytes;

        private LogInput(String id, List<String> paths, Map<String, String> fields,
                         Multiline multiline, JsonOptions json, long scanIntervalMs,
                         long closeInactiveMs, int maxLineBytes) {
            this.id = id;
            this.paths = Collections.unmodifiableList(paths);
            this.fields = Collections.unmodifiableMap(fields);
            this.multiline = multiline;
            this.json = json;
            this.scanIntervalMs = scanIntervalMs;
            this.closeInactiveMs = closeInactiveMs;
            this.maxLineBytes = maxLineBytes;
        }

        @SuppressWarnings("unchecked")
        static LogInput fromMap(Map<String, Object> m, int index) {
            String id = str(m, "id", "log-" + index);
            if (id.trim().isEmpty()) {
                throw new IllegalArgumentException("inputs[" + index + "].id 不能为空");
            }
            Object pathsObj = m.get("paths");
            if (!(pathsObj instanceof List) || ((List<?>) pathsObj).isEmpty()) {
                throw new IllegalArgumentException("inputs[" + index + "].paths 必须是非空数组");
            }
            List<String> paths = new ArrayList<>();
            for (Object p : (List<?>) pathsObj) {
                if (!(p instanceof String) || ((String) p).trim().isEmpty()) {
                    throw new IllegalArgumentException("inputs[" + index + "].paths 元素必须是非空字符串");
                }
                paths.add(((String) p).trim());
            }
            Map<String, String> fields = new LinkedHashMap<>();
            Object fieldsObj = m.get("fields");
            if (fieldsObj instanceof Map) {
                for (Map.Entry<?, ?> e : ((Map<?, ?>) fieldsObj).entrySet()) {
                    if (e.getKey() != null && e.getValue() != null) {
                        fields.put(String.valueOf(e.getKey()), String.valueOf(e.getValue()));
                    }
                }
            }
            Multiline multiline = Multiline.fromMap(map(m, "multiline"));
            JsonOptions json = JsonOptions.fromMap(map(m, "json"));
            long scanIntervalMs = positiveLong(m, "scanIntervalMs", 1000L);
            long closeInactiveMs = positiveLong(m, "closeInactiveMs", 300000L);
            int maxLineBytes = positiveInt(m, "maxLineBytes", 1024 * 1024);
            return new LogInput(id.trim(), paths, fields, multiline, json,
                    scanIntervalMs, closeInactiveMs, maxLineBytes);
        }
    }

    public static final class Multiline {
        public final Pattern pattern;
        public final boolean negate;
        public final int maxLines;
        public final long timeoutMs;

        private Multiline(Pattern pattern, boolean negate, int maxLines, long timeoutMs) {
            this.pattern = pattern;
            this.negate = negate;
            this.maxLines = maxLines;
            this.timeoutMs = timeoutMs;
        }

        static Multiline fromMap(Map<String, Object> m) {
            String raw = str(m, "pattern", "");
            if (raw.isEmpty()) {
                return null;
            }
            Pattern compiled;
            try {
                compiled = Pattern.compile(raw);
            } catch (PatternSyntaxException e) {
                throw new IllegalArgumentException("multiline.pattern 非法正则: " + e.getMessage(), e);
            }
            boolean negate = boolVal(m, "negate", false);
            int maxLines = positiveInt(m, "maxLines", 500);
            long timeoutMs = nonNegativeLong(m, "timeoutMs", 2000L);
            return new Multiline(compiled, negate, maxLines, timeoutMs);
        }

        /** negate=false：匹配 pattern 的行开新记录；negate=true：不匹配的行开新记录。 */
        public boolean isStart(String line) {
            boolean matches = pattern.matcher(line).find();
            return negate != matches;
        }
    }

    public static final class JsonOptions {
        public final boolean enabled;
        public final String messageKey;
        public final String levelKey;
        public final String timestampKey;

        private JsonOptions(boolean enabled, String messageKey, String levelKey, String timestampKey) {
            this.enabled = enabled;
            this.messageKey = messageKey;
            this.levelKey = levelKey;
            this.timestampKey = timestampKey;
        }

        static JsonOptions fromMap(Map<String, Object> m) {
            return new JsonOptions(boolVal(m, "enabled", false),
                    str(m, "messageKey", "message"),
                    str(m, "levelKey", "level"),
                    str(m, "timestampKey", "timestamp"));
        }
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> map(Map<String, Object> parent, String key) {
        Object v = parent.get(key);
        if (v instanceof Map) {
            return (Map<String, Object>) v;
        }
        return Collections.emptyMap();
    }

    private static String str(Map<String, Object> m, String key, String fallback) {
        Object v = m.get(key);
        if (v == null) return fallback;
        String s = String.valueOf(v);
        return s;
    }

    private static int intVal(Map<String, Object> m, String key, int fallback) {
        Object v = m.get(key);
        if (v == null) return fallback;
        if (v instanceof Number) return ((Number) v).intValue();
        try {
            return Integer.parseInt(String.valueOf(v).trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(key + " 必须是整数，收到: " + v);
        }
    }

    private static int positiveInt(Map<String, Object> m, String key, int fallback) {
        int v = intVal(m, key, fallback);
        if (v <= 0) {
            throw new IllegalArgumentException(key + " 必须为正整数，收到: " + v);
        }
        return v;
    }

    private static long positiveLong(Map<String, Object> m, String key, long fallback) {
        long v = longVal(m, key, fallback);
        if (v <= 0) {
            throw new IllegalArgumentException(key + " 必须为正整数，收到: " + v);
        }
        return v;
    }

    private static long nonNegativeLong(Map<String, Object> m, String key, long fallback) {
        long v = longVal(m, key, fallback);
        if (v < 0) {
            throw new IllegalArgumentException(key + " 不能为负: " + v);
        }
        return v;
    }

    private static long longVal(Map<String, Object> m, String key, long fallback) {
        Object v = m.get(key);
        if (v == null) return fallback;
        if (v instanceof Number) return ((Number) v).longValue();
        try {
            return Long.parseLong(String.valueOf(v).trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(key + " 必须是整数，收到: " + v);
        }
    }

    private static boolean boolVal(Map<String, Object> m, String key, boolean fallback) {
        Object v = m.get(key);
        if (v == null) return fallback;
        if (v instanceof Boolean) return (Boolean) v;
        String s = String.valueOf(v).trim();
        if ("true".equalsIgnoreCase(s)) return true;
        if ("false".equalsIgnoreCase(s)) return false;
        throw new IllegalArgumentException(key + " 必须是布尔值，收到: " + v);
    }
}
