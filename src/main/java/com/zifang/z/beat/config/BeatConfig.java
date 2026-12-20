package com.zifang.z.beat.config;

import com.zifang.util.core.lang.StringUtil;
import com.zifang.util.json.JsonUtil;

import java.io.IOException;
import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

/**
 * z-beat 配置：实例标识、输入源列表、输出列表、位点/落盘盘存、状态口与远端配置拉取。
 *
 * <p>{@code output} 单输出写法保持兼容；{@code outputs} 数组支持同时投递到多个承载
 * （z-observer 帧协议 / HTTP）。批处理参数以第一个输出为准。</p>
 */
public final class BeatConfig {

    public final String instanceId;
    /** 第一个输出（兼容旧配置读写点）。 */
    public final Output output;
    public final List<Output> outputs;
    public final Registry registry;
    public final Spool spool;
    public final Http http;
    public final RemoteConfig remoteConfig;
    public final List<LogInput> inputs;

    private BeatConfig(String instanceId, Output output, List<Output> outputs, Registry registry,
                       Spool spool, Http http, RemoteConfig remoteConfig, List<LogInput> inputs) {
        this.instanceId = instanceId;
        this.output = output;
        this.outputs = Collections.unmodifiableList(outputs);
        this.registry = registry;
        this.spool = spool;
        this.http = http;
        this.remoteConfig = remoteConfig;
        this.inputs = Collections.unmodifiableList(inputs);
    }

    public static BeatConfig load(Path path) throws IOException {
        if (path == null) {
            throw new IllegalArgumentException("配置文件路径不能为空");
        }
        String text = new String(Files.readAllBytes(path), StandardCharsets.UTF_8);
        return fromText(text, "配置文件为空: " + path);
    }

    public static BeatConfig fromText(String text, String emptyMessage) {
        if (text == null || text.trim().isEmpty()) {
            throw new IllegalArgumentException(emptyMessage);
        }
        String trimmed = text.trim();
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
        List<Output> outputs = new ArrayList<>();
        Object outputsObj = root.get("outputs");
        if (outputsObj != null) {
            if (!(outputsObj instanceof List) || ((List<?>) outputsObj).isEmpty()) {
                throw new IllegalArgumentException("outputs 必须是非空数组");
            }
            int idx = 0;
            for (Object item : (List<Object>) outputsObj) {
                if (!(item instanceof Map)) {
                    throw new IllegalArgumentException("outputs[" + idx + "] 必须是对象");
                }
                outputs.add(Output.fromMap((Map<String, Object>) item, idx));
                idx++;
            }
        } else {
            outputs.add(Output.fromMap(map(root, "output"), 0));
        }
        Output primary = outputs.get(0);
        Registry registry = Registry.fromMap(map(root, "registry"));
        Spool spool = Spool.fromMap(map(root, "spool"), registry.path);
        Http http = Http.fromMap(map(root, "http"));
        RemoteConfig remoteConfig = RemoteConfig.fromMap(map(root, "remoteConfig"));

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
            String type = str(m, "type", "log").trim().toLowerCase();
            if (!type.equals("log") && !type.equals("syslog") && !type.equals("journald")
                    && !type.equals("exec")) {
                throw new IllegalArgumentException(
                        "inputs[" + idx + "].type 只支持 log/syslog/journald/exec，收到: " + type);
            }
            inputs.add(LogInput.fromMap(m, idx, type));
            idx++;
        }
        if (inputs.isEmpty()) {
            throw new IllegalArgumentException("inputs 至少包含一个输入");
        }
        return new BeatConfig(instanceId.trim(), primary, outputs, registry, spool, http,
                remoteConfig, inputs);
    }

    private static String defaultHostname() {
        try {
            return InetAddress.getLocalHost().getHostName();
        } catch (Exception e) {
            return "localhost";
        }
    }

    public static final class Output {
        public final String type; // observer | http
        public final String host;
        public final int port;
        public final String url;
        public final String authTokenEnv;
        public final String authTokenFile;
        public final String authHeader;
        public final Map<String, String> headers;
        public final int connectTimeoutMs;
        public final int batchSize;
        public final long flushIntervalMs;
        public final int maxBatchBytes;
        public final long retryBackoffMs;
        public final long maxRetryBackoffMs;
        public final long heartbeatIntervalMs;
        public final Tls tls;

        private Output(String type, String host, int port, String url, String authTokenEnv,
                       String authTokenFile, String authHeader, Map<String, String> headers,
                       int connectTimeoutMs, int batchSize, long flushIntervalMs,
                       int maxBatchBytes, long retryBackoffMs, long maxRetryBackoffMs,
                       long heartbeatIntervalMs, Tls tls) {
            this.type = type;
            this.host = host;
            this.port = port;
            this.url = url;
            this.authTokenEnv = authTokenEnv;
            this.authTokenFile = authTokenFile;
            this.authHeader = authHeader;
            this.headers = Collections.unmodifiableMap(headers);
            this.connectTimeoutMs = connectTimeoutMs;
            this.batchSize = batchSize;
            this.flushIntervalMs = flushIntervalMs;
            this.maxBatchBytes = maxBatchBytes;
            this.retryBackoffMs = retryBackoffMs;
            this.maxRetryBackoffMs = maxRetryBackoffMs;
            this.heartbeatIntervalMs = heartbeatIntervalMs;
            this.tls = tls;
        }

        static Output fromMap(Map<String, Object> m, int index) {
            String type = str(m, "type", "").trim().toLowerCase();
            if (type.isEmpty()) {
                type = !str(m, "url", "").trim().isEmpty() ? "http" : "observer";
            }
            if (!type.equals("observer") && !type.equals("http")) {
                throw new IllegalArgumentException("outputs[" + index + "].type 只支持 observer/http，收到: " + type);
            }
            String host = str(m, "host", "").trim();
            int port = intVal(m, "port", 14300);
            String url = str(m, "url", "").trim();
            if (type.equals("observer")) {
                if (host.isEmpty()) {
                    throw new IllegalArgumentException("output.host 必填");
                }
                if (port <= 0 || port > 65535) {
                    throw new IllegalArgumentException("output.port 非法: " + port);
                }
            } else {
                if (!url.startsWith("http://") && !url.startsWith("https://")) {
                    throw new IllegalArgumentException("HTTP 输出 url 必填且必须是 http(s) 地址");
                }
                port = 0;
            }
            String env = str(m, "authTokenEnv", "observer".equals(type) ? "Z_BEAT_COLLECTOR_TOKEN" : "");
            String file = str(m, "authTokenFile", "");
            String authHeader = str(m, "authHeader", "Authorization");
            Map<String, String> headers = new LinkedHashMap<>();
            Object headersObj = m.get("headers");
            if (headersObj instanceof Map) {
                for (Map.Entry<?, ?> e : ((Map<?, ?>) headersObj).entrySet()) {
                    if (e.getKey() != null && e.getValue() != null) {
                        headers.put(String.valueOf(e.getKey()), String.valueOf(e.getValue()));
                    }
                }
            }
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
            boolean defaultTls = "http".equals(type) && url.startsWith("https://");
            Tls tls = Tls.fromMap(m.get("tls"), defaultTls);
            return new Output(type, host, port, url, StringUtil.trimToEmpty(env),
                    StringUtil.trimToEmpty(file), authHeader, headers, connectTimeoutMs,
                    batchSize, flushIntervalMs, maxBatchBytes, backoff, maxBackoff, heartbeat, tls);
        }

        /**
         * 解析共享密钥：只从环境变量或文件读，配置里不放明文密钥。
         * 返回 null 表示未配置。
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
                    throw new IllegalArgumentException("读取 authTokenFile 失败: " + e.getMessage(), e);
                }
            }
            if (value == null || value.trim().isEmpty()) {
                return null;
            }
            return value.trim();
        }

        /** 用于热重载判定：输出配置是否等价（不比较密钥值，只看密钥来源配置）。 */
        public String fingerprint() {
            return type + "|" + host + "|" + port + "|" + url + "|" + authTokenEnv + "|"
                    + authTokenFile + "|" + authHeader + "|" + headers + "|" + connectTimeoutMs
                    + "|" + batchSize + "|" + flushIntervalMs + "|" + maxBatchBytes + "|"
                    + retryBackoffMs + "|" + maxRetryBackoffMs + "|" + heartbeatIntervalMs
                    + "|" + tls.fingerprint();
        }
    }

    /**
     * 输出侧 TLS / mTLS 配置（{@code outputs[].tls}）。
     *
     * <p>口令只从环境变量 / JVM 系统属性读取（字段里只有变量名，不放口令本身）。
     * {@code truststore} 为空用 JVM 默认信任库；{@code keystore} 配了即启用客户端证书（mTLS）。</p>
     */
    public static final class Tls {
        public final boolean enabled;
        public final String truststore;
        public final String truststoreType;
        public final String truststorePasswordEnv;
        public final String keystore;
        public final String keystoreType;
        public final String keystorePasswordEnv;

        private Tls(boolean enabled, String truststore, String truststoreType,
                    String truststorePasswordEnv, String keystore, String keystoreType,
                    String keystorePasswordEnv) {
            this.enabled = enabled;
            this.truststore = truststore;
            this.truststoreType = truststoreType;
            this.truststorePasswordEnv = truststorePasswordEnv;
            this.keystore = keystore;
            this.keystoreType = keystoreType;
            this.keystorePasswordEnv = keystorePasswordEnv;
        }

        static Tls fromMap(Object raw, boolean defaultEnabled) {
            if (!(raw instanceof Map)) {
                return new Tls(defaultEnabled, "", "PKCS12", "Z_BEAT_TLS_TRUSTSTORE_PASSWORD",
                        "", "PKCS12", "Z_BEAT_TLS_KEYSTORE_PASSWORD");
            }
            @SuppressWarnings("unchecked")
            Map<String, Object> m = (Map<String, Object>) raw;
            boolean enabled = boolVal(m, "enabled", defaultEnabled);
            String truststore = str(m, "truststore", "").trim();
            String truststoreType = str(m, "truststoreType", "PKCS12").trim();
            String trustPasswordEnv = str(m, "truststorePasswordEnv",
                    "Z_BEAT_TLS_TRUSTSTORE_PASSWORD").trim();
            String keystore = str(m, "keystore", "").trim();
            String keystoreType = str(m, "keystoreType", "PKCS12").trim();
            String keyPasswordEnv = str(m, "keystorePasswordEnv",
                    "Z_BEAT_TLS_KEYSTORE_PASSWORD").trim();
            return new Tls(enabled, truststore,
                    truststoreType.isEmpty() ? "PKCS12" : truststoreType,
                    trustPasswordEnv.isEmpty() ? "Z_BEAT_TLS_TRUSTSTORE_PASSWORD" : trustPasswordEnv,
                    keystore, keystoreType.isEmpty() ? "PKCS12" : keystoreType,
                    keyPasswordEnv.isEmpty() ? "Z_BEAT_TLS_KEYSTORE_PASSWORD" : keyPasswordEnv);
        }

        public String resolvePassword(String envName) {
            if (envName == null || envName.isEmpty()) {
                return null;
            }
            String v = System.getenv(envName);
            if (v == null || v.trim().isEmpty()) {
                v = System.getProperty(envName);
            }
            if (v == null || v.trim().isEmpty()) {
                return null;
            }
            return v.trim();
        }

        String fingerprint() {
            return enabled + "|" + truststore + "|" + truststoreType + "|" + truststorePasswordEnv
                    + "|" + keystore + "|" + keystoreType + "|" + keystorePasswordEnv;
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

    public static final class Spool {
        public final boolean enabled;
        public final String path;
        public final long maxBytes;
        public final int maxBatches;

        private Spool(boolean enabled, String path, long maxBytes, int maxBatches) {
            this.enabled = enabled;
            this.path = path;
            this.maxBytes = maxBytes;
            this.maxBatches = maxBatches;
        }

        static Spool fromMap(Map<String, Object> m, String registryPath) {
            boolean enabled = boolVal(m, "enabled", true);
            String defaultDir = "data/spool";
            try {
                Path reg = Paths.get(registryPath).toAbsolutePath().normalize().getParent();
                if (reg != null) {
                    defaultDir = reg.resolve("spool").toString();
                }
            } catch (RuntimeException ignored) {
                // keep default
            }
            String path = str(m, "path", defaultDir).trim();
            if (path.isEmpty()) {
                path = defaultDir;
            }
            long maxBytes = positiveLong(m, "maxBytes", 64L * 1024 * 1024);
            int maxBatches = positiveInt(m, "maxBatches", 10000);
            return new Spool(enabled, path, maxBytes, maxBatches);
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

    public static final class RemoteConfig {
        public final String url;
        public final long intervalMs;
        public final String cachePath;

        private RemoteConfig(String url, long intervalMs, String cachePath) {
            this.url = url;
            this.intervalMs = intervalMs;
            this.cachePath = cachePath;
        }

        static RemoteConfig fromMap(Map<String, Object> m) {
            String url = str(m, "url", "").trim();
            if (!url.isEmpty() && !url.startsWith("http://") && !url.startsWith("https://")) {
                throw new IllegalArgumentException("remoteConfig.url 必须是 http(s) 地址");
            }
            long interval = positiveLong(m, "intervalMs", 30000L);
            String cache = str(m, "cachePath", "").trim();
            return new RemoteConfig(url, interval, cache);
        }

        public boolean enabled() {
            return !url.isEmpty();
        }
    }

    public static final class LogInput {
        public final String id;
        public final String type; // log | syslog | journald | exec
        // file log fields
        public final List<String> paths;
        public final Multiline multiline;
        public final long scanIntervalMs;
        public final long closeInactiveMs;
        public final int maxLineBytes;
        // shared fields
        public final Map<String, String> fields;
        public final JsonOptions json;
        // syslog fields
        public final String protocol;
        public final String host;
        public final int port;
        // process (exec/journald) fields
        public final List<String> command;
        public final long intervalMs;

        private LogInput(String id, String type, List<String> paths, Multiline multiline,
                         long scanIntervalMs, long closeInactiveMs, int maxLineBytes,
                         Map<String, String> fields, JsonOptions json, String protocol,
                         String host, int port, List<String> command, long intervalMs) {
            this.id = id;
            this.type = type;
            this.paths = Collections.unmodifiableList(paths);
            this.multiline = multiline;
            this.scanIntervalMs = scanIntervalMs;
            this.closeInactiveMs = closeInactiveMs;
            this.maxLineBytes = maxLineBytes;
            this.fields = Collections.unmodifiableMap(fields);
            this.json = json;
            this.protocol = protocol;
            this.host = host;
            this.port = port;
            this.command = Collections.unmodifiableList(command);
            this.intervalMs = intervalMs;
        }

        @SuppressWarnings("unchecked")
        static LogInput fromMap(Map<String, Object> m, int index, String type) {
            String id = str(m, "id", type + "-" + index).trim();
            if (id.isEmpty()) {
                throw new IllegalArgumentException("inputs[" + index + "].id 不能为空");
            }
            List<String> paths = new ArrayList<>();
            if ("log".equals(type)) {
                Object pathsObj = m.get("paths");
                if (!(pathsObj instanceof List) || ((List<?>) pathsObj).isEmpty()) {
                    throw new IllegalArgumentException("inputs[" + index + "].paths 必须是非空数组");
                }
                for (Object p : (List<?>) pathsObj) {
                    if (!(p instanceof String) || ((String) p).trim().isEmpty()) {
                        throw new IllegalArgumentException("inputs[" + index + "].paths 元素必须是非空字符串");
                    }
                    paths.add(((String) p).trim());
                }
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

            String protocol = str(m, "protocol", "udp").trim().toLowerCase();
            String host = str(m, "host", "0.0.0.0").trim();
            int port = intVal(m, "port", 0);
            if ("syslog".equals(type)) {
                if (!protocol.equals("udp") && !protocol.equals("tcp")) {
                    throw new IllegalArgumentException("inputs[" + index + "].protocol 只支持 udp/tcp");
                }
                if (port <= 0 || port > 65535) {
                    throw new IllegalArgumentException("syslog 输入必须配置合法 port，收到: " + port);
                }
                if (host.isEmpty()) {
                    host = "0.0.0.0";
                }
            }

            List<String> command = new ArrayList<>();
            if ("journald".equals(type)) {
                command.addAll(listOfStrings(m.get("command"),
                        List.of("journalctl", "-f", "-o", "json", "--no-pager")));
            } else if ("exec".equals(type)) {
                command.addAll(listOfStrings(m.get("command"), Collections.emptyList()));
                if (command.isEmpty()) {
                    throw new IllegalArgumentException("exec 输入必须配置 command");
                }
            }
            long intervalMs = positiveLong(m, "intervalMs", 60000L);
            return new LogInput(id, type, paths, multiline, scanIntervalMs, closeInactiveMs,
                    maxLineBytes, fields, json, protocol, host, port, command, intervalMs);
        }

        private static List<String> listOfStrings(Object v, List<String> fallback) {
            if (v == null) {
                return new ArrayList<>(fallback);
            }
            if (v instanceof List) {
                List<String> out = new ArrayList<>();
                for (Object o : (List<?>) v) {
                    if (o != null && !String.valueOf(o).trim().isEmpty()) {
                        out.add(String.valueOf(o).trim());
                    }
                }
                return out;
            }
            String s = String.valueOf(v).trim();
            if (s.isEmpty()) {
                return new ArrayList<>(fallback);
            }
            return new ArrayList<>(List.of("/bin/sh", "-c", s));
        }

        /** 用于热重载判定：只看影响输入本身的配置。 */
        public String fingerprint() {
            return JsonUtil.toJson(new Object[]{id, type, paths, multiline == null ? null
                    : multiline.pattern.pattern(), multiline == null ? null : multiline.negate,
                    multiline == null ? null : multiline.maxLines, multiline == null ? null : multiline.timeoutMs,
                    scanIntervalMs, closeInactiveMs, maxLineBytes, fields,
                    json.enabled, json.messageKey, json.levelKey, json.timestampKey,
                    protocol, host, port, command, intervalMs});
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
        return String.valueOf(v);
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
