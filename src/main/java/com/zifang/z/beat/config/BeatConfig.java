package com.zifang.z.beat.config;

import com.zifang.util.core.lang.StringUtil;
import com.zifang.util.json.JsonUtil;
import com.zifang.z.beat.processor.Processor;
import com.zifang.z.beat.processor.Conditions;
import com.zifang.z.beat.processor.ProcessorFactory;

import java.io.IOException;
import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

/**
 * z-beat 配置：实例标识、输入源列表、输出列表、位点/落盘盘存、队列、状态口与远端配置拉取。
 *
 * <p>{@code output} 单输出写法保持兼容；{@code outputs} 数组支持同时投递到多个承载
 * （observer 帧协议 / HTTP / z-search bulk / 文件）；每个输出有独立 id、队列与盘存，批处理参数逐输出生效。</p>
 */
public final class BeatConfig {

    private static final Pattern ENV_REF = Pattern.compile("\\$\\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?}");

    public final String instanceId;
    /** 第一个输出（兼容旧配置读写点）。 */
    public final Output output;
    public final List<Output> outputs;
    public final Registry registry;
    public final Spool spool;
    public final Http http;
    public final RemoteConfig remoteConfig;
    public final Queue queue;
    public final List<LogInput> inputs;

    private BeatConfig(String instanceId, Output output, List<Output> outputs, Registry registry,
                       Spool spool, Http http, RemoteConfig remoteConfig, Queue queue,
                       List<LogInput> inputs) {
        this.instanceId = instanceId;
        this.output = output;
        this.outputs = Collections.unmodifiableList(outputs);
        this.registry = registry;
        this.spool = spool;
        this.http = http;
        this.remoteConfig = remoteConfig;
        this.queue = queue;
        this.inputs = Collections.unmodifiableList(inputs);
    }

    /** 读本地配置文件：先展开 {@code ${VAR}} / {@code ${VAR:-default}} 占位符再解析。 */
    public static BeatConfig load(Path path) throws IOException {
        if (path == null) {
            throw new IllegalArgumentException("配置文件路径不能为空");
        }
        String text = new String(Files.readAllBytes(path), StandardCharsets.UTF_8);
        return fromText(expandEnv(text), "配置文件为空: " + path);
    }

    /** 展开配置文本里的环境变量占位符；未定义且无默认值直接报错。 */
    public static String expandEnv(String text) {
        Matcher m = ENV_REF.matcher(text);
        StringBuffer sb = new StringBuffer();
        while (m.find()) {
            String name = m.group(1);
            String def = m.group(2);
            String value = System.getenv(name);
            if (value == null) {
                value = System.getProperty(name);
            }
            if (value == null) {
                if (def != null) {
                    value = def;
                } else {
                    throw new IllegalArgumentException("配置引用了未定义的环境变量: " + name);
                }
            }
            m.appendReplacement(sb, Matcher.quoteReplacement(value));
        }
        m.appendTail(sb);
        return sb.toString();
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
        Set<String> outputIds = new HashSet<>();
        for (Output out : outputs) {
            if (!outputIds.add(out.id)) {
                throw new IllegalArgumentException("outputs[].id 不能重复: " + out.id);
            }
        }
        Output primary = outputs.get(0);
        Registry registry = Registry.fromMap(map(root, "registry"));
        Spool spool = Spool.fromMap(map(root, "spool"), registry.path);
        Http http = Http.fromMap(map(root, "http"));
        RemoteConfig remoteConfig = RemoteConfig.fromMap(map(root, "remoteConfig"));
        Queue queue = Queue.fromMap(map(root, "queue"));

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
                    && !type.equals("exec") && !type.equals("http")) {
                throw new IllegalArgumentException(
                        "inputs[" + idx + "].type 只支持 log/syslog/journald/exec/http，收到: " + type);
            }
            inputs.add(LogInput.fromMap(m, idx, type));
            idx++;
        }
        if (inputs.isEmpty()) {
            throw new IllegalArgumentException("inputs 至少包含一个输入");
        }
        Set<String> inputIds = new HashSet<>();
        for (LogInput in : inputs) {
            inputIds.add(in.id);
        }
        for (Output out : outputs) {
            for (String ref : out.inputIds) {
                if (!inputIds.contains(ref)) {
                    throw new IllegalArgumentException("outputs[" + out.id + "].inputs 引用了不存在的输入 id: " + ref);
                }
            }
        }
        return new BeatConfig(instanceId.trim(), primary, outputs, registry, spool, http,
                remoteConfig, queue, inputs);
    }

    private static String defaultHostname() {
        try {
            return InetAddress.getLocalHost().getHostName();
        } catch (Exception e) {
            return "localhost";
        }
    }

    /** 密钥解析：环境变量（兼容同名 JVM 系统属性）优先，其次文件；空配置或空值返回 null。 */
    static String resolveSecret(String envName, String fileName) {
        String value = null;
        if (envName != null && !envName.isEmpty()) {
            value = System.getenv(envName);
            if (value == null || value.trim().isEmpty()) {
                value = System.getProperty(envName);
            }
        }
        if ((value == null || value.trim().isEmpty()) && fileName != null && !fileName.isEmpty()) {
            try {
                value = new String(Files.readAllBytes(Path.of(fileName)), StandardCharsets.UTF_8).trim();
            } catch (IOException e) {
                throw new IllegalArgumentException("读取密钥文件失败: " + e.getMessage(), e);
            }
        }
        if (value == null || value.trim().isEmpty()) {
            return null;
        }
        return value.trim();
    }

    public static final class Output {
        private static final Pattern ID_PATTERN = Pattern.compile("^[A-Za-z0-9._-]+$");

        public final String id;
        public final String type; // observer | http | search | file
        public final String host;
        public final int port;
        public final String url;
        public final String path;
        public final String index;
        public final String authTokenEnv;
        public final String authTokenFile;
        public final String authHeader;
        /** 认证值前缀（Bearer / ApiKey / 空串）。 */
        public final String authScheme;
        public final String compression; // none | gzip
        public final Map<String, String> headers;
        public final int connectTimeoutMs;
        public final int batchSize;
        public final long flushIntervalMs;
        public final int maxBatchBytes;
        public final long retryBackoffMs;
        public final long maxRetryBackoffMs;
        public final long heartbeatIntervalMs;
        public final Tls tls;
        /** 路由白名单：只接收这些输入 id 的事件；空 = 全部输入。 */
        public final List<String> inputIds;
        /** 路由条件：只有 when 命中的事件才投递；null = 不过滤。 */
        public final Conditions.Condition routeCondition;
        private final String routeSpec;

        private Output(String id, String type, String host, int port, String url, String path,
                       String index, String authTokenEnv, String authTokenFile, String authHeader,
                       String authScheme, String compression, Map<String, String> headers,
                       int connectTimeoutMs, int batchSize, long flushIntervalMs,
                       int maxBatchBytes, long retryBackoffMs, long maxRetryBackoffMs,
                       long heartbeatIntervalMs, Tls tls,
                       List<String> inputIds, Conditions.Condition routeCondition, String routeSpec) {
            this.id = id;
            this.type = type;
            this.host = host;
            this.port = port;
            this.url = url;
            this.path = path;
            this.index = index;
            this.authTokenEnv = authTokenEnv;
            this.authTokenFile = authTokenFile;
            this.authHeader = authHeader;
            this.authScheme = authScheme;
            this.compression = compression;
            this.headers = Collections.unmodifiableMap(headers);
            this.connectTimeoutMs = connectTimeoutMs;
            this.batchSize = batchSize;
            this.flushIntervalMs = flushIntervalMs;
            this.maxBatchBytes = maxBatchBytes;
            this.retryBackoffMs = retryBackoffMs;
            this.maxRetryBackoffMs = maxRetryBackoffMs;
            this.heartbeatIntervalMs = heartbeatIntervalMs;
            this.tls = tls;
            this.inputIds = Collections.unmodifiableList(new ArrayList<>(inputIds));
            this.routeCondition = routeCondition;
            this.routeSpec = routeSpec;
        }

        static Output fromMap(Map<String, Object> m, int index) {
            String type = str(m, "type", "").trim().toLowerCase();
            if (type.isEmpty()) {
                type = !str(m, "url", "").trim().isEmpty() ? "http" : "observer";
            }
            if (!type.equals("observer") && !type.equals("http") && !type.equals("search")
                    && !type.equals("file")) {
                throw new IllegalArgumentException("outputs[" + index + "].type 只支持 observer/http/search/file，收到: " + type);
            }
            String id = str(m, "id", "").trim();
            if (id.isEmpty()) {
                id = type + "-" + index;
            }
            if (!ID_PATTERN.matcher(id).matches()) {
                throw new IllegalArgumentException("outputs[" + index + "].id 只允许字母数字与 . _ -，收到: " + id);
            }
            String host = str(m, "host", "").trim();
            int port = intVal(m, "port", 14300);
            String url = str(m, "url", "").trim();
            String filePath = str(m, "path", "").trim();
            String indexName = str(m, "index", "z-beat-logs").trim();
            if (type.equals("observer")) {
                if (host.isEmpty()) {
                    throw new IllegalArgumentException("output.host 必填");
                }
                if (port <= 0 || port > 65535) {
                    throw new IllegalArgumentException("output.port 非法: " + port);
                }
            } else if (type.equals("http") || type.equals("search")) {
                if (!url.startsWith("http://") && !url.startsWith("https://")) {
                    throw new IllegalArgumentException("HTTP/搜索输出 url 必填且必须是 http(s) 地址");
                }
                if (type.equals("search") && indexName.isEmpty()) {
                    throw new IllegalArgumentException("search 输出 index 不能为空");
                }
                port = 0;
            } else {
                if (filePath.isEmpty()) {
                    throw new IllegalArgumentException("file 输出必须配置 path");
                }
                port = 0;
            }
            String defaultEnv;
            String defaultScheme;
            if ("observer".equals(type)) {
                defaultEnv = "Z_BEAT_COLLECTOR_TOKEN";
                defaultScheme = "";
            } else if ("search".equals(type)) {
                defaultEnv = "Z_SEARCH_API_KEY";
                defaultScheme = "ApiKey";
            } else if ("http".equals(type)) {
                defaultEnv = "";
                defaultScheme = "Bearer";
            } else {
                defaultEnv = "";
                defaultScheme = "";
            }
            String env = str(m, "authTokenEnv", defaultEnv);
            String file = str(m, "authTokenFile", "");
            String authHeader = str(m, "authHeader", "Authorization");
            String authScheme = str(m, "authScheme", defaultScheme).trim();
            String compression = str(m, "compression", "none").trim().toLowerCase();
            if (!compression.equals("none") && !compression.equals("gzip")) {
                throw new IllegalArgumentException("outputs[" + index + "].compression 只支持 none/gzip，收到: " + compression);
            }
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
            boolean defaultTls = ("http".equals(type) || "search".equals(type)) && url.startsWith("https://");
            Tls tls = Tls.fromMap(m.get("tls"), defaultTls);
            List<String> inputIds = new ArrayList<>();
            Object routeInputs = m.get("inputs");
            if (routeInputs != null) {
                if (!(routeInputs instanceof List)) {
                    throw new IllegalArgumentException("outputs[" + index + "].inputs 必须是数组（输入 id 列表）");
                }
                for (Object o : (List<?>) routeInputs) {
                    String sid = o == null ? "" : String.valueOf(o).trim();
                    if (sid.isEmpty()) {
                        throw new IllegalArgumentException("outputs[" + index + "].inputs 元素不能为空");
                    }
                    inputIds.add(sid);
                }
            }
            Conditions.Condition routeCondition = null;
            String routeSpec = "";
            if (m.get("when") != null) {
                try {
                    routeCondition = Conditions.parse(m.get("when"));
                } catch (IllegalArgumentException e) {
                    throw new IllegalArgumentException("outputs[" + index + "].when 非法: " + e.getMessage(), e);
                }
                routeSpec = JsonUtil.toJson(m.get("when"));
            }
            return new Output(id, type, host, port, url, filePath, indexName,
                    StringUtil.trimToEmpty(env), StringUtil.trimToEmpty(file), authHeader,
                    authScheme, compression, headers, connectTimeoutMs, batchSize, flushIntervalMs,
                    maxBatchBytes, backoff, maxBackoff, heartbeat, tls,
                    inputIds, routeCondition, routeSpec);
        }

        /**
         * 解析共享密钥：只从环境变量或文件读，配置里不放明文密钥。
         * 返回 null 表示未配置。
         */
        public String resolveAuthToken() {
            return resolveSecret(authTokenEnv, authTokenFile);
        }

        /** 用于热重载判定：输出配置是否等价（不比较密钥值，只看密钥来源配置）。 */
        public String fingerprint() {
            return id + "|" + type + "|" + host + "|" + port + "|" + url + "|" + path + "|"
                    + index + "|" + authTokenEnv + "|" + authTokenFile + "|" + authHeader + "|"
                    + authScheme + "|" + compression + "|" + headers + "|" + connectTimeoutMs
                    + "|" + batchSize + "|" + flushIntervalMs + "|" + maxBatchBytes + "|"
                    + retryBackoffMs + "|" + maxRetryBackoffMs + "|" + heartbeatIntervalMs
                    + "|" + tls.fingerprint() + "|" + inputIds + "|" + routeSpec;
        }
    }

    /**
     * TLS / mTLS 配置（输出 {@code outputs[].tls} 与 syslog 输入 {@code inputs[].tls} 共用）。
     *
     * <p>口令只从环境变量 / JVM 系统属性读取（字段里只有变量名，不放口令本身）。
     * 输出侧：{@code truststore} 为空用 JVM 默认信任库；{@code keystore} 配了即启用客户端证书（mTLS）。
     * 输入侧（syslog tls）：{@code keystore} 是服务端证书；{@code truststore} 是校验客户端证书的 CA；
     * {@code clientAuth} 取 none / optional / require。</p>
     */
    public static final class Tls {
        public final boolean enabled;
        public final String truststore;
        public final String truststoreType;
        public final String truststorePasswordEnv;
        public final String keystore;
        public final String keystoreType;
        public final String keystorePasswordEnv;
        public final String clientAuth;

        private Tls(boolean enabled, String truststore, String truststoreType,
                    String truststorePasswordEnv, String keystore, String keystoreType,
                    String keystorePasswordEnv, String clientAuth) {
            this.enabled = enabled;
            this.truststore = truststore;
            this.truststoreType = truststoreType;
            this.truststorePasswordEnv = truststorePasswordEnv;
            this.keystore = keystore;
            this.keystoreType = keystoreType;
            this.keystorePasswordEnv = keystorePasswordEnv;
            this.clientAuth = clientAuth;
        }

        static Tls fromMap(Object raw, boolean defaultEnabled) {
            if (!(raw instanceof Map)) {
                return new Tls(defaultEnabled, "", "PKCS12", "Z_BEAT_TLS_TRUSTSTORE_PASSWORD",
                        "", "PKCS12", "Z_BEAT_TLS_KEYSTORE_PASSWORD", "none");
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
            String clientAuth = str(m, "clientAuth", "none").trim().toLowerCase();
            if (!clientAuth.equals("none") && !clientAuth.equals("optional")
                    && !clientAuth.equals("require")) {
                throw new IllegalArgumentException("tls.clientAuth 只支持 none/optional/require，收到: " + clientAuth);
            }
            return new Tls(enabled, truststore,
                    truststoreType.isEmpty() ? "PKCS12" : truststoreType,
                    trustPasswordEnv.isEmpty() ? "Z_BEAT_TLS_TRUSTSTORE_PASSWORD" : trustPasswordEnv,
                    keystore, keystoreType.isEmpty() ? "PKCS12" : keystoreType,
                    keyPasswordEnv.isEmpty() ? "Z_BEAT_TLS_KEYSTORE_PASSWORD" : keyPasswordEnv,
                    clientAuth);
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
                    + "|" + keystore + "|" + keystoreType + "|" + keystorePasswordEnv
                    + "|" + clientAuth;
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

    /** 内存队列参数（每个输出一条独立队列）。 */
    public static final class Queue {
        public final int capacity;
        public final long stopFlushTimeoutMs;

        private Queue(int capacity, long stopFlushTimeoutMs) {
            this.capacity = capacity;
            this.stopFlushTimeoutMs = stopFlushTimeoutMs;
        }

        static Queue fromMap(Map<String, Object> m) {
            int capacity = positiveInt(m, "capacity", 8192);
            long timeout = nonNegativeLong(m, "stopFlushTimeoutMs", 5000L);
            return new Queue(capacity, timeout);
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
        public final String type; // log | syslog | journald | exec | http
        // file log fields
        public final List<String> paths;
        public final Multiline multiline;
        public final long scanIntervalMs;
        public final long closeInactiveMs;
        public final int maxLineBytes;
        public final String format; // text | cri | docker-json
        public final long ignoreOlderMs;
        public final long cleanInactiveMs;
        // shared fields
        public final Map<String, String> fields;
        public final JsonOptions json;
        public final List<Processor> processors;
        public final Object processorSpecs;
        // syslog fields
        public final String protocol;
        public final String host;
        public final int port;
        public final String framing;
        public final Tls tls;
        // http input fields
        public final String httpPath;
        public final String authTokenEnv;
        public final String authTokenFile;
        public final int maxBodyBytes;
        // process (exec/journald) fields
        public final List<String> command;
        public final long intervalMs;
        public final String since;

        private LogInput(String id, String type, List<String> paths, Multiline multiline,
                         long scanIntervalMs, long closeInactiveMs, int maxLineBytes,
                         String format, long ignoreOlderMs, long cleanInactiveMs,
                         Map<String, String> fields, JsonOptions json, List<Processor> processors,
                         Object processorSpecs, String protocol, String host, int port,
                         String framing, Tls tls, String httpPath, String authTokenEnv,
                         String authTokenFile, int maxBodyBytes, List<String> command,
                         long intervalMs, String since) {
            this.id = id;
            this.type = type;
            this.paths = Collections.unmodifiableList(paths);
            this.multiline = multiline;
            this.scanIntervalMs = scanIntervalMs;
            this.closeInactiveMs = closeInactiveMs;
            this.maxLineBytes = maxLineBytes;
            this.format = format;
            this.ignoreOlderMs = ignoreOlderMs;
            this.cleanInactiveMs = cleanInactiveMs;
            this.fields = Collections.unmodifiableMap(fields);
            this.json = json;
            this.processors = processors;
            this.processorSpecs = processorSpecs;
            this.protocol = protocol;
            this.host = host;
            this.port = port;
            this.framing = framing;
            this.tls = tls;
            this.httpPath = httpPath;
            this.authTokenEnv = authTokenEnv;
            this.authTokenFile = authTokenFile;
            this.maxBodyBytes = maxBodyBytes;
            this.command = Collections.unmodifiableList(command);
            this.intervalMs = intervalMs;
            this.since = since;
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
            Object processorsRaw = m.get("processors");
            List<Processor> processors = ProcessorFactory.build(processorsRaw);
            long scanIntervalMs = positiveLong(m, "scanIntervalMs", 1000L);
            long closeInactiveMs = positiveLong(m, "closeInactiveMs", 300000L);
            int maxLineBytes = positiveInt(m, "maxLineBytes", 1024 * 1024);
            String format = str(m, "format", "text").trim().toLowerCase();
            if (!format.equals("text") && !format.equals("cri") && !format.equals("docker-json")) {
                throw new IllegalArgumentException("inputs[" + index + "].format 只支持 text/cri/docker-json，收到: " + format);
            }
            long ignoreOlderMs = nonNegativeLong(m, "ignoreOlderMs", 0L);
            long cleanInactiveMs = nonNegativeLong(m, "cleanInactiveMs", 0L);
            if ("log".equals(type) && cleanInactiveMs == 0L) {
                // 0 表示不清理；保持默认关闭
            }

            String protocol = str(m, "protocol", "udp").trim().toLowerCase();
            String host = str(m, "host", "0.0.0.0").trim();
            int port = intVal(m, "port", 0);
            String framing = str(m, "framing", "auto").trim().toLowerCase();
            Tls tls = Tls.fromMap(m.get("tls"), "syslog".equals(type) && "tls".equals(protocol));
            String httpPath = str(m, "path", "/").trim();
            String authTokenEnv = StringUtil.trimToEmpty(str(m, "authTokenEnv", ""));
            String authTokenFile = StringUtil.trimToEmpty(str(m, "authTokenFile", ""));
            int maxBodyBytes = positiveInt(m, "maxBodyBytes", 1024 * 1024);
            if ("syslog".equals(type)) {
                if (!protocol.equals("udp") && !protocol.equals("tcp") && !protocol.equals("tls")) {
                    throw new IllegalArgumentException("inputs[" + index + "].protocol 只支持 udp/tcp/tls");
                }
                if (!framing.equals("auto") && !framing.equals("newline") && !framing.equals("octet-counting")) {
                    throw new IllegalArgumentException("inputs[" + index + "].framing 只支持 auto/newline/octet-counting");
                }
                if (port <= 0 || port > 65535) {
                    throw new IllegalArgumentException("syslog 输入必须配置合法 port，收到: " + port);
                }
                if (host.isEmpty()) {
                    host = "0.0.0.0";
                }
                if (protocol.equals("tls")) {
                    if (!tls.enabled) {
                        throw new IllegalArgumentException("inputs[" + index + "].protocol=tls 需要启用 tls");
                    }
                    if (tls.keystore.isEmpty()) {
                        throw new IllegalArgumentException("syslog tls 必须配置 tls.keystore（服务端证书库）");
                    }
                }
            }
            if ("http".equals(type)) {
                if (!httpPath.startsWith("/")) {
                    throw new IllegalArgumentException("inputs[" + index + "].path 必须以 / 开头");
                }
                if (port <= 0 || port > 65535) {
                    throw new IllegalArgumentException("http 输入必须配置合法 port，收到: " + port);
                }
                if (host.isEmpty()) {
                    host = "0.0.0.0";
                }
                if (tls.enabled && tls.keystore.isEmpty()) {
                    throw new IllegalArgumentException(
                            "inputs[" + index + "].tls 启用时必须配置 tls.keystore（服务端证书库）");
                }
            }

            List<String> command = new ArrayList<>();
            if ("journald".equals(type)) {
                // 不写 command 时由运行时拼默认命令（带游标续读），写了就原样执行
                if (m.get("command") != null) {
                    command.addAll(listOfStrings(m.get("command"), Collections.emptyList()));
                }
            } else if ("exec".equals(type)) {
                command.addAll(listOfStrings(m.get("command"), Collections.emptyList()));
                if (command.isEmpty()) {
                    throw new IllegalArgumentException("exec 输入必须配置 command");
                }
            }
            long intervalMs = positiveLong(m, "intervalMs", 60000L);
            String since = str(m, "since", "").trim();
            return new LogInput(id, type, paths, multiline, scanIntervalMs, closeInactiveMs,
                    maxLineBytes, format, ignoreOlderMs, cleanInactiveMs, fields, json, processors,
                    processorsRaw, protocol, host, port, framing, tls, httpPath, authTokenEnv,
                    authTokenFile, maxBodyBytes, command, intervalMs, since);
        }

        /** http 输入的 Bearer 令牌；未配置返回 null。 */
        public String resolveAuthToken() {
            return resolveSecret(authTokenEnv, authTokenFile);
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
                    scanIntervalMs, closeInactiveMs, maxLineBytes, format, ignoreOlderMs, cleanInactiveMs,
                    fields, json.enabled, json.messageKey, json.levelKey, json.timestampKey,
                    processorSpecs, protocol, host, port, framing, tls.fingerprint(), httpPath,
                    authTokenEnv, authTokenFile, maxBodyBytes, command, intervalMs, since});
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
