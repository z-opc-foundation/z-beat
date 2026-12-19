package com.zifang.z.beat.output;

import com.zifang.z.beat.config.BeatConfig;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.KeyStore;

/** 按配置构建输出侧 SSLContext；TLS 配置未启用返回 null（沿用 JVM 默认）。 */
public final class TlsSupport {

    private TlsSupport() {
    }

    public static SSLContext create(BeatConfig.Tls tls) {
        if (tls == null || !tls.enabled) {
            return null;
        }
        try {
            if (!tls.keystore.isEmpty()) {
                char[] password = password(tls, tls.keystorePasswordEnv, "keystore");
                KeyStore ks = load(tls.keystore, tls.keystoreType, password);
                KeyManagerFactory kmf = KeyManagerFactory.getInstance(
                        KeyManagerFactory.getDefaultAlgorithm());
                kmf.init(ks, password);
                SSLContext ctx = SSLContext.getInstance("TLS");
                TrustManagerFactory tmf = trustManager(tls);
                ctx.init(kmf.getKeyManagers(), tmf == null ? null : tmf.getTrustManagers(), null);
                return ctx;
            }
            TrustManagerFactory tmf = trustManager(tls);
            SSLContext ctx = SSLContext.getInstance("TLS");
            ctx.init(null, tmf == null ? null : tmf.getTrustManagers(), null);
            return ctx;
        } catch (IllegalArgumentException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalArgumentException("TLS 初始化失败: " + e.getMessage(), e);
        }
    }

    private static TrustManagerFactory trustManager(BeatConfig.Tls tls) throws Exception {
        if (tls.truststore.isEmpty()) {
            return null;
        }
        char[] password = password(tls, tls.truststorePasswordEnv, "truststore");
        KeyStore ts = load(tls.truststore, tls.truststoreType, password);
        TrustManagerFactory tmf = TrustManagerFactory.getInstance(
                TrustManagerFactory.getDefaultAlgorithm());
        tmf.init(ts);
        return tmf;
    }

    private static char[] password(BeatConfig.Tls tls, String envName, String what) {
        String value = tls.resolvePassword(envName);
        if (value == null) {
            throw new IllegalArgumentException("输出 TLS " + what + " 口令未配置：环境变量 "
                    + envName + " 必须有值");
        }
        return value.toCharArray();
    }

    private static KeyStore load(String path, String type, char[] password) throws Exception {
        Path p = Paths.get(path);
        if (!Files.isReadable(p)) {
            throw new IllegalArgumentException("证书库不可读: " + path);
        }
        KeyStore store = KeyStore.getInstance(type);
        try (InputStream in = Files.newInputStream(p)) {
            store.load(in, password);
        }
        return store;
    }
}
