package com.zifang.z.beat.output;

import com.zifang.util.core.net.TlsUtil;
import com.zifang.z.beat.config.BeatConfig;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;

/** 按配置构建输出侧 SSLContext；TLS 配置未启用返回 null（沿用 JVM 默认）。 */
public final class TlsSupport {

    private TlsSupport() {
    }

    public static SSLContext create(BeatConfig.Tls tls) {
        if (tls == null || !tls.enabled) {
            return null;
        }
        try {
            KeyManagerFactory kmf = null;
            if (!tls.keystore.isEmpty()) {
                char[] password = password(tls, tls.keystorePasswordEnv, "keystore");
                kmf = TlsUtil.keyManagers(tls.keystore, tls.keystoreType, password);
            }
            TrustManagerFactory tmf = trustManager(tls);
            return TlsUtil.sslContext(kmf, tmf);
        } catch (IllegalArgumentException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalArgumentException("TLS 初始化失败: " + e.getMessage(), e);
        }
    }

    private static TrustManagerFactory trustManager(BeatConfig.Tls tls) {
        if (tls.truststore.isEmpty()) {
            return null;
        }
        char[] password = password(tls, tls.truststorePasswordEnv, "truststore");
        return TlsUtil.trustManagers(tls.truststore, tls.truststoreType, password);
    }

    private static char[] password(BeatConfig.Tls tls, String envName, String what) {
        String value = tls.resolvePassword(envName);
        if (value == null) {
            throw new IllegalArgumentException("输出 TLS " + what + " 口令未配置：环境变量 "
                    + envName + " 必须有值");
        }
        return value.toCharArray();
    }
}
