package br.com.cem.fccpd.monitoria.gateway;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.List;

@ConfigurationProperties(prefix = "gateway")
public record GatewayProperties(
        List<String> agendamentoUpstreams,
        String notificacaoUpstream,
        String analyticsUpstream,
        int connectTimeoutMs,
        int requestTimeoutMs,
        long healthCheckIntervalMs
) {
}
