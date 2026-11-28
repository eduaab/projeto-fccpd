package br.com.cem.fccpd.monitoria.gateway;

import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Mantém o estado de saúde de cada réplica do agendamento-service e dos serviços downstream,
 * oferecendo seleção Round-Robin com failover rápido em caso de queda.
 */
@Component
public class UpstreamHealthRegistry {

    private static final Logger log = LoggerFactory.getLogger(UpstreamHealthRegistry.class);

    public static class ReplicaStatus {
        private final String url;
        private final AtomicBoolean up = new AtomicBoolean(true);
        private final AtomicLong requestsAtendidas = new AtomicLong(0);
        private final AtomicLong falhas = new AtomicLong(0);
        private final AtomicInteger falhasConsecutivasCheck = new AtomicInteger(0);
        private volatile Instant ultimoCheck = Instant.now();

        public ReplicaStatus(String url) {
            this.url = url;
        }

        public String getUrl() {
            return url;
        }

        public boolean isUp() {
            return up.get();
        }

        public long getRequestsAtendidas() {
            return requestsAtendidas.get();
        }

        public long getFalhas() {
            return falhas.get();
        }

        public Instant getUltimoCheck() {
            return ultimoCheck;
        }
    }

    private final GatewayProperties properties;
    private final HttpClient healthClient;
    private final List<ReplicaStatus> agendamentoReplicas = new CopyOnWriteArrayList<>();
    private final AtomicInteger roundRobinCursor = new AtomicInteger(0);
    private final AtomicLong totalFailovers = new AtomicLong(0);

    private volatile boolean notificacaoUp = true;
    private volatile boolean analyticsUp = true;

    public UpstreamHealthRegistry(GatewayProperties properties) {
        this.properties = properties;
        this.healthClient = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofMillis(1500))
                .build();
        for (String url : properties.agendamentoUpstreams()) {
            agendamentoReplicas.add(new ReplicaStatus(url.trim()));
        }
    }

    @PostConstruct
    public void verificarAoIniciar() {
        verificarSaudeCluster();
    }

    @Scheduled(fixedDelayString = "${gateway.health-check-interval-ms:1500}")
    public void verificarSaudeCluster() {
        for (ReplicaStatus replica : agendamentoReplicas) {
            boolean saudavel = checarActuator(replica.url);
            replica.ultimoCheck = Instant.now();
            if (saudavel) {
                replica.falhasConsecutivasCheck.set(0);
                boolean anterior = replica.up.getAndSet(true);
                if (!anterior) {
                    log.info("[HEALTH] Réplica recuperada e marcada como UP: {}", replica.url);
                }
            } else if (replica.falhasConsecutivasCheck.incrementAndGet() >= 2) {
                boolean anterior = replica.up.getAndSet(false);
                if (anterior) {
                    log.warn("[HEALTH] Réplica marcada como DOWN após 2 falhas no probe: {}", replica.url);
                }
            }
        }
        notificacaoUp = checarActuator(properties.notificacaoUpstream());
        analyticsUp = checarActuator(properties.analyticsUpstream());
    }

    public List<ReplicaStatus> selecionarCandidatosRoundRobin() {
        int n = agendamentoReplicas.size();
        if (n == 0) {
            return List.of();
        }
        int start = Math.floorMod(roundRobinCursor.getAndIncrement(), n);
        List<ReplicaStatus> saudaveis = new ArrayList<>(n);
        List<ReplicaStatus> indisponiveis = new ArrayList<>(n);

        for (int i = 0; i < n; i++) {
            ReplicaStatus r = agendamentoReplicas.get((start + i) % n);
            if (r.isUp()) {
                saudaveis.add(r);
            } else {
                indisponiveis.add(r);
            }
        }
        saudaveis.addAll(indisponiveis);
        return saudaveis;
    }

    public void registrarSucesso(ReplicaStatus replica) {
        replica.up.set(true);
        replica.requestsAtendidas.incrementAndGet();
    }

    public void registrarFalha(ReplicaStatus replica) {
        replica.up.set(false);
        replica.falhas.incrementAndGet();
    }

    public List<ReplicaStatus> getAgendamentoReplicas() {
        return List.copyOf(agendamentoReplicas);
    }

    public void incrementarFailover() {
        totalFailovers.incrementAndGet();
    }

    public Map<String, Object> snapshot() {
        List<Map<String, Object>> replicas = agendamentoReplicas.stream()
                .map(r -> Map.<String, Object>of(
                        "url", r.getUrl(),
                        "status", r.isUp() ? "UP" : "DOWN",
                        "requestsAtendidas", r.getRequestsAtendidas(),
                        "falhas", r.getFalhas(),
                        "ultimoCheck", r.getUltimoCheck().toString()
                ))
                .toList();

        return Map.of(
                "agendamentoReplicas", replicas,
                "notificacaoService", Map.of(
                        "url", properties.notificacaoUpstream(),
                        "status", notificacaoUp ? "UP" : "DOWN"
                ),
                "analyticsService", Map.of(
                        "url", properties.analyticsUpstream(),
                        "status", analyticsUp ? "UP" : "DOWN"
                ),
                "totalFailovers", totalFailovers.get(),
                "timestamp", Instant.now().toString()
        );
    }

    private boolean checarActuator(String baseUrl) {
        try {
            HttpRequest req = HttpRequest.newBuilder()
                    .uri(URI.create(baseUrl + "/actuator/health/liveness"))
                    .timeout(Duration.ofMillis(2000))
                    .GET()
                    .build();
            HttpResponse<Void> resp = healthClient.send(req, HttpResponse.BodyHandlers.discarding());
            return resp.statusCode() >= 200 && resp.statusCode() < 300;
        } catch (Exception e) {
            return false;
        }
    }
}
