package br.com.cem.fccpd.monitoria.gateway;

import br.com.cem.fccpd.monitoria.gateway.UpstreamHealthRegistry.ReplicaStatus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;

/**
 * Endpoints de apoio à demonstração: rajadas realmente simultâneas disparadas pelo
 * próprio gateway (o navegador limita ~6 conexões por origem) e injeção de falha em réplicas.
 */
@RestController
@RequestMapping("/gateway/demo")
public class DemoController {

    private static final Logger log = LoggerFactory.getLogger(DemoController.class);
    private static final int MAX_REQUISICOES = 2000;

    private final UpstreamHealthRegistry registry;
    private final GatewayProperties properties;
    private final HttpClient httpClient;
    private final String baseLocal;

    public DemoController(
            UpstreamHealthRegistry registry,
            GatewayProperties properties,
            @Value("${server.port:8080}") int porta) {
        this.registry = registry;
        this.properties = properties;
        this.baseLocal = "http://127.0.0.1:" + porta;
        this.httpClient = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofMillis(3000))
                .executor(Executors.newVirtualThreadPerTaskExecutor())
                .build();
    }

    public record RajadaRequest(List<Long> slotIds, Long alunoBase, Integer concorrencia) {
    }

    private record Resultado(long slotId, long alunoId, int status, double latenciaMs, String servidoPor, boolean failover) {
    }

    @PostMapping("/rajada")
    public ResponseEntity<Map<String, Object>> rajada(@RequestBody RajadaRequest req) throws InterruptedException {
        if (req == null || req.slotIds() == null || req.slotIds().isEmpty()) {
            return ResponseEntity.badRequest().body(Map.of("erro", "Informe slotIds."));
        }
        List<Long> slots = req.slotIds().size() > MAX_REQUISICOES ? req.slotIds().subList(0, MAX_REQUISICOES) : req.slotIds();
        int n = slots.size();
        int concorrencia = Math.max(1, Math.min(req.concorrencia() != null ? req.concorrencia() : n, 500));
        long alunoBase = req.alunoBase() != null ? req.alunoBase() : 70_000L;

        Semaphore vagas = new Semaphore(concorrencia);
        CountDownLatch largada = new CountDownLatch(1);
        List<Future<Resultado>> futuros = new ArrayList<>(n);
        long inicio;

        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < n; i++) {
                final long slotId = slots.get(i);
                final long alunoId = alunoBase + i;
                futuros.add(pool.submit(() -> {
                    largada.await();
                    vagas.acquire();
                    try {
                        return agendar(slotId, alunoId);
                    } finally {
                        vagas.release();
                    }
                }));
            }
            inicio = System.nanoTime();
            largada.countDown();
        }
        double duracaoMs = (System.nanoTime() - inicio) / 1_000_000.0;

        List<Resultado> resultados = new ArrayList<>(n);
        for (Future<Resultado> f : futuros) {
            try {
                resultados.add(f.get());
            } catch (ExecutionException e) {
                resultados.add(new Resultado(-1, -1, 0, 0, "erro", false));
            }
        }

        Map<String, Long> porStatus = new TreeMap<>();
        Map<String, Long> porReplica = new TreeMap<>();
        long failovers = 0;
        double[] latencias = new double[resultados.size()];
        List<Map<String, Object>> sucessos = new ArrayList<>();
        for (int i = 0; i < resultados.size(); i++) {
            Resultado r = resultados.get(i);
            porStatus.merge(String.valueOf(r.status()), 1L, Long::sum);
            porReplica.merge(r.servidoPor(), 1L, Long::sum);
            if (r.failover()) {
                failovers++;
            }
            latencias[i] = r.latenciaMs();
            if (r.status() == 201 && sucessos.size() < 50) {
                sucessos.add(Map.of("slotId", r.slotId(), "alunoId", r.alunoId(), "servidoPor", r.servidoPor()));
            }
        }
        Arrays.sort(latencias);

        Map<String, Object> resposta = new LinkedHashMap<>();
        resposta.put("total", n);
        resposta.put("concorrencia", concorrencia);
        resposta.put("duracaoMs", arred(duracaoMs));
        resposta.put("throughputReqSeg", arred(n / Math.max(duracaoMs / 1000.0, 0.0001)));
        resposta.put("p50Ms", arred(percentil(latencias, 50)));
        resposta.put("p95Ms", arred(percentil(latencias, 95)));
        resposta.put("p99Ms", arred(percentil(latencias, 99)));
        resposta.put("maxMs", arred(latencias.length > 0 ? latencias[latencias.length - 1] : 0));
        resposta.put("porStatus", porStatus);
        resposta.put("porReplica", porReplica);
        resposta.put("respostasComFailover", failovers);
        resposta.put("sucessos", sucessos);
        log.info("[DEMO] Rajada: {} reqs, concorrência {}, {} ms, status={}, réplicas={}",
                n, concorrencia, arred(duracaoMs), porStatus, porReplica);
        return ResponseEntity.ok(resposta);
    }

    @PostMapping("/derrubar/agendamento/{indice}")
    public ResponseEntity<Map<String, Object>> derrubarReplica(@PathVariable int indice) {
        List<ReplicaStatus> replicas = registry.getAgendamentoReplicas();
        if (indice < 0 || indice >= replicas.size()) {
            return ResponseEntity.badRequest().body(Map.of("erro", "Réplica inexistente: " + indice));
        }
        return derrubar(replicas.get(indice).getUrl() + "/admin/derrubar");
    }

    @PostMapping("/derrubar/notificacao")
    public ResponseEntity<Map<String, Object>> derrubarNotificacao() {
        return derrubar(properties.notificacaoUpstream() + "/notificacoes/admin/derrubar");
    }

    private ResponseEntity<Map<String, Object>> derrubar(String url) {
        try {
            HttpRequest r = HttpRequest.newBuilder(URI.create(url))
                    .timeout(Duration.ofSeconds(3))
                    .POST(HttpRequest.BodyPublishers.noBody())
                    .build();
            HttpResponse<String> resp = httpClient.send(r, HttpResponse.BodyHandlers.ofString());
            log.warn("[DEMO] Falha injetada em {} -> HTTP {}", url, resp.statusCode());
            return ResponseEntity.status(resp.statusCode()).body(Map.of("alvo", url, "status", resp.statusCode()));
        } catch (Exception e) {
            return ResponseEntity.status(HttpStatus.BAD_GATEWAY)
                    .body(Map.of("alvo", url, "erro", "Serviço já está fora do ar: " + e.getClass().getSimpleName()));
        }
    }

    private Resultado agendar(long slotId, long alunoId) {
        long t0 = System.nanoTime();
        try {
            HttpRequest r = HttpRequest.newBuilder(URI.create(baseLocal + "/api/slots/" + slotId + "/agendar"))
                    .timeout(Duration.ofSeconds(30))
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString("{\"alunoId\":" + alunoId + "}"))
                    .build();
            HttpResponse<Void> resp = httpClient.send(r, HttpResponse.BodyHandlers.discarding());
            double ms = (System.nanoTime() - t0) / 1_000_000.0;
            return new Resultado(slotId, alunoId, resp.statusCode(), ms,
                    resp.headers().firstValue("X-Served-By").orElse("sem-cabecalho"),
                    "true".equals(resp.headers().firstValue("X-Gateway-Failover").orElse("false")));
        } catch (Exception e) {
            double ms = (System.nanoTime() - t0) / 1_000_000.0;
            return new Resultado(slotId, alunoId, 0, ms, "sem-resposta", false);
        }
    }

    private static double percentil(double[] ordenado, int p) {
        if (ordenado.length == 0) {
            return 0;
        }
        int idx = (int) Math.ceil(p / 100.0 * ordenado.length) - 1;
        return ordenado[Math.max(0, Math.min(idx, ordenado.length - 1))];
    }

    private static double arred(double v) {
        return Math.round(v * 100.0) / 100.0;
    }
}
