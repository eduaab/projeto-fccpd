package br.com.cem.fccpd.monitoria.gateway;

import br.com.cem.fccpd.monitoria.gateway.UpstreamHealthRegistry.ReplicaStatus;
import jakarta.servlet.http.HttpServletRequest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Map;

/**
 * Ponto único de entrada HTTP do sistema distribuído.
 * Faz roteamento por domínio, balanceamento Round-Robin nas réplicas do agendamento-service
 * e failover automático com retry quando uma réplica falha.
 */
@RestController
public class GatewayProxyController {

    private static final Logger log = LoggerFactory.getLogger(GatewayProxyController.class);

    private final GatewayProperties properties;
    private final UpstreamHealthRegistry registry;
    private final HttpClient httpClient;

    public GatewayProxyController(GatewayProperties properties, UpstreamHealthRegistry registry) {
        this.properties = properties;
        this.registry = registry;
        this.httpClient = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofMillis(properties.connectTimeoutMs()))
                .build();
    }

    @GetMapping("/gateway/status")
    public Map<String, Object> status() {
        return registry.snapshot();
    }

    @RequestMapping(value = {
            "/api/monitores", "/api/monitores/**",
            "/api/slots", "/api/slots/**",
            "/api/agendamentos", "/api/agendamentos/**",
            "/monitores", "/monitores/**",
            "/slots", "/slots/**",
            "/agendamentos", "/agendamentos/**"
    })
    public ResponseEntity<byte[]> proxyAgendamento(
            HttpServletRequest request,
            @RequestBody(required = false) byte[] body) {

        String targetPath = normalizarPath(request);
        List<ReplicaStatus> candidatos = registry.selecionarCandidatosRoundRobin();
        int tentativa = 0;
        boolean houveFailover = false;
        Exception ultimoErro = null;

        for (ReplicaStatus replica : candidatos) {
            tentativa++;
            try {
                HttpResponse<byte[]> resp = enviarRequisicao(replica.getUrl() + targetPath, request, body);
                if (resp.statusCode() >= 500) {
                    registry.registrarFalha(replica);
                    registry.incrementarFailover();
                    houveFailover = true;
                    log.warn("[GATEWAY-FAILOVER] Réplica {} retornou HTTP {} em {} -> tentando próxima réplica",
                            replica.getUrl(), resp.statusCode(), targetPath);
                    continue;
                }

                registry.registrarSucesso(replica);
                return construirResposta(resp, replica.getUrl(), tentativa, houveFailover);
            } catch (Exception ex) {
                ultimoErro = ex;
                registry.registrarFalha(replica);
                registry.incrementarFailover();
                houveFailover = true;
                log.warn("[GATEWAY-FAILOVER] Falha ao chamar {} ({}): {}: {} -> redirecionando para próxima réplica",
                        replica.getUrl(), targetPath, ex.getClass().getSimpleName(), ex.getMessage());
            }
        }

        String msg = String.format(
                "{\"erro\":\"Nenhuma réplica do agendamento-service disponível. Último erro: %s\"}",
                ultimoErro != null ? ultimoErro.getMessage() : "indisponível");
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                .contentType(MediaType.APPLICATION_JSON)
                .body(msg.getBytes());
    }

    @RequestMapping(value = {"/api/notificacoes", "/api/notificacoes/**", "/notificacoes", "/notificacoes/**"})
    public ResponseEntity<byte[]> proxyNotificacoes(
            HttpServletRequest request,
            @RequestBody(required = false) byte[] body) {
        return proxySimples(properties.notificacaoUpstream(), normalizarPath(request), request, body);
    }

    @RequestMapping(value = {"/api/analytics", "/api/analytics/**", "/analytics", "/analytics/**"})
    public ResponseEntity<byte[]> proxyAnalytics(
            HttpServletRequest request,
            @RequestBody(required = false) byte[] body) {
        return proxySimples(properties.analyticsUpstream(), normalizarPath(request), request, body);
    }

    private ResponseEntity<byte[]> proxySimples(
            String baseUrl, String targetPath, HttpServletRequest request, byte[] body) {
        try {
            HttpResponse<byte[]> resp = enviarRequisicao(baseUrl + targetPath, request, body);
            return construirResposta(resp, baseUrl, 1, false);
        } catch (Exception ex) {
            String msg = String.format("{\"erro\":\"Serviço indisponível em %s: %s\"}", baseUrl, ex.getMessage());
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(msg.getBytes());
        }
    }

    private HttpResponse<byte[]> enviarRequisicao(
            String fullUrl, HttpServletRequest request, byte[] body) throws IOException, InterruptedException {
        HttpRequest.BodyPublisher publisher = (body != null && body.length > 0)
                ? HttpRequest.BodyPublishers.ofByteArray(body)
                : HttpRequest.BodyPublishers.noBody();

        HttpRequest.Builder builder = HttpRequest.newBuilder()
                .uri(URI.create(fullUrl))
                .timeout(Duration.ofMillis(properties.requestTimeoutMs()))
                .method(request.getMethod(), publisher);

        String contentType = request.getContentType();
        if (contentType != null && !contentType.isBlank()) {
            builder.header("Content-Type", contentType);
        } else if (body != null && body.length > 0) {
            builder.header("Content-Type", MediaType.APPLICATION_JSON_VALUE);
        }

        String accept = request.getHeader("Accept");
        if (accept != null && !accept.isBlank()) {
            builder.header("Accept", accept);
        }

        return httpClient.send(builder.build(), HttpResponse.BodyHandlers.ofByteArray());
    }

    private ResponseEntity<byte[]> construirResposta(
            HttpResponse<byte[]> resp, String upstreamUrl, int tentativa, boolean houveFailover) {
        HttpHeaders headers = new HttpHeaders();
        resp.headers().firstValue("Content-Type").ifPresent(ct -> headers.set("Content-Type", ct));
        resp.headers().firstValue("X-Served-By").ifPresent(sb -> headers.set("X-Served-By", sb));
        headers.set("X-Gateway-Upstream", upstreamUrl);
        headers.set("X-Gateway-Attempts", String.valueOf(tentativa));
        headers.set("X-Gateway-Failover", String.valueOf(houveFailover));

        return ResponseEntity.status(resp.statusCode())
                .headers(headers)
                .body(resp.body());
    }

    private static String normalizarPath(HttpServletRequest request) {
        String path = request.getRequestURI();
        if (path.startsWith("/api/")) {
            path = path.substring(4);
        } else if (path.equals("/api")) {
            path = "/";
        }
        String query = request.getQueryString();
        return (query != null && !query.isBlank()) ? path + "?" + query : path;
    }
}
