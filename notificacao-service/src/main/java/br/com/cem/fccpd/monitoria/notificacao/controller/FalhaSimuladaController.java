package br.com.cem.fccpd.monitoria.notificacao.controller;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

@RestController
public class FalhaSimuladaController {

    private static final Logger log = LoggerFactory.getLogger(FalhaSimuladaController.class);

    private final String instanceId;
    private final boolean habilitado;

    public FalhaSimuladaController(
            @Value("${spring.application.name:notificacao-service}") String instanceId,
            @Value("${app.demo.falhas-habilitadas:true}") boolean habilitado) {
        this.instanceId = instanceId;
        this.habilitado = habilitado;
    }

    @PostMapping("/notificacoes/admin/derrubar")
    public ResponseEntity<Map<String, Object>> derrubar() {
        if (!habilitado) {
            return ResponseEntity.status(HttpStatus.FORBIDDEN).body(Map.of("erro", "Injeção de falha desabilitada."));
        }
        log.warn("[FALHA-INJETADA] {} será encerrado abruptamente (Runtime.halt) em 300 ms.", instanceId);
        Thread t = new Thread(() -> {
            try {
                Thread.sleep(300);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
            Runtime.getRuntime().halt(137);
        }, "falha-injetada");
        t.setDaemon(false);
        t.start();
        return ResponseEntity.accepted().body(Map.of("instancia", instanceId, "encerrando", true));
    }
}
