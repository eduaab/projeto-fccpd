package br.com.cem.fccpd.monitoria.notificacao.controller;

import br.com.cem.fccpd.monitoria.events.AgendamentoEvento;
import br.com.cem.fccpd.monitoria.events.AmqpConstants;
import br.com.cem.fccpd.monitoria.events.DeadLetterEvento;
import br.com.cem.fccpd.monitoria.notificacao.model.NotificacaoDlqEntity;
import br.com.cem.fccpd.monitoria.notificacao.model.NotificacaoEntity;
import br.com.cem.fccpd.monitoria.notificacao.repository.NotificacaoDlqRepository;
import br.com.cem.fccpd.monitoria.notificacao.repository.NotificacaoRepository;
import br.com.cem.fccpd.monitoria.notificacao.service.SimulacaoFalhaState;
import br.com.cem.fccpd.monitoria.notificacao.service.SimulacaoFalhaState.ModoFalha;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.http.ResponseEntity;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/notificacoes")
public class NotificacaoController {

    private static final Logger log = LoggerFactory.getLogger(NotificacaoController.class);

    private final NotificacaoRepository notificacaoRepository;
    private final NotificacaoDlqRepository dlqRepository;
    private final SimulacaoFalhaState simulacaoFalhaState;
    private final RabbitTemplate rabbitTemplate;
    private final ObjectMapper objectMapper;

    public NotificacaoController(
            NotificacaoRepository notificacaoRepository,
            NotificacaoDlqRepository dlqRepository,
            SimulacaoFalhaState simulacaoFalhaState,
            RabbitTemplate rabbitTemplate,
            ObjectMapper objectMapper) {
        this.notificacaoRepository = notificacaoRepository;
        this.dlqRepository = dlqRepository;
        this.simulacaoFalhaState = simulacaoFalhaState;
        this.rabbitTemplate = rabbitTemplate;
        this.objectMapper = objectMapper;
    }

    @GetMapping
    public List<NotificacaoEntity> listar() {
        return notificacaoRepository.findTop100ByOrderByIdDesc();
    }

    @GetMapping("/contagem")
    public Map<String, Long> contagem() {
        return Map.of(
                "enviadas", notificacaoRepository.count(),
                "dlqPendentes", dlqRepository.findByReprocessadoFalseOrderByIdAsc().stream().count()
        );
    }

    @GetMapping("/dlq")
    public List<NotificacaoDlqEntity> listarDlq() {
        return dlqRepository.findAllByOrderByIdDesc();
    }

    @PostMapping("/dlq/reprocessar")
    @Transactional
    public ResponseEntity<Map<String, Object>> reprocessarDlq() throws Exception {
        List<NotificacaoDlqEntity> pendentes = dlqRepository.findByReprocessadoFalseOrderByIdAsc();
        int reprocessados = 0;

        for (NotificacaoDlqEntity item : pendentes) {
            DeadLetterEvento dlqEvento = objectMapper.readValue(item.getPayloadJson(), DeadLetterEvento.class);
            AgendamentoEvento original = dlqEvento.payloadOriginal();
            rabbitTemplate.convertAndSend(
                    AmqpConstants.EXCHANGE_EVENTOS,
                    dlqEvento.routingKeyOrigem(),
                    original,
                    msg -> {
                        msg.getMessageProperties().setDeliveryMode(MessageDeliveryMode.PERSISTENT);
                        return msg;
                    }
            );
            item.marcarReprocessado();
            dlqRepository.save(item);
            reprocessados++;
            log.info("[DLQ-REPROCESS] Evento republicado da DLQ: eventId={}", original.eventId());
        }

        return ResponseEntity.ok(Map.of(
                "reprocessados", reprocessados,
                "modoFalhaAtual", simulacaoFalhaState.getModo().name()
        ));
    }

    @GetMapping("/simulacao")
    public Map<String, Object> obterSimulacao() {
        return Map.of(
                "modo", simulacaoFalhaState.getModo().name(),
                "atrasoMs", simulacaoFalhaState.getAtrasoMs()
        );
    }

    @PostMapping("/simulacao")
    public Map<String, Object> configurarSimulacao(
            @RequestParam(required = false) ModoFalha modo,
            @RequestParam(required = false, defaultValue = "0") int atrasoMs) {
        simulacaoFalhaState.configurar(modo, atrasoMs);
        log.info("[SIMULACAO] Configurado modo={}, atrasoMs={}",
                simulacaoFalhaState.getModo(), simulacaoFalhaState.getAtrasoMs());
        return obterSimulacao();
    }
}
