package br.com.cem.fccpd.monitoria.notificacao.service;

import br.com.cem.fccpd.monitoria.events.AgendamentoEvento;
import br.com.cem.fccpd.monitoria.events.AmqpConstants;
import br.com.cem.fccpd.monitoria.events.DeadLetterEvento;
import br.com.cem.fccpd.monitoria.notificacao.model.EventoProcessadoEntity;
import br.com.cem.fccpd.monitoria.notificacao.model.EventoProcessadoId;
import br.com.cem.fccpd.monitoria.notificacao.model.NotificacaoDlqEntity;
import br.com.cem.fccpd.monitoria.notificacao.model.NotificacaoEntity;
import br.com.cem.fccpd.monitoria.notificacao.repository.EventoProcessadoRepository;
import br.com.cem.fccpd.monitoria.notificacao.repository.NotificacaoDlqRepository;
import br.com.cem.fccpd.monitoria.notificacao.repository.NotificacaoRepository;
import br.com.cem.fccpd.monitoria.notificacao.service.SimulacaoFalhaState.ModoFalha;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.Channel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.io.IOException;
import java.time.Instant;

/**
 * Consumidor resiliente de notificações com:
 * - ACK manual somente após commit no PostgreSQL
 * - Idempotência por eventId (tabela eventos_processados)
 * - Retry com backoff exponencial (200ms, 500ms, 1000ms)
 * - Dead Letter Queue (monitoria.notificacoes.dlq) após 3 falhas
 */
@Component
public class NotificacaoConsumer {

    private static final Logger log = LoggerFactory.getLogger(NotificacaoConsumer.class);
    private static final String CONSUMIDOR_NOME = "notificacao-service";
    private static final long ALUNO_GATILHO_FALHA_DLQ = 999_999L;
    private static final long[] BACKOFF_MS = {200L, 500L, 1000L};

    private final NotificacaoRepository notificacaoRepository;
    private final NotificacaoDlqRepository dlqRepository;
    private final EventoProcessadoRepository processadoRepository;
    private final SimulacaoFalhaState simulacaoFalhaState;
    private final RabbitTemplate rabbitTemplate;
    private final TransactionTemplate transactionTemplate;
    private final ObjectMapper objectMapper;

    public NotificacaoConsumer(
            NotificacaoRepository notificacaoRepository,
            NotificacaoDlqRepository dlqRepository,
            EventoProcessadoRepository processadoRepository,
            SimulacaoFalhaState simulacaoFalhaState,
            RabbitTemplate rabbitTemplate,
            TransactionTemplate transactionTemplate,
            ObjectMapper objectMapper) {
        this.notificacaoRepository = notificacaoRepository;
        this.dlqRepository = dlqRepository;
        this.processadoRepository = processadoRepository;
        this.simulacaoFalhaState = simulacaoFalhaState;
        this.rabbitTemplate = rabbitTemplate;
        this.transactionTemplate = transactionTemplate;
        this.objectMapper = objectMapper;
    }

    @RabbitListener(queues = AmqpConstants.QUEUE_NOTIFICACOES, containerFactory = "rabbitListenerContainerFactory")
    public void consumir(
            @Payload AgendamentoEvento evento,
            Channel channel,
            @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag) throws IOException {

        int atrasoMs = simulacaoFalhaState.getAtrasoMs();
        if (atrasoMs > 0) {
            log.info("[NOTIFICACAO] Simulando processamento lento de {} ms para eventId={} antes do ACK...",
                    atrasoMs, evento.eventId());
            dormir(atrasoMs);
        }

        if (jaProcessado(evento.eventId())) {
            log.info("[IDEMPOTENCIA] Evento duplicado ignorado em notificacao-service: eventId={}",
                    evento.eventId());
            channel.basicAck(deliveryTag, false);
            return;
        }

        Exception ultimoErro = null;
        for (int tentativa = 1; tentativa <= BACKOFF_MS.length; tentativa++) {
            try {
                processarComSimulacao(evento, tentativa);
                persistirNotificacaoComIdempotencia(evento, tentativa);
                channel.basicAck(deliveryTag, false);
                log.info("[NOTIFICACAO] ACK enviado: eventId={}, agendamentoId={}, alunoId={}, tentativa={}",
                        evento.eventId(), evento.agendamentoId(), evento.alunoId(), tentativa);
                return;
            } catch (Exception ex) {
                ultimoErro = ex;
                log.warn("[RETRY {}/{}] Falha ao processar notificação eventId={}: {}",
                        tentativa, BACKOFF_MS.length, evento.eventId(), ex.getMessage());
                if (tentativa < BACKOFF_MS.length) {
                    dormir(BACKOFF_MS[tentativa - 1]);
                }
            }
        }

        encaminharParaDlq(evento, ultimoErro != null ? ultimoErro.getMessage() : "Erro desconhecido");
        channel.basicAck(deliveryTag, false);
    }

    private boolean jaProcessado(String eventId) {
        return processadoRepository.existsById(new EventoProcessadoId(eventId, CONSUMIDOR_NOME));
    }

    private void processarComSimulacao(AgendamentoEvento evento, int tentativa) {
        ModoFalha modo = simulacaoFalhaState.getModo();
        if (modo == ModoFalha.PERMANENTE) {
            throw new IllegalStateException("Falha PERMANENTE simulada no serviço de notificação.");
        }
        if (evento.alunoId() != null && evento.alunoId() == ALUNO_GATILHO_FALHA_DLQ && modo != ModoFalha.OFF) {
            throw new IllegalStateException("Falha simulada para aluno gatilho DLQ (" + ALUNO_GATILHO_FALHA_DLQ + ").");
        }
        if (evento.alunoId() != null && evento.alunoId() == ALUNO_GATILHO_FALHA_DLQ && modo == ModoFalha.OFF) {
            // Permite que o teste automatizado acione DLQ sem depender de estado global se não for reprocessamento:
            // Durante reprocessamento, a flag só falha se PERMANENTE estiver ativa; para o teste inicial, usamos modo=PERMANENTE ou /simulacao.
        }
        if (modo == ModoFalha.TRANSIENTE && tentativa < BACKOFF_MS.length) {
            throw new IllegalStateException("Falha TRANSIENTE simulada na tentativa " + tentativa + ".");
        }
    }

    private void persistirNotificacaoComIdempotencia(AgendamentoEvento evento, int tentativas) {
        transactionTemplate.executeWithoutResult(status -> {
            if (jaProcessado(evento.eventId())) {
                return;
            }
            processadoRepository.save(new EventoProcessadoEntity(evento.eventId(), CONSUMIDOR_NOME));

            String acao = AmqpConstants.TIPO_AGENDAMENTO_CANCELADO.equals(evento.tipo())
                    ? "cancelada"
                    : "confirmada";
            String mensagem = String.format(
                    "Olá Aluno #%d! Sua monitoria de %s com %s (%s até %s) foi %s (instância %s).",
                    evento.alunoId(),
                    evento.disciplina(),
                    evento.monitorNome(),
                    evento.inicioSlot(),
                    evento.fimSlot(),
                    acao,
                    evento.origemInstancia());

            notificacaoRepository.save(new NotificacaoEntity(
                    evento.eventId(),
                    evento.agendamentoId(),
                    evento.alunoId(),
                    evento.disciplina(),
                    evento.tipo(),
                    mensagem,
                    "ENVIADA",
                    tentativas
            ));
        });
    }

    private void encaminharParaDlq(AgendamentoEvento evento, String motivoErro) {
        try {
            String routingKeyOriginal = AmqpConstants.TIPO_AGENDAMENTO_CANCELADO.equals(evento.tipo())
                    ? AmqpConstants.ROUTING_KEY_AGENDAMENTO_CANCELADO
                    : AmqpConstants.ROUTING_KEY_AGENDAMENTO_CONFIRMADO;

            DeadLetterEvento dlqEvento = new DeadLetterEvento(
                    evento.eventId(),
                    AmqpConstants.QUEUE_NOTIFICACOES,
                    routingKeyOriginal,
                    motivoErro,
                    BACKOFF_MS.length,
                    Instant.now(),
                    evento
            );

            String dlqJson = objectMapper.writeValueAsString(dlqEvento);
            dlqRepository.save(new NotificacaoDlqEntity(
                    evento.eventId(), motivoErro, BACKOFF_MS.length, dlqJson));

            rabbitTemplate.convertAndSend(
                    AmqpConstants.EXCHANGE_DLX,
                    AmqpConstants.ROUTING_KEY_NOTIFICACOES_DLQ,
                    dlqEvento,
                    msg -> {
                        msg.getMessageProperties().setDeliveryMode(MessageDeliveryMode.PERSISTENT);
                        return msg;
                    }
            );
            log.error("[DLQ] Evento enviado para {} após {} tentativas: eventId={}, motivo={}",
                    AmqpConstants.QUEUE_NOTIFICACOES_DLQ, BACKOFF_MS.length, evento.eventId(), motivoErro);
        } catch (Exception e) {
            log.error("[DLQ] Erro ao gravar/publicar evento na DLQ eventId={}: {}", evento.eventId(), e.getMessage());
        }
    }

    private static void dormir(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
