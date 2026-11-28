package br.com.cem.fccpd.monitoria.agendamento.service;

import br.com.cem.fccpd.monitoria.agendamento.model.OutboxEventoEntity;
import br.com.cem.fccpd.monitoria.agendamento.repository.OutboxEventoRepository;
import br.com.cem.fccpd.monitoria.events.AgendamentoEvento;
import br.com.cem.fccpd.monitoria.events.AmqpConstants;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Publica eventos pendentes da tabela outbox_eventos para o broker AMQP usando
 * FOR UPDATE SKIP LOCKED e um worker único coalescido (evita tempestade de canais AMQP sob carga alta).
 */
@Service
public class OutboxRelayService {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelayService.class);

    private final OutboxEventoRepository outboxRepository;
    private final RabbitTemplate rabbitTemplate;
    private final ObjectMapper objectMapper;
    private final TransactionTemplate transactionTemplate;
    private final boolean amqpTransacted;
    private final String instanceId;

    private final ExecutorService relayExecutor = Executors.newSingleThreadExecutor(r -> {
        Thread t = new Thread(r, "outbox-relay-worker");
        t.setDaemon(true);
        return t;
    });
    private final AtomicBoolean relayAgendado = new AtomicBoolean(false);
    private final ReentrantLock relayLock = new ReentrantLock();

    public OutboxRelayService(
            OutboxEventoRepository outboxRepository,
            RabbitTemplate rabbitTemplate,
            ObjectMapper objectMapper,
            TransactionTemplate transactionTemplate,
            @Value("${app.amqp.transacted:true}") boolean amqpTransacted,
            @Value("${app.instance-id:agendamento-1}") String instanceId) {
        this.outboxRepository = outboxRepository;
        this.rabbitTemplate = rabbitTemplate;
        this.objectMapper = objectMapper;
        this.transactionTemplate = transactionTemplate;
        this.amqpTransacted = amqpTransacted;
        this.instanceId = instanceId;
    }

    public void dispararAssincrono() {
        if (relayAgendado.compareAndSet(false, true)) {
            relayExecutor.submit(this::drenarAteEsvaziar);
        }
    }

    private void drenarAteEsvaziar() {
        try {
            relayAgendado.set(false);
            for (int ciclo = 0; ciclo < 10; ciclo++) {
                int processados = processarLotePendente();
                if (processados == 0) {
                    break;
                }
            }
        } catch (Exception e) {
            log.warn("[{}] Relay assíncrono falhou (será retomado pelo agendador): {}",
                    instanceId, e.getMessage());
        }
    }

    @Scheduled(fixedDelayString = "${app.outbox.poll-ms:300}")
    public int processarLotePendente() {
        if (!relayLock.tryLock()) {
            return 0;
        }
        try {
            Integer qtd = transactionTemplate.execute(status -> {
                List<OutboxEventoEntity> pendentes = outboxRepository.buscarPendentesComSkipLocked();
                if (pendentes.isEmpty()) {
                    return 0;
                }

                for (OutboxEventoEntity registro : pendentes) {
                    publicarRegistro(registro);
                }
                return pendentes.size();
            });
            return qtd != null ? qtd : 0;
        } finally {
            relayLock.unlock();
        }
    }

    private void publicarRegistro(OutboxEventoEntity registro) {
        try {
            AgendamentoEvento evento = objectMapper.readValue(
                    registro.getPayloadJson(), AgendamentoEvento.class);

            if (amqpTransacted) {
                rabbitTemplate.convertAndSend(
                        AmqpConstants.EXCHANGE_EVENTOS,
                        registro.getRoutingKey(),
                        evento,
                        message -> {
                            message.getMessageProperties().setDeliveryMode(MessageDeliveryMode.PERSISTENT);
                            message.getMessageProperties().setMessageId(evento.eventId());
                            return message;
                        }
                );
            } else {
                CorrelationData correlationData = new CorrelationData(evento.eventId());
                rabbitTemplate.convertAndSend(
                        AmqpConstants.EXCHANGE_EVENTOS,
                        registro.getRoutingKey(),
                        evento,
                        message -> {
                            message.getMessageProperties().setDeliveryMode(MessageDeliveryMode.PERSISTENT);
                            message.getMessageProperties().setMessageId(evento.eventId());
                            return message;
                        },
                        correlationData
                );
                CorrelationData.Confirm confirm = correlationData.getFuture().get(5, TimeUnit.SECONDS);
                if (confirm == null || !confirm.isAck()) {
                    throw new IllegalStateException("Broker não confirmou publicação (NACK).");
                }
            }

            registro.marcarPublicado();
            outboxRepository.save(registro);
            log.info("[{}] Outbox publicado: eventId={}, routingKey={}",
                    instanceId, registro.getEventId(), registro.getRoutingKey());
        } catch (Exception e) {
            registro.registrarTentativaFalha();
            outboxRepository.save(registro);
            log.error("[{}] Falha ao publicar outbox eventId={} (tentativa={}): {}",
                    instanceId, registro.getEventId(), registro.getTentativas(), e.getMessage());
        }
    }

    @PreDestroy
    public void encerrar() {
        relayExecutor.shutdownNow();
    }
}
