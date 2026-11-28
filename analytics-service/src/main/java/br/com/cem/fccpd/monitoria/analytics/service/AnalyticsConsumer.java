package br.com.cem.fccpd.monitoria.analytics.service;

import br.com.cem.fccpd.monitoria.analytics.model.EstatisticaDisciplinaEntity;
import br.com.cem.fccpd.monitoria.analytics.model.EventoProcessadoEntity;
import br.com.cem.fccpd.monitoria.analytics.model.EventoProcessadoId;
import br.com.cem.fccpd.monitoria.analytics.repository.EstatisticaDisciplinaRepository;
import br.com.cem.fccpd.monitoria.analytics.repository.EventoProcessadoRepository;
import br.com.cem.fccpd.monitoria.events.AgendamentoEvento;
import br.com.cem.fccpd.monitoria.events.AmqpConstants;
import com.rabbitmq.client.Channel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.io.IOException;

/**
 * Mantém a projeção eventualmente consistente de estatísticas por disciplina
 * a partir dos eventos assíncronos publicados pelo agendamento-service.
 */
@Component
public class AnalyticsConsumer {

    private static final Logger log = LoggerFactory.getLogger(AnalyticsConsumer.class);
    private static final String CONSUMIDOR_NOME = "analytics-service";

    private final EstatisticaDisciplinaRepository estatisticaRepository;
    private final EventoProcessadoRepository processadoRepository;
    private final TransactionTemplate transactionTemplate;

    public AnalyticsConsumer(
            EstatisticaDisciplinaRepository estatisticaRepository,
            EventoProcessadoRepository processadoRepository,
            TransactionTemplate transactionTemplate) {
        this.estatisticaRepository = estatisticaRepository;
        this.processadoRepository = processadoRepository;
        this.transactionTemplate = transactionTemplate;
    }

    @RabbitListener(queues = AmqpConstants.QUEUE_ANALYTICS, containerFactory = "rabbitListenerContainerFactory")
    public void consumir(
            @Payload AgendamentoEvento evento,
            Channel channel,
            @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag) throws IOException {
        try {
            transactionTemplate.executeWithoutResult(status -> {
                EventoProcessadoId id = new EventoProcessadoId(evento.eventId(), CONSUMIDOR_NOME);
                if (processadoRepository.existsById(id)) {
                    log.info("[IDEMPOTENCIA] Evento duplicado ignorado em analytics-service: eventId={}",
                            evento.eventId());
                    return;
                }
                processadoRepository.save(new EventoProcessadoEntity(evento.eventId(), CONSUMIDOR_NOME));

                EstatisticaDisciplinaEntity stats = estatisticaRepository
                        .findById(evento.disciplina())
                        .orElseGet(() -> new EstatisticaDisciplinaEntity(evento.disciplina()));

                if (AmqpConstants.TIPO_AGENDAMENTO_CANCELADO.equals(evento.tipo())) {
                    stats.registrarCancelamento();
                } else {
                    stats.registrarConfirmacao();
                }
                estatisticaRepository.save(stats);
            });

            channel.basicAck(deliveryTag, false);
            log.info("[ANALYTICS] Projeção atualizada: tipo={}, disciplina={}, eventId={}",
                    evento.tipo(), evento.disciplina(), evento.eventId());
        } catch (Exception ex) {
            log.error("[ANALYTICS] Erro ao atualizar projeção eventId={}: {}", evento.eventId(), ex.getMessage());
            channel.basicReject(deliveryTag, true);
        }
    }
}
