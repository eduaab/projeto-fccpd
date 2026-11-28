package br.com.cem.fccpd.monitoria.agendamento.service;

import br.com.cem.fccpd.monitoria.agendamento.exception.RecursoNaoEncontradoException;
import br.com.cem.fccpd.monitoria.agendamento.exception.SlotIndisponivelException;
import br.com.cem.fccpd.monitoria.agendamento.model.*;
import br.com.cem.fccpd.monitoria.agendamento.repository.*;
import br.com.cem.fccpd.monitoria.events.AgendamentoEvento;
import br.com.cem.fccpd.monitoria.events.AmqpConstants;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.Instant;
import java.util.UUID;

/**
 * Núcleo transacional de Consistência Forte:
 * garante ausência de double booking mesmo com múltiplas réplicas concorrentes
 * utilizando UPDATE atômico condicional no PostgreSQL + índice único parcial + Transactional Outbox.
 */
@Service
public class AgendamentoService {

    private static final Logger log = LoggerFactory.getLogger(AgendamentoService.class);

    private final SlotRepository slotRepository;
    private final MonitorRepository monitorRepository;
    private final AgendamentoRepository agendamentoRepository;
    private final OutboxEventoRepository outboxRepository;
    private final OutboxRelayService outboxRelayService;
    private final ObjectMapper objectMapper;
    private final String instanceId;

    public AgendamentoService(
            SlotRepository slotRepository,
            MonitorRepository monitorRepository,
            AgendamentoRepository agendamentoRepository,
            OutboxEventoRepository outboxRepository,
            OutboxRelayService outboxRelayService,
            ObjectMapper objectMapper,
            @Value("${app.instance-id:agendamento-1}") String instanceId) {
        this.slotRepository = slotRepository;
        this.monitorRepository = monitorRepository;
        this.agendamentoRepository = agendamentoRepository;
        this.outboxRepository = outboxRepository;
        this.outboxRelayService = outboxRelayService;
        this.objectMapper = objectMapper;
        this.instanceId = instanceId;
    }

    @Transactional
    public AgendamentoEntity agendar(Long slotId, Long alunoId) {
        if (alunoId == null || alunoId <= 0) {
            throw new IllegalArgumentException("alunoId deve ser um número positivo.");
        }

        int linhasAtualizadas = slotRepository.atualizarStatusSeAtual(
                slotId, StatusSlot.DISPONIVEL, StatusSlot.RESERVADO);

        if (linhasAtualizadas == 0) {
            if (!slotRepository.existsById(slotId)) {
                throw new RecursoNaoEncontradoException("Slot " + slotId + " não existe.");
            }
            log.info("[{}] Conflito detectado no slot {} para aluno {} (já reservado).",
                    instanceId, slotId, alunoId);
            throw new SlotIndisponivelException("Slot " + slotId + " já está reservado.");
        }

        SlotEntity slot = slotRepository.findById(slotId)
                .orElseThrow(() -> new RecursoNaoEncontradoException("Slot " + slotId + " não encontrado."));
        MonitorEntity monitor = monitorRepository.findById(slot.getMonitorId())
                .orElseThrow(() -> new RecursoNaoEncontradoException("Monitor " + slot.getMonitorId() + " não encontrado."));

        AgendamentoEntity agendamento = agendamentoRepository.save(
                new AgendamentoEntity(slotId, alunoId, instanceId));

        registrarOutbox(
                AmqpConstants.TIPO_AGENDAMENTO_CONFIRMADO,
                AmqpConstants.ROUTING_KEY_AGENDAMENTO_CONFIRMADO,
                agendamento,
                slot,
                monitor
        );

        agendarRelayAposCommit();
        log.info("[{}] Agendamento CONFIRMADO: id={}, slotId={}, alunoId={}, disciplina={}",
                instanceId, agendamento.getId(), slotId, alunoId, monitor.getDisciplina());
        return agendamento;
    }

    @Transactional
    public AgendamentoEntity cancelar(Long agendamentoId) {
        Instant agora = Instant.now();
        int linhasAtualizadas = agendamentoRepository.cancelarSeAtivo(
                agendamentoId, StatusAgendamento.CONFIRMADO, StatusAgendamento.CANCELADO, agora);

        if (linhasAtualizadas == 0) {
            if (!agendamentoRepository.existsById(agendamentoId)) {
                throw new RecursoNaoEncontradoException("Agendamento " + agendamentoId + " não existe.");
            }
            throw new SlotIndisponivelException("Agendamento " + agendamentoId + " já foi cancelado.");
        }

        AgendamentoEntity agendamento = agendamentoRepository.findById(agendamentoId)
                .orElseThrow(() -> new RecursoNaoEncontradoException("Agendamento " + agendamentoId + " não encontrado."));

        slotRepository.atualizarStatusSeAtual(
                agendamento.getSlotId(), StatusSlot.RESERVADO, StatusSlot.DISPONIVEL);

        SlotEntity slot = slotRepository.findById(agendamento.getSlotId())
                .orElseThrow(() -> new RecursoNaoEncontradoException("Slot não encontrado."));
        MonitorEntity monitor = monitorRepository.findById(slot.getMonitorId())
                .orElseThrow(() -> new RecursoNaoEncontradoException("Monitor não encontrado."));

        registrarOutbox(
                AmqpConstants.TIPO_AGENDAMENTO_CANCELADO,
                AmqpConstants.ROUTING_KEY_AGENDAMENTO_CANCELADO,
                agendamento,
                slot,
                monitor
        );

        agendarRelayAposCommit();
        log.info("[{}] Agendamento CANCELADO: id={}, slotId={}, alunoId={}",
                instanceId, agendamento.getId(), slot.getId(), agendamento.getAlunoId());
        return agendamento;
    }

    private void registrarOutbox(
            String tipoEvento,
            String routingKey,
            AgendamentoEntity agendamento,
            SlotEntity slot,
            MonitorEntity monitor) {
        String eventId = UUID.randomUUID().toString();
        AgendamentoEvento evento = new AgendamentoEvento(
                eventId,
                tipoEvento,
                agendamento.getId(),
                slot.getId(),
                monitor.getId(),
                monitor.getNome(),
                monitor.getDisciplina(),
                agendamento.getAlunoId(),
                slot.getInicio(),
                slot.getFim(),
                Instant.now(),
                instanceId
        );
        try {
            String json = objectMapper.writeValueAsString(evento);
            outboxRepository.save(new OutboxEventoEntity(eventId, routingKey, json));
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Erro ao serializar evento de outbox", e);
        }
    }

    private void agendarRelayAposCommit() {
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    outboxRelayService.dispararAssincrono();
                }
            });
        }
    }
}
