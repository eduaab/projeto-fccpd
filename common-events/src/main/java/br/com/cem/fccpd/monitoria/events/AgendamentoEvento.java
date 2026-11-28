package br.com.cem.fccpd.monitoria.events;

import java.time.Instant;
import java.time.LocalDateTime;

/**
 * Evento de domínio publicado via Outbox quando um agendamento é confirmado ou cancelado.
 */
public record AgendamentoEvento(
        String eventId,
        String tipo,
        Long agendamentoId,
        Long slotId,
        Long monitorId,
        String monitorNome,
        String disciplina,
        Long alunoId,
        LocalDateTime inicioSlot,
        LocalDateTime fimSlot,
        Instant ocorridoEm,
        String origemInstancia
) {
}
