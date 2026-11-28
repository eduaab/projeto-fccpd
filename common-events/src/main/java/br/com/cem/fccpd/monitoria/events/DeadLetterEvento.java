package br.com.cem.fccpd.monitoria.events;

import java.time.Instant;

/**
 * Envelope armazenado na Dead Letter Queue (DLQ) quando um evento falha após todas as tentativas de retry.
 */
public record DeadLetterEvento(
        String eventId,
        String filaOrigem,
        String routingKeyOrigem,
        String motivoErro,
        int tentativas,
        Instant falhouEm,
        AgendamentoEvento payloadOriginal
) {
}
