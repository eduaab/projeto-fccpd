package br.com.cem.fccpd.monitoria.notificacao.model;

import jakarta.persistence.*;
import java.time.Instant;

@Entity
@Table(name = "eventos_processados")
@IdClass(EventoProcessadoId.class)
public class EventoProcessadoEntity {

    @Id
    @Column(name = "event_id", length = 64)
    private String eventId;

    @Id
    @Column(name = "consumidor", length = 80)
    private String consumidor;

    @Column(name = "processado_em", nullable = false)
    private Instant processadoEm = Instant.now();

    public EventoProcessadoEntity() {
    }

    public EventoProcessadoEntity(String eventId, String consumidor) {
        this.eventId = eventId;
        this.consumidor = consumidor;
        this.processadoEm = Instant.now();
    }

    public String getEventId() {
        return eventId;
    }

    public String getConsumidor() {
        return consumidor;
    }

    public Instant getProcessadoEm() {
        return processadoEm;
    }
}
