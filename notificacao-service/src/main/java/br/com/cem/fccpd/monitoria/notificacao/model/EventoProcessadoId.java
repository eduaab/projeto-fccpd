package br.com.cem.fccpd.monitoria.notificacao.model;

import java.io.Serializable;
import java.util.Objects;

public class EventoProcessadoId implements Serializable {
    private String eventId;
    private String consumidor;

    public EventoProcessadoId() {
    }

    public EventoProcessadoId(String eventId, String consumidor) {
        this.eventId = eventId;
        this.consumidor = consumidor;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof EventoProcessadoId that)) return false;
        return Objects.equals(eventId, that.eventId) && Objects.equals(consumidor, that.consumidor);
    }

    @Override
    public int hashCode() {
        return Objects.hash(eventId, consumidor);
    }
}
