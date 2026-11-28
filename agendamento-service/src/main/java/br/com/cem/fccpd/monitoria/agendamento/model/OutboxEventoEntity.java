package br.com.cem.fccpd.monitoria.agendamento.model;

import jakarta.persistence.*;
import java.time.Instant;

@Entity
@Table(name = "outbox_eventos")
public class OutboxEventoEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "event_id", nullable = false, unique = true, length = 64)
    private String eventId;

    @Column(name = "routing_key", nullable = false, length = 120)
    private String routingKey;

    @Column(name = "payload_json", nullable = false, columnDefinition = "TEXT")
    private String payloadJson;

    @Column(nullable = false)
    private boolean publicado = false;

    @Column(nullable = false)
    private int tentativas = 0;

    @Column(name = "criado_em", nullable = false)
    private Instant criadoEm = Instant.now();

    @Column(name = "publicado_em")
    private Instant publicadoEm;

    public OutboxEventoEntity() {
    }

    public OutboxEventoEntity(String eventId, String routingKey, String payloadJson) {
        this.eventId = eventId;
        this.routingKey = routingKey;
        this.payloadJson = payloadJson;
        this.publicado = false;
        this.tentativas = 0;
        this.criadoEm = Instant.now();
    }

    public Long getId() {
        return id;
    }

    public String getEventId() {
        return eventId;
    }

    public String getRoutingKey() {
        return routingKey;
    }

    public String getPayloadJson() {
        return payloadJson;
    }

    public boolean isPublicado() {
        return publicado;
    }

    public void marcarPublicado() {
        this.publicado = true;
        this.publicadoEm = Instant.now();
    }

    public void registrarTentativaFalha() {
        this.tentativas += 1;
    }

    public int getTentativas() {
        return tentativas;
    }

    public Instant getCriadoEm() {
        return criadoEm;
    }

    public Instant getPublicadoEm() {
        return publicadoEm;
    }
}
