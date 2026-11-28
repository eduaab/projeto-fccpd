package br.com.cem.fccpd.monitoria.notificacao.model;

import jakarta.persistence.*;
import java.time.Instant;

@Entity
@Table(name = "notificacoes_dlq")
public class NotificacaoDlqEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "event_id", nullable = false, length = 64)
    private String eventId;

    @Column(name = "motivo_erro", nullable = false, columnDefinition = "TEXT")
    private String motivoErro;

    @Column(nullable = false)
    private int tentativas;

    @Column(name = "payload_json", nullable = false, columnDefinition = "TEXT")
    private String payloadJson;

    @Column(nullable = false)
    private boolean reprocessado = false;

    @Column(name = "criado_em", nullable = false)
    private Instant criadoEm = Instant.now();

    public NotificacaoDlqEntity() {
    }

    public NotificacaoDlqEntity(String eventId, String motivoErro, int tentativas, String payloadJson) {
        this.eventId = eventId;
        this.motivoErro = motivoErro;
        this.tentativas = tentativas;
        this.payloadJson = payloadJson;
        this.reprocessado = false;
        this.criadoEm = Instant.now();
    }

    public Long getId() {
        return id;
    }

    public String getEventId() {
        return eventId;
    }

    public String getMotivoErro() {
        return motivoErro;
    }

    public int getTentativas() {
        return tentativas;
    }

    public String getPayloadJson() {
        return payloadJson;
    }

    public boolean isReprocessado() {
        return reprocessado;
    }

    public void marcarReprocessado() {
        this.reprocessado = true;
    }

    public Instant getCriadoEm() {
        return criadoEm;
    }
}
