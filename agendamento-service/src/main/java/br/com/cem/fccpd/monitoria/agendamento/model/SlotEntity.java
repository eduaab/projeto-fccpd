package br.com.cem.fccpd.monitoria.agendamento.model;

import jakarta.persistence.*;
import java.time.LocalDateTime;

@Entity
@Table(name = "slots")
public class SlotEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "monitor_id", nullable = false)
    private Long monitorId;

    @Column(nullable = false)
    private LocalDateTime inicio;

    @Column(nullable = false)
    private LocalDateTime fim;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 30)
    private StatusSlot status = StatusSlot.DISPONIVEL;

    @Version
    @Column(nullable = false)
    private Long version = 0L;

    public SlotEntity() {
    }

    public SlotEntity(Long monitorId, LocalDateTime inicio, LocalDateTime fim) {
        this.monitorId = monitorId;
        this.inicio = inicio;
        this.fim = fim;
        this.status = StatusSlot.DISPONIVEL;
        this.version = 0L;
    }

    public Long getId() {
        return id;
    }

    public Long getMonitorId() {
        return monitorId;
    }

    public void setMonitorId(Long monitorId) {
        this.monitorId = monitorId;
    }

    public LocalDateTime getInicio() {
        return inicio;
    }

    public void setInicio(LocalDateTime inicio) {
        this.inicio = inicio;
    }

    public LocalDateTime getFim() {
        return fim;
    }

    public void setFim(LocalDateTime fim) {
        this.fim = fim;
    }

    public StatusSlot getStatus() {
        return status;
    }

    public void setStatus(StatusSlot status) {
        this.status = status;
    }

    public Long getVersion() {
        return version;
    }
}
