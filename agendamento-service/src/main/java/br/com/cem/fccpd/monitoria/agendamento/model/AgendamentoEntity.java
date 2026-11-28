package br.com.cem.fccpd.monitoria.agendamento.model;

import jakarta.persistence.*;
import java.time.Instant;

@Entity
@Table(name = "agendamentos")
public class AgendamentoEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "slot_id", nullable = false)
    private Long slotId;

    @Column(name = "aluno_id", nullable = false)
    private Long alunoId;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 30)
    private StatusAgendamento status = StatusAgendamento.CONFIRMADO;

    @Column(name = "data_hora_criacao", nullable = false)
    private Instant dataHoraCriacao = Instant.now();

    @Column(name = "data_hora_cancelamento")
    private Instant dataHoraCancelamento;

    @Column(name = "instancia_processadora", nullable = false, length = 80)
    private String instanciaProcessadora;

    public AgendamentoEntity() {
    }

    public AgendamentoEntity(Long slotId, Long alunoId, String instanciaProcessadora) {
        this.slotId = slotId;
        this.alunoId = alunoId;
        this.status = StatusAgendamento.CONFIRMADO;
        this.dataHoraCriacao = Instant.now();
        this.instanciaProcessadora = instanciaProcessadora;
    }

    public Long getId() {
        return id;
    }

    public Long getSlotId() {
        return slotId;
    }

    public Long getAlunoId() {
        return alunoId;
    }

    public StatusAgendamento getStatus() {
        return status;
    }

    public void setStatus(StatusAgendamento status) {
        this.status = status;
    }

    public Instant getDataHoraCriacao() {
        return dataHoraCriacao;
    }

    public Instant getDataHoraCancelamento() {
        return dataHoraCancelamento;
    }

    public void setDataHoraCancelamento(Instant dataHoraCancelamento) {
        this.dataHoraCancelamento = dataHoraCancelamento;
    }

    public String getInstanciaProcessadora() {
        return instanciaProcessadora;
    }
}
