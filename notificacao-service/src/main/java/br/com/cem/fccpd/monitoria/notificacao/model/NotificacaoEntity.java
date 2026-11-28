package br.com.cem.fccpd.monitoria.notificacao.model;

import jakarta.persistence.*;
import java.time.Instant;

@Entity
@Table(name = "notificacoes")
public class NotificacaoEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "event_id", nullable = false, unique = true, length = 64)
    private String eventId;

    @Column(name = "agendamento_id", nullable = false)
    private Long agendamentoId;

    @Column(name = "aluno_id", nullable = false)
    private Long alunoId;

    @Column(nullable = false, length = 120)
    private String disciplina;

    @Column(nullable = false, length = 60)
    private String tipo;

    @Column(nullable = false, columnDefinition = "TEXT")
    private String mensagem;

    @Column(nullable = false, length = 30)
    private String status;

    @Column(nullable = false)
    private int tentativas;

    @Column(name = "criado_em", nullable = false)
    private Instant criadoEm = Instant.now();

    public NotificacaoEntity() {
    }

    public NotificacaoEntity(
            String eventId,
            Long agendamentoId,
            Long alunoId,
            String disciplina,
            String tipo,
            String mensagem,
            String status,
            int tentativas) {
        this.eventId = eventId;
        this.agendamentoId = agendamentoId;
        this.alunoId = alunoId;
        this.disciplina = disciplina;
        this.tipo = tipo;
        this.mensagem = mensagem;
        this.status = status;
        this.tentativas = tentativas;
        this.criadoEm = Instant.now();
    }

    public Long getId() {
        return id;
    }

    public String getEventId() {
        return eventId;
    }

    public Long getAgendamentoId() {
        return agendamentoId;
    }

    public Long getAlunoId() {
        return alunoId;
    }

    public String getDisciplina() {
        return disciplina;
    }

    public String getTipo() {
        return tipo;
    }

    public String getMensagem() {
        return mensagem;
    }

    public String getStatus() {
        return status;
    }

    public int getTentativas() {
        return tentativas;
    }

    public Instant getCriadoEm() {
        return criadoEm;
    }
}
