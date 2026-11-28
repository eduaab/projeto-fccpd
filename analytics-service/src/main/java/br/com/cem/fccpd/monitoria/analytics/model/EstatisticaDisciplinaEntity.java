package br.com.cem.fccpd.monitoria.analytics.model;

import jakarta.persistence.*;
import java.time.Instant;

@Entity
@Table(name = "estatisticas_disciplina")
public class EstatisticaDisciplinaEntity {

    @Id
    @Column(length = 120)
    private String disciplina;

    @Column(name = "total_confirmados", nullable = false)
    private long totalConfirmados;

    @Column(name = "total_cancelados", nullable = false)
    private long totalCancelados;

    @Column(name = "agendamentos_ativos", nullable = false)
    private long agendamentosAtivos;

    @Column(name = "ultimo_evento_em", nullable = false)
    private Instant ultimoEventoEm = Instant.now();

    public EstatisticaDisciplinaEntity() {
    }

    public EstatisticaDisciplinaEntity(String disciplina) {
        this.disciplina = disciplina;
        this.ultimoEventoEm = Instant.now();
    }

    public void registrarConfirmacao() {
        this.totalConfirmados++;
        this.agendamentosAtivos++;
        this.ultimoEventoEm = Instant.now();
    }

    public void registrarCancelamento() {
        this.totalCancelados++;
        if (this.agendamentosAtivos > 0) {
            this.agendamentosAtivos--;
        }
        this.ultimoEventoEm = Instant.now();
    }

    public String getDisciplina() {
        return disciplina;
    }

    public long getTotalConfirmados() {
        return totalConfirmados;
    }

    public long getTotalCancelados() {
        return totalCancelados;
    }

    public long getAgendamentosAtivos() {
        return agendamentosAtivos;
    }

    public Instant getUltimoEventoEm() {
        return ultimoEventoEm;
    }
}
