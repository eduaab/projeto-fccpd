package br.com.cem.fccpd.monitoria.analytics.model;

import jakarta.persistence.*;
import java.time.Instant;

@Entity
@Table(name = "analytics_execucoes_otimizacao")
public class ExecucaoOtimizacaoEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false, length = 20)
    private String modo;

    @Column(nullable = false)
    private int threads;

    @Column(name = "total_alunos", nullable = false)
    private int totalAlunos;

    @Column(name = "total_slots", nullable = false)
    private int totalSlots;

    @Column(name = "iteracoes_hash", nullable = false)
    private int iteracoesHash;

    @Column(name = "tempo_ms", nullable = false)
    private double tempoMs;

    @Column(name = "tempo_fase_paralela_ms", nullable = false)
    private double tempoFaseParalelaMs;

    @Column(name = "tempo_fase_serial_ms", nullable = false)
    private double tempoFaseSerialMs;

    @Column(name = "throughput_alunos_seg", nullable = false)
    private double throughputAlunosSeg;

    @Column(name = "score_medio", nullable = false)
    private double scoreMedio;

    @Column(name = "checksum_global", nullable = false, length = 128)
    private String checksumGlobal;

    @Column(name = "executado_em", nullable = false)
    private Instant executadoEm = Instant.now();

    public ExecucaoOtimizacaoEntity() {
    }

    public ExecucaoOtimizacaoEntity(
            String modo,
            int threads,
            int totalAlunos,
            int totalSlots,
            int iteracoesHash,
            double tempoMs,
            double tempoFaseParalelaMs,
            double tempoFaseSerialMs,
            double throughputAlunosSeg,
            double scoreMedio,
            String checksumGlobal) {
        this.modo = modo;
        this.threads = threads;
        this.totalAlunos = totalAlunos;
        this.totalSlots = totalSlots;
        this.iteracoesHash = iteracoesHash;
        this.tempoMs = tempoMs;
        this.tempoFaseParalelaMs = tempoFaseParalelaMs;
        this.tempoFaseSerialMs = tempoFaseSerialMs;
        this.throughputAlunosSeg = throughputAlunosSeg;
        this.scoreMedio = scoreMedio;
        this.checksumGlobal = checksumGlobal;
        this.executadoEm = Instant.now();
    }

    public Long getId() {
        return id;
    }

    public String getModo() {
        return modo;
    }

    public int getThreads() {
        return threads;
    }

    public int getTotalAlunos() {
        return totalAlunos;
    }

    public int getTotalSlots() {
        return totalSlots;
    }

    public int getIteracoesHash() {
        return iteracoesHash;
    }

    public double getTempoMs() {
        return tempoMs;
    }

    public double getTempoFaseParalelaMs() {
        return tempoFaseParalelaMs;
    }

    public double getTempoFaseSerialMs() {
        return tempoFaseSerialMs;
    }

    public double getThroughputAlunosSeg() {
        return throughputAlunosSeg;
    }

    public double getScoreMedio() {
        return scoreMedio;
    }

    public String getChecksumGlobal() {
        return checksumGlobal;
    }

    public Instant getExecutadoEm() {
        return executadoEm;
    }
}
