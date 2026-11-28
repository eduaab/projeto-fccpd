package br.com.cem.fccpd.monitoria.agendamento.model;

import jakarta.persistence.*;
import java.time.Instant;

@Entity
@Table(name = "monitores")
public class MonitorEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false, length = 120)
    private String nome;

    @Column(nullable = false, length = 120)
    private String disciplina;

    @Column(name = "avaliacao_media", nullable = false)
    private Double avaliacaoMedia = 4.8;

    @Column(name = "criado_em", nullable = false)
    private Instant criadoEm = Instant.now();

    public MonitorEntity() {
    }

    public MonitorEntity(String nome, String disciplina, Double avaliacaoMedia) {
        this.nome = nome;
        this.disciplina = disciplina;
        this.avaliacaoMedia = avaliacaoMedia != null ? avaliacaoMedia : 4.8;
        this.criadoEm = Instant.now();
    }

    public Long getId() {
        return id;
    }

    public String getNome() {
        return nome;
    }

    public void setNome(String nome) {
        this.nome = nome;
    }

    public String getDisciplina() {
        return disciplina;
    }

    public void setDisciplina(String disciplina) {
        this.disciplina = disciplina;
    }

    public Double getAvaliacaoMedia() {
        return avaliacaoMedia;
    }

    public void setAvaliacaoMedia(Double avaliacaoMedia) {
        this.avaliacaoMedia = avaliacaoMedia;
    }

    public Instant getCriadoEm() {
        return criadoEm;
    }
}
