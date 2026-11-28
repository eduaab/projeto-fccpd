package br.com.cem.fccpd.monitoria.agendamento.dto;

import java.time.LocalDateTime;

public final class RequestsDTO {

    private RequestsDTO() {
    }

    public record CriarMonitorRequest(String nome, String disciplina, Double avaliacaoMedia) {
    }

    public record CriarSlotRequest(LocalDateTime inicio, LocalDateTime fim) {
    }

    public record CriarSlotsLoteRequest(int quantidade, LocalDateTime inicioBase, Integer duracaoMinutos) {
    }

    public record AgendarRequest(Long alunoId) {
    }
}
