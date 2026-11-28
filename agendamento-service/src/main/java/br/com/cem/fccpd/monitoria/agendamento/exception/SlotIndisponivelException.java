package br.com.cem.fccpd.monitoria.agendamento.exception;

public class SlotIndisponivelException extends RuntimeException {
    public SlotIndisponivelException(String mensagem) {
        super(mensagem);
    }
}
