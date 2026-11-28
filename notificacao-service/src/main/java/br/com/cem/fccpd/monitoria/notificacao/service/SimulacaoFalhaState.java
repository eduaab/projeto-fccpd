package br.com.cem.fccpd.monitoria.notificacao.service;

import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

@Component
public class SimulacaoFalhaState {

    public enum ModoFalha {
        OFF,
        TRANSIENTE,
        PERMANENTE
    }

    private final AtomicReference<ModoFalha> modo = new AtomicReference<>(ModoFalha.OFF);
    private final AtomicInteger atrasoMs = new AtomicInteger(0);

    public ModoFalha getModo() {
        return modo.get();
    }

    public int getAtrasoMs() {
        return atrasoMs.get();
    }

    public void configurar(ModoFalha novoModo, int novoAtrasoMs) {
        if (novoModo != null) {
            this.modo.set(novoModo);
        }
        this.atrasoMs.set(Math.max(0, Math.min(novoAtrasoMs, 15000)));
    }
}
