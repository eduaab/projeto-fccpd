package br.com.cem.fccpd.monitoria.analytics;

import br.com.cem.fccpd.monitoria.analytics.service.OtimizacaoGradeEngine;
import br.com.cem.fccpd.monitoria.analytics.service.OtimizacaoGradeEngine.ComparacaoOtimizacao;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class OtimizacaoGradeEngineTest {

    @Test
    void deveGerarResultadosIdenticosEntreExecucaoSequencialEParalela() {
        OtimizacaoGradeEngine engine = new OtimizacaoGradeEngine();

        ComparacaoOtimizacao comp = engine.comparar(4, 400, 80, 40, 12345L);

        assertTrue(comp.checksumsIguais(), "Checksums SHA-256 globais devem ser idênticos");
        assertEquals(comp.sequencial().checksumGlobal(), comp.paralelo().checksumGlobal());
        assertEquals(comp.sequencial().scoreMedio(), comp.paralelo().scoreMedio());
        assertEquals(comp.sequencial().topDisciplinasDemanda(), comp.paralelo().topDisciplinasDemanda());
        assertEquals(1, comp.sequencial().threadsUtilizadas());
        assertEquals(4, comp.paralelo().threadsUtilizadas());
    }
}
