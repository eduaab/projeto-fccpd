package br.com.cem.fccpd.monitoria.analytics.controller;

import br.com.cem.fccpd.monitoria.analytics.model.EstatisticaDisciplinaEntity;
import br.com.cem.fccpd.monitoria.analytics.model.ExecucaoOtimizacaoEntity;
import br.com.cem.fccpd.monitoria.analytics.repository.EstatisticaDisciplinaRepository;
import br.com.cem.fccpd.monitoria.analytics.repository.ExecucaoOtimizacaoRepository;
import br.com.cem.fccpd.monitoria.analytics.service.OtimizacaoGradeEngine;
import br.com.cem.fccpd.monitoria.analytics.service.OtimizacaoGradeEngine.ComparacaoOtimizacao;
import br.com.cem.fccpd.monitoria.analytics.service.OtimizacaoGradeEngine.ParametrosOtimizacao;
import br.com.cem.fccpd.monitoria.analytics.service.OtimizacaoGradeEngine.ResultadoOtimizacao;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/analytics")
public class AnalyticsController {

    private final EstatisticaDisciplinaRepository estatisticaRepository;
    private final ExecucaoOtimizacaoRepository execucaoRepository;
    private final OtimizacaoGradeEngine otimizacaoEngine;

    public AnalyticsController(
            EstatisticaDisciplinaRepository estatisticaRepository,
            ExecucaoOtimizacaoRepository execucaoRepository,
            OtimizacaoGradeEngine otimizacaoEngine) {
        this.estatisticaRepository = estatisticaRepository;
        this.execucaoRepository = execucaoRepository;
        this.otimizacaoEngine = otimizacaoEngine;
    }

    public record ExecutarOtimizacaoRequest(
            String modo,
            Integer threads,
            Integer totalAlunos,
            Integer totalSlots,
            Integer iteracoesHash,
            Long seed
    ) {
    }

    @GetMapping("/resumo")
    public Map<String, Object> resumo() {
        List<EstatisticaDisciplinaEntity> porDisciplina =
                estatisticaRepository.findAllByOrderByAgendamentosAtivosDesc();
        long totalConfirmados = porDisciplina.stream().mapToLong(EstatisticaDisciplinaEntity::getTotalConfirmados).sum();
        long totalCancelados = porDisciplina.stream().mapToLong(EstatisticaDisciplinaEntity::getTotalCancelados).sum();
        long totalAtivos = porDisciplina.stream().mapToLong(EstatisticaDisciplinaEntity::getAgendamentosAtivos).sum();

        return Map.of(
                "totalConfirmados", totalConfirmados,
                "totalCancelados", totalCancelados,
                "agendamentosAtivos", totalAtivos,
                "porDisciplina", porDisciplina,
                "ultimasOtimizacoes", execucaoRepository.findTop20ByOrderByIdDesc()
        );
    }

    @PostMapping("/otimizacao/executar")
    public ResultadoOtimizacao executar(@RequestBody(required = false) ExecutarOtimizacaoRequest req) {
        ParametrosOtimizacao params = req == null
                ? ParametrosOtimizacao.comDefaults("PARALELO", null, null, null, null, null)
                : ParametrosOtimizacao.comDefaults(
                        req.modo(), req.threads(), req.totalAlunos(), req.totalSlots(), req.iteracoesHash(), req.seed());

        ResultadoOtimizacao resultado = otimizacaoEngine.executar(params);
        execucaoRepository.save(new ExecucaoOtimizacaoEntity(
                resultado.modo(),
                resultado.threadsUtilizadas(),
                resultado.totalAlunos(),
                resultado.totalSlots(),
                resultado.iteracoesHash(),
                resultado.tempoTotalMs(),
                resultado.tempoFaseParalelaMs(),
                resultado.tempoFaseSerialMs(),
                resultado.throughputAlunosPorSeg(),
                resultado.scoreMedio(),
                resultado.checksumGlobal()
        ));
        return resultado;
    }

    @PostMapping("/otimizacao/comparar")
    public ComparacaoOtimizacao comparar(@RequestBody(required = false) ExecutarOtimizacaoRequest req) {
        Integer threads = req != null ? req.threads() : null;
        Integer alunos = req != null ? req.totalAlunos() : null;
        Integer slots = req != null ? req.totalSlots() : null;
        Integer hashIters = req != null ? req.iteracoesHash() : null;
        Long seed = req != null ? req.seed() : null;

        ComparacaoOtimizacao comp = otimizacaoEngine.comparar(threads, alunos, slots, hashIters, seed);
        salvarExecucao(comp.sequencial());
        salvarExecucao(comp.paralelo());
        return comp;
    }

    private void salvarExecucao(ResultadoOtimizacao r) {
        execucaoRepository.save(new ExecucaoOtimizacaoEntity(
                r.modo(),
                r.threadsUtilizadas(),
                r.totalAlunos(),
                r.totalSlots(),
                r.iteracoesHash(),
                r.tempoTotalMs(),
                r.tempoFaseParalelaMs(),
                r.tempoFaseSerialMs(),
                r.throughputAlunosPorSeg(),
                r.scoreMedio(),
                r.checksumGlobal()
        ));
    }
}
