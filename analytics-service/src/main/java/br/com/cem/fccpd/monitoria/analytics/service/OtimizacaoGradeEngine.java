package br.com.cem.fccpd.monitoria.analytics.service;

import org.springframework.stereotype.Service;

import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.*;
import java.util.concurrent.*;

/**
 * Motor de Otimização de Grade e Assinatura de Comprovantes de Monitoria (CPU-bound).
 *
 * Executa exatamente o mesmo trabalho matemático e criptográfico em 1 thread (SEQUENCIAL)
 * ou N threads (PARALELO via ExecutorService fixo com particionamento por chunks sem locks),
 * garantindo checksum SHA-256 global bit-a-bit idêntico.
 */
@Service
public class OtimizacaoGradeEngine {

    public static final List<String> DISCIPLINAS = List.of(
            "Cálculo I",
            "Cálculo II",
            "Estrutura de Dados",
            "Algoritmos",
            "Banco de Dados",
            "Sistemas Distribuídos",
            "Física I",
            "Álgebra Linear",
            "Redes de Computadores",
            "Sistemas Operacionais",
            "Engenharia de Software",
            "Probabilidade e Estatística"
    );

    public record ParametrosOtimizacao(
            String modo,
            int threads,
            int totalAlunos,
            int totalSlots,
            int iteracoesHash,
            long seed
    ) {
        public static ParametrosOtimizacao comDefaults(
                String modo, Integer threads, Integer totalAlunos, Integer totalSlots, Integer iteracoesHash, Long seed) {
            int maxCores = Runtime.getRuntime().availableProcessors();
            int t = threads != null && threads > 0 ? Math.min(threads, 64) : maxCores;
            String m = (modo != null && modo.equalsIgnoreCase("SEQUENCIAL")) ? "SEQUENCIAL" : "PARALELO";
            if ("SEQUENCIAL".equals(m)) {
                t = 1;
            }
            int alunos = totalAlunos != null && totalAlunos > 0 ? Math.min(totalAlunos, 50_000) : 4000;
            int slots = totalSlots != null && totalSlots > 0 ? Math.min(totalSlots, 5_000) : 400;
            int hashIters = iteracoesHash != null && iteracoesHash > 0 ? Math.min(iteracoesHash, 5_000) : 250;
            long s = seed != null ? seed : 42L;
            return new ParametrosOtimizacao(m, t, alunos, slots, hashIters, s);
        }
    }

    public record DisciplinaDemanda(String disciplina, long alocacoesTop1, double percentual) {
    }

    public record ResultadoOtimizacao(
            String modo,
            int threadsUtilizadas,
            int nucleosDisponiveis,
            int totalAlunos,
            int totalSlots,
            int iteracoesHash,
            long seed,
            double tempoTotalMs,
            double tempoFaseParalelaMs,
            double tempoFaseSerialMs,
            double throughputAlunosPorSeg,
            double scoreMedio,
            String checksumGlobal,
            List<DisciplinaDemanda> topDisciplinasDemanda
    ) {
    }

    public record ComparacaoOtimizacao(
            ResultadoOtimizacao sequencial,
            ResultadoOtimizacao paralelo,
            double speedup,
            double eficienciaPercentual,
            boolean checksumsIguais
    ) {
    }

    private record SlotCandidato(
            int slotId,
            int disciplinaIdx,
            int monitorId,
            long horarioBitmask,
            double avaliacaoMonitor,
            double dificuldade,
            double fatorLotacao
    ) {
    }

    private record AlunoPerfil(
            int alunoId,
            int disciplinaPrioritaria,
            int disciplinaSecundaria,
            long disponibilidadeMask,
            double nivelAtual,
            double pesoNota
    ) {
    }

    private record ResultadoAluno(
            int alunoId,
            int top1SlotId,
            int top1DisciplinaIdx,
            double scoreTotalTop3,
            byte[] voucherDigest
    ) {
    }

    public ComparacaoOtimizacao comparar(
            Integer threadsParalelo, Integer totalAlunos, Integer totalSlots, Integer iteracoesHash, Long seed) {
        ParametrosOtimizacao pSeq = ParametrosOtimizacao.comDefaults(
                "SEQUENCIAL", 1, totalAlunos, totalSlots, iteracoesHash, seed);
        ParametrosOtimizacao pPar = ParametrosOtimizacao.comDefaults(
                "PARALELO", threadsParalelo, totalAlunos, totalSlots, iteracoesHash, seed);

        ResultadoOtimizacao seq = executar(pSeq);
        ResultadoOtimizacao par = executar(pPar);

        double speedup = seq.tempoTotalMs() / Math.max(par.tempoTotalMs(), 0.001);
        double eficiencia = (speedup / par.threadsUtilizadas()) * 100.0;
        boolean iguais = Objects.equals(seq.checksumGlobal(), par.checksumGlobal());

        return new ComparacaoOtimizacao(seq, par, arredondar(speedup), arredondar(eficiencia), iguais);
    }

    public ResultadoOtimizacao executar(ParametrosOtimizacao params) {
        long inicioGeral = System.nanoTime();

        // Geração determinística do cenário de entrada (fora do loop paralelo, somente leitura)
        SlotCandidato[] slots = gerarSlots(params.totalSlots(), params.seed());
        AlunoPerfil[] alunos = gerarAlunos(params.totalAlunos(), params.seed());
        ResultadoAluno[] resultados = new ResultadoAluno[alunos.length];

        long inicioFaseParalela = System.nanoTime();
        if (params.threads() == 1) {
            processarFaixa(alunos, slots, resultados, 0, alunos.length, params.iteracoesHash(), params.seed());
        } else {
            executarEmParalelo(alunos, slots, resultados, params.threads(), params.iteracoesHash(), params.seed());
        }
        long fimFaseParalela = System.nanoTime();

        // Fase 2 (Redução serial — fração serial da Lei de Amdahl):
        // consolida score médio, demanda por disciplina e checksum criptográfico global em ordem canônica.
        long inicioFaseSerial = System.nanoTime();
        long[] demandaPorDisciplina = new long[DISCIPLINAS.size()];
        double somaScores = 0.0;
        MessageDigest globalDigest = criarSha256();

        for (ResultadoAluno r : resultados) {
            somaScores += r.scoreTotalTop3();
            demandaPorDisciplina[r.top1DisciplinaIdx()]++;
            globalDigest.update(r.voucherDigest());
        }

        String checksumGlobal = HexFormat.of().formatHex(globalDigest.digest());
        double scoreMedio = somaScores / Math.max(1, resultados.length);

        List<DisciplinaDemanda> topDisciplinas = new ArrayList<>(DISCIPLINAS.size());
        for (int i = 0; i < DISCIPLINAS.size(); i++) {
            double pct = (demandaPorDisciplina[i] * 100.0) / Math.max(1, resultados.length);
            topDisciplinas.add(new DisciplinaDemanda(DISCIPLINAS.get(i), demandaPorDisciplina[i], arredondar(pct)));
        }
        topDisciplinas.sort(Comparator.comparingLong(DisciplinaDemanda::alocacoesTop1).reversed());
        long fimGeral = System.nanoTime();

        double tempoTotalMs = (fimGeral - inicioGeral) / 1_000_000.0;
        double tempoFaseParalelaMs = (fimFaseParalela - inicioFaseParalela) / 1_000_000.0;
        double tempoFaseSerialMs = (fimGeral - inicioFaseSerial) / 1_000_000.0;
        double throughput = params.totalAlunos() / Math.max(tempoTotalMs / 1000.0, 0.0001);

        return new ResultadoOtimizacao(
                params.modo(),
                params.threads(),
                Runtime.getRuntime().availableProcessors(),
                params.totalAlunos(),
                params.totalSlots(),
                params.iteracoesHash(),
                params.seed(),
                arredondar(tempoTotalMs),
                arredondar(tempoFaseParalelaMs),
                arredondar(tempoFaseSerialMs),
                arredondar(throughput),
                arredondar(scoreMedio),
                checksumGlobal,
                topDisciplinas
        );
    }

    private void executarEmParalelo(
            AlunoPerfil[] alunos,
            SlotCandidato[] slots,
            ResultadoAluno[] resultados,
            int numThreads,
            int iteracoesHash,
            long seed) {
        int threadsEfetivas = Math.min(numThreads, alunos.length);
        int chunkSize = (alunos.length + threadsEfetivas - 1) / threadsEfetivas;

        try (ExecutorService pool = Executors.newFixedThreadPool(threadsEfetivas)) {
            List<Future<?>> futures = new ArrayList<>(threadsEfetivas);
            for (int t = 0; t < threadsEfetivas; t++) {
                final int inicio = t * chunkSize;
                final int fim = Math.min(inicio + chunkSize, alunos.length);
                if (inicio >= fim) {
                    break;
                }
                futures.add(pool.submit(() ->
                        processarFaixa(alunos, slots, resultados, inicio, fim, iteracoesHash, seed)));
            }
            for (Future<?> f : futures) {
                f.get();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Execução paralela interrompida", e);
        } catch (ExecutionException e) {
            throw new IllegalStateException("Erro durante execução paralela", e.getCause());
        }
    }

    private void processarFaixa(
            AlunoPerfil[] alunos,
            SlotCandidato[] slots,
            ResultadoAluno[] resultados,
            int inicio,
            int fim,
            int iteracoesHash,
            long seed) {
        MessageDigest sha256 = criarSha256();
        ByteBuffer buffer = ByteBuffer.allocate(40);

        for (int idx = inicio; idx < fim; idx++) {
            AlunoPerfil aluno = alunos[idx];
            resultados[idx] = otimizarEAssinarAluno(aluno, slots, iteracoesHash, seed, sha256, buffer);
        }
    }

    private ResultadoAluno otimizarEAssinarAluno(
            AlunoPerfil aluno,
            SlotCandidato[] slots,
            int iteracoesHash,
            long seed,
            MessageDigest sha256,
            ByteBuffer buffer) {

        int top1Id = -1;
        int top1Disc = 0;
        long top1Mask = 0L;
        double top1Score = -1.0;

        int top2Id = -1;
        long top2Mask = 0L;
        double top2Score = -1.0;

        int top3Id = -1;
        double top3Score = -1.0;

        for (SlotCandidato slot : slots) {
            double score = calcularAfinidade(aluno, slot);

            if (score > top1Score) {
                top3Id = top2Id;
                top3Score = top2Score;
                top2Id = top1Id;
                top2Mask = top1Mask;
                top2Score = top1Score;

                top1Id = slot.slotId();
                top1Disc = slot.disciplinaIdx();
                top1Mask = slot.horarioBitmask();
                top1Score = score;
            } else if ((slot.horarioBitmask() & top1Mask) == 0L && score > top2Score) {
                top3Id = top2Id;
                top3Score = top2Score;
                top2Id = slot.slotId();
                top2Mask = slot.horarioBitmask();
                top2Score = score;
            } else if ((slot.horarioBitmask() & (top1Mask | top2Mask)) == 0L && score > top3Score) {
                top3Id = slot.slotId();
                top3Score = score;
            }
        }

        double somaTop3 = Math.max(0.0, top1Score) + Math.max(0.0, top2Score) + Math.max(0.0, top3Score);
        long scoreQuantizado = Math.round(somaTop3 * 10_000.0);

        // Cadeia criptográfica SHA-256 determinística do comprovante de alocação do aluno
        buffer.clear();
        buffer.putLong(seed);
        buffer.putInt(aluno.alunoId());
        buffer.putInt(top1Id);
        buffer.putInt(top2Id);
        buffer.putInt(top3Id);
        buffer.putLong(scoreQuantizado);
        buffer.putLong(top1Mask ^ top2Mask);

        sha256.reset();
        byte[] digest = sha256.digest(buffer.array());
        for (int it = 1; it < iteracoesHash; it++) {
            sha256.reset();
            digest = sha256.digest(digest);
        }

        return new ResultadoAluno(aluno.alunoId(), top1Id, top1Disc, somaTop3, digest);
    }

    private static double calcularAfinidade(AlunoPerfil aluno, SlotCandidato slot) {
        double pesoDisciplina;
        if (slot.disciplinaIdx() == aluno.disciplinaPrioritaria()) {
            pesoDisciplina = 50.0;
        } else if (slot.disciplinaIdx() == aluno.disciplinaSecundaria()) {
            pesoDisciplina = 28.0;
        } else {
            pesoDisciplina = 6.0;
        }

        int intersecoesHorario = Long.bitCount(aluno.disponibilidadeMask() & slot.horarioBitmask());
        double bonusHorario = intersecoesHorario > 0 ? 18.0 + (intersecoesHorario * 2.5) : -15.0;

        double diffNivel = Math.abs(aluno.nivelAtual() - slot.dificuldade());
        double afinidadeNivel = Math.max(0.0, 12.0 - diffNivel * 3.0);

        double qualidadeMonitor = slot.avaliacaoMonitor() * aluno.pesoNota();
        double penalidadeLotacao = slot.fatorLotacao() * 8.0;

        return pesoDisciplina + bonusHorario + afinidadeNivel + qualidadeMonitor - penalidadeLotacao;
    }

    private static SlotCandidato[] gerarSlots(int totalSlots, long seed) {
        SplittableRandom rng = new SplittableRandom(seed ^ 0x9E3779B97F4A7C15L);
        SlotCandidato[] slots = new SlotCandidato[totalSlots];
        int numDisciplinas = DISCIPLINAS.size();
        for (int i = 0; i < totalSlots; i++) {
            int discIdx = i % numDisciplinas;
            int monitorId = (i % 40) + 1;
            int janelaInicio = rng.nextInt(56);
            long mask = 0b11L << janelaInicio;
            double avaliacao = 3.8 + rng.nextDouble() * 1.2;
            double dificuldade = 1.0 + rng.nextDouble() * 4.0;
            double lotacao = rng.nextDouble();
            slots[i] = new SlotCandidato(i + 1, discIdx, monitorId, mask, avaliacao, dificuldade, lotacao);
        }
        return slots;
    }

    private static AlunoPerfil[] gerarAlunos(int totalAlunos, long seed) {
        SplittableRandom rng = new SplittableRandom(seed ^ 0xBF58476D1CE4E5B9L);
        AlunoPerfil[] alunos = new AlunoPerfil[totalAlunos];
        int numDisciplinas = DISCIPLINAS.size();
        for (int i = 0; i < totalAlunos; i++) {
            int disc1 = rng.nextInt(numDisciplinas);
            int disc2 = (disc1 + 1 + rng.nextInt(numDisciplinas - 1)) % numDisciplinas;
            long mask = 0L;
            for (int k = 0; k < 6; k++) {
                mask |= (0b11L << rng.nextInt(56));
            }
            double nivel = 1.0 + rng.nextDouble() * 4.0;
            double pesoNota = 1.5 + rng.nextDouble() * 2.0;
            alunos[i] = new AlunoPerfil(i + 1, disc1, disc2, mask, nivel, pesoNota);
        }
        return alunos;
    }

    private static MessageDigest criarSha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("Algoritmo SHA-256 indisponível", e);
        }
    }

    private static double arredondar(double valor) {
        return Math.round(valor * 100.0) / 100.0;
    }
}
