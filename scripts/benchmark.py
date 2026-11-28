import concurrent.futures
import json
import math
import os
import statistics
import sys
import threading
import time
from datetime import datetime
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import requests

BASE_GW = "http://127.0.0.1:8080"
BASE_REP1 = "http://127.0.0.1:8081"
ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RESULTS_JSON = os.path.join(ROOT_DIR, "docs", "benchmark_results.json")
CHART_PAR = os.path.join(ROOT_DIR, "docs", "charts", "benchmark_paralelismo.png")
CHART_HTTP = os.path.join(ROOT_DIR, "docs", "charts", "benchmark_http_carga.png")


def percentile(sorted_vals, pct):
    if not sorted_vals:
        return 0.0
    k = (len(sorted_vals) - 1) * (pct / 100.0)
    f = math.floor(k)
    c = math.ceil(k)
    if f == c:
        return sorted_vals[int(k)]
    return sorted_vals[f] * (c - k) + sorted_vals[c] * (k - f)


def rodar_experimento_paralelismo():
    print("\n=== EXPERIMENTO 1: Escalabilidade do Paralelismo (OtimizacaoGradeEngine) ===")
    total_alunos = 8000
    total_slots = 400
    iteracoes_hash = 800
    seed = 42
    repeticoes = 5
    thread_counts = [1, 2, 4, 6, 8, 12, 16]

    # Warmup JIT C2
    print("Executando warmup da JVM (6 threads e 1 thread)...")
    for t in (6, 1):
        requests.post(
            f"{BASE_GW}/api/analytics/otimizacao/executar",
            json={
                "modo": "SEQUENCIAL" if t == 1 else "PARALELO",
                "threads": t,
                "totalAlunos": total_alunos,
                "totalSlots": total_slots,
                "iteracoesHash": iteracoes_hash,
                "seed": seed,
            },
            timeout=60,
        ).raise_for_status()

    resultados = []
    checksum_referencia = None
    tempo_seq_media = None

    for threads in thread_counts:
        tempos = []
        fases_par = []
        fases_ser = []
        throughputs = []
        modo = "SEQUENCIAL" if threads == 1 else "PARALELO"

        for rep in range(1, repeticoes + 1):
            r = requests.post(
                f"{BASE_GW}/api/analytics/otimizacao/executar",
                json={
                    "modo": modo,
                    "threads": threads,
                    "totalAlunos": total_alunos,
                    "totalSlots": total_slots,
                    "iteracoesHash": iteracoes_hash,
                    "seed": seed,
                },
                timeout=60,
            )
            r.raise_for_status()
            d = r.json()
            if checksum_referencia is None:
                checksum_referencia = d["checksumGlobal"]
            assert d["checksumGlobal"] == checksum_referencia, "Divergência de checksum entre execuções!"
            tempos.append(d["tempoTotalMs"])
            fases_par.append(d["tempoFaseParalelaMs"])
            fases_ser.append(d["tempoFaseSerialMs"])
            throughputs.append(d["throughputAlunosPorSeg"])

        media_ms = statistics.mean(tempos)
        mediana_ms = statistics.median(tempos)
        desvio_ms = statistics.stdev(tempos) if len(tempos) > 1 else 0.0
        if threads == 1:
            tempo_seq_media = media_ms

        speedup = tempo_seq_media / media_ms
        eficiencia = (speedup / threads) * 100.0
        item = {
            "threads": threads,
            "modo": modo,
            "repeticoes": repeticoes,
            "temposMs": tempos,
            "mediaMs": round(media_ms, 2),
            "medianaMs": round(mediana_ms, 2),
            "desvioPadraoMs": round(desvio_ms, 2),
            "minMs": round(min(tempos), 2),
            "maxMs": round(max(tempos), 2),
            "faseParalelaMediaMs": round(statistics.mean(fases_par), 2),
            "faseSerialMediaMs": round(statistics.mean(fases_ser), 2),
            "throughputMedioAlunosSeg": round(statistics.mean(throughputs), 2),
            "speedup": round(speedup, 2),
            "eficienciaPercentual": round(eficiencia, 2),
            "checksumGlobal": checksum_referencia,
        }
        resultados.append(item)
        print(
            f"Threads={threads:2d} | Média={item['mediaMs']:7.2f} ms (±{item['desvioPadraoMs']:5.2f}) | "
            f"Speedup={item['speedup']:4.2f}x | Eficiência={item['eficienciaPercentual']:6.2f}% | "
            f"Throughput={item['throughputMedioAlunosSeg']:8.1f} alunos/s"
        )

    return {
        "parametros": {
            "totalAlunos": total_alunos,
            "totalSlots": total_slots,
            "iteracoesHash": iteracoes_hash,
            "seed": seed,
            "repeticoes": repeticoes,
        },
        "checksumGlobalVerificado": checksum_referencia,
        "series": resultados,
    }


def criar_lote_slots(monitor_id, total):
    slots = []
    restante = total
    while restante > 0:
        lote = min(500, restante)
        r = requests.post(f"{BASE_GW}/api/monitores/{monitor_id}/slots/lote", json={"quantidade": lote}, timeout=15)
        r.raise_for_status()
        slots.extend([s["id"] for s in r.json()])
        restante -= lote
    return slots


def medir_carga_distinct_slots(base_url, monitor_id, concorrencia, reqs_por_rodada=100, repeticoes=3):
    throughputs = []
    p50s, p95s, p99s = [], [], []

    # Warmup leve
    warm_slots = criar_lote_slots(monitor_id, 20)
    for sid in warm_slots:
        requests.post(f"{base_url}/slots/{sid}/agendar", json={"alunoId": 80000 + sid}, timeout=10)

    for rep in range(repeticoes):
        slot_ids = criar_lote_slots(monitor_id, reqs_por_rodada)
        latencias = []
        lock = threading.Lock()
        t0 = time.perf_counter()

        def worker(sid):
            with requests.Session() as s:
                inicio = time.perf_counter()
                resp = s.post(f"{base_url}/slots/{sid}/agendar", json={"alunoId": 90000 + sid}, timeout=30)
                elapsed = (time.perf_counter() - inicio) * 1000.0
                assert resp.status_code == 201, f"Erro inesperado {resp.status_code}: {resp.text}"
                with lock:
                    latencias.append(elapsed)

        with concurrent.futures.ThreadPoolExecutor(max_workers=concorrencia) as pool:
            list(pool.map(worker, slot_ids))

        duracao_s = time.perf_counter() - t0
        latencias.sort()
        throughputs.append(reqs_por_rodada / duracao_s)
        p50s.append(percentile(latencias, 50))
        p95s.append(percentile(latencias, 95))
        p99s.append(percentile(latencias, 99))

    return {
        "concorrencia": concorrencia,
        "reqsPorRodada": reqs_por_rodada,
        "repeticoes": repeticoes,
        "throughputMedioReqSeg": round(statistics.mean(throughputs), 2),
        "p50Ms": round(statistics.mean(p50s), 2),
        "p95Ms": round(statistics.mean(p95s), 2),
        "p99Ms": round(statistics.mean(p99s), 2),
    }


def medir_hot_slot_contention(monitor_id, concorrencia=100, repeticoes=3):
    throughputs, p50s, p95s, p99s = [], [], [], []
    for _ in range(repeticoes):
        slot_id = criar_lote_slots(monitor_id, 1)[0]
        barreira = threading.Barrier(concorrencia)
        latencias = []
        statuses = []
        lock = threading.Lock()
        t0 = time.perf_counter()

        def worker(i):
            with requests.Session() as s:
                barreira.wait(timeout=15)
                ini = time.perf_counter()
                r = s.post(f"{BASE_GW}/api/slots/{slot_id}/agendar", json={"alunoId": 50000 + i}, timeout=30)
                el = (time.perf_counter() - ini) * 1000.0
                with lock:
                    latencias.append(el)
                    statuses.append(r.status_code)

        with concurrent.futures.ThreadPoolExecutor(max_workers=concorrencia) as pool:
            list(pool.map(worker, range(concorrencia)))

        dur_s = time.perf_counter() - t0
        assert statuses.count(201) == 1 and statuses.count(409) == concorrencia - 1
        latencias.sort()
        throughputs.append(concorrencia / dur_s)
        p50s.append(percentile(latencias, 50))
        p95s.append(percentile(latencias, 95))
        p99s.append(percentile(latencias, 99))

    return {
        "concorrencia": concorrencia,
        "repeticoes": repeticoes,
        "throughputMedioReqSeg": round(statistics.mean(throughputs), 2),
        "p50Ms": round(statistics.mean(p50s), 2),
        "p95Ms": round(statistics.mean(p95s), 2),
        "p99Ms": round(statistics.mean(p99s), 2),
    }


def rodar_experimento_http():
    print("\n=== EXPERIMENTO 2: Carga HTTP Distribuída (1 vs 2 Réplicas + Contenção Hot-Slot) ===")
    m = requests.post(
        f"{BASE_GW}/api/monitores",
        json={"nome": "Monitor Benchmark", "disciplina": "Banco de Dados", "avaliacaoMedia": 4.95},
        timeout=5,
    )
    m.raise_for_status()
    monitor_id = m.json()["id"]

    niveis = [10, 25, 50, 100]
    uma_replica = []
    duas_replicas_gw = []

    for c in niveis:
        r1 = medir_carga_distinct_slots(BASE_REP1, monitor_id, c, reqs_por_rodada=100, repeticoes=3)
        uma_replica.append(r1)
        r2 = medir_carga_distinct_slots(f"{BASE_GW}/api", monitor_id, c, reqs_por_rodada=100, repeticoes=3)
        duas_replicas_gw.append(r2)
        print(
            f"Concorrência={c:3d} | 1 Réplica: {r1['throughputMedioReqSeg']:6.1f} req/s (p95={r1['p95Ms']:6.1f} ms) | "
            f"Gateway 2 Réplicas: {r2['throughputMedioReqSeg']:6.1f} req/s (p95={r2['p95Ms']:6.1f} ms)"
        )

    hot_slot = medir_hot_slot_contention(monitor_id, concorrencia=100, repeticoes=3)
    print(
        f"Hot-Slot Contention (100 threads no mesmo slot): {hot_slot['throughputMedioReqSeg']:.1f} req/s | "
        f"p50={hot_slot['p50Ms']} ms | p95={hot_slot['p95Ms']} ms | p99={hot_slot['p99Ms']} ms"
    )

    return {
        "umaReplicaDireta": uma_replica,
        "duasReplicasViaGateway": duas_replicas_gw,
        "hotSlotContention100": hot_slot,
    }


def gerar_graficos(par_data, http_data):
    os.makedirs(os.path.dirname(CHART_PAR), exist_ok=True)
    series = par_data["series"]
    threads = [s["threads"] for s in series]
    tempos = [s["mediaMs"] for s in series]
    stds = [s["desvioPadraoMs"] for s in series]
    speedups = [s["speedup"] for s in series]
    efics = [s["eficienciaPercentual"] for s in series]

    p = par_data["parametros"]
    fig, axes = plt.subplots(1, 3, figsize=(15, 4.6), dpi=160)
    fig.suptitle(
        f"Benchmark de Paralelismo — Otimização de Grade & Vouchers SHA-256 ({p['totalAlunos']:,} alunos × {p['totalSlots']} slots × {p['iteracoesHash']} hash)",
        fontsize=11.5,
        fontweight="bold",
    )

    axes[0].errorbar(threads, tempos, yerr=stds, marker="o", capsize=4, color="#0284c7", linewidth=2)
    axes[0].set_title("Tempo de Execução (ms)")
    axes[0].set_xlabel("Threads")
    axes[0].set_ylabel("Tempo médio (ms)")
    axes[0].set_xticks(threads)
    axes[0].grid(True, linestyle="--", alpha=0.4)

    axes[1].plot(threads, speedups, marker="o", color="#16a34a", linewidth=2, label="Speedup Real")
    axes[1].plot(threads, threads, linestyle="--", color="#94a3b8", label="Speedup Ideal (Linear)")
    axes[1].axvline(x=6, color="#f59e0b", linestyle=":", label="6 Núcleos Físicos (Ryzen 5 2600)")
    axes[1].set_title("Curva de Speedup S(p)")
    axes[1].set_xlabel("Threads")
    axes[1].set_ylabel("Speedup (x)")
    axes[1].set_xticks(threads)
    axes[1].legend(fontsize=8)
    axes[1].grid(True, linestyle="--", alpha=0.4)

    axes[2].bar([str(t) for t in threads], efics, color="#6366f1")
    axes[2].set_title("Eficiência Paralela E(p) = S(p)/p")
    axes[2].set_xlabel("Threads")
    axes[2].set_ylabel("Eficiência (%)")
    axes[2].set_ylim(0, 115)
    axes[2].grid(True, axis="y", linestyle="--", alpha=0.4)

    plt.tight_layout()
    plt.savefig(CHART_PAR)
    plt.close(fig)

    # Gráfico HTTP
    r1 = http_data["umaReplicaDireta"]
    r2 = http_data["duasReplicasViaGateway"]
    concs = [x["concorrencia"] for x in r1]
    t1 = [x["throughputMedioReqSeg"] for x in r1]
    t2 = [x["throughputMedioReqSeg"] for x in r2]
    p95_1 = [x["p95Ms"] for x in r1]
    p95_2 = [x["p95Ms"] for x in r2]

    fig2, axes2 = plt.subplots(1, 2, figsize=(11, 4.5), dpi=160)
    fig2.suptitle("Benchmark HTTP Distribuído — 1 Réplica vs API Gateway (2 Réplicas Round-Robin)", fontsize=12, fontweight="bold")

    axes2[0].plot(concs, t1, marker="o", label="1 Réplica Direta (:8081)", color="#f97316", linewidth=2)
    axes2[0].plot(concs, t2, marker="s", label="Gateway + 2 Réplicas (:8080)", color="#0284c7", linewidth=2)
    axes2[0].set_title("Throughput (req/s)")
    axes2[0].set_xlabel("Clientes Concorrentes")
    axes2[0].set_ylabel("Requisições / segundo")
    axes2[0].set_xticks(concs)
    axes2[0].legend()
    axes2[0].grid(True, linestyle="--", alpha=0.4)

    axes2[1].plot(concs, p95_1, marker="o", label="1 Réplica Direta (:8081)", color="#f97316", linewidth=2)
    axes2[1].plot(concs, p95_2, marker="s", label="Gateway + 2 Réplicas (:8080)", color="#0284c7", linewidth=2)
    axes2[1].set_title("Latência p95 (ms)")
    axes2[1].set_xlabel("Clientes Concorrentes")
    axes2[1].set_ylabel("Latência p95 (ms)")
    axes2[1].set_xticks(concs)
    axes2[1].legend()
    axes2[1].grid(True, linestyle="--", alpha=0.4)

    plt.tight_layout()
    plt.savefig(CHART_HTTP)
    plt.close(fig2)
    print(f"\nGráficos salvos em:\n - {CHART_PAR}\n - {CHART_HTTP}")


def main():
    par_data = rodar_experimento_paralelismo()
    http_data = rodar_experimento_http()

    payload = {
        "executadoEm": datetime.now().isoformat(),
        "ambiente": {
            "cpu": "AMD Ryzen 5 2600 (6 núcleos físicos / 12 threads lógicas)",
            "ramGb": 16,
            "java": "OpenJDK 21.0.8 (Zulu 21)",
            "postgres": "PostgreSQL 18",
            "broker": "AMQP 0-9-1 (Apache Qpid Broker-J 9.2.1 Derby Store)",
        },
        "paralelismo": par_data,
        "httpDistribuido": http_data,
    }

    os.makedirs(os.path.dirname(RESULTS_JSON), exist_ok=True)
    with open(RESULTS_JSON, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2, ensure_ascii=False)
    print(f"Resultados salvos em: {RESULTS_JSON}")

    gerar_graficos(par_data, http_data)
    print("✅ BENCHMARK CONCLUÍDO!")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"❌ ERRO NO BENCHMARK: {exc}", file=sys.stderr)
        sys.exit(1)
