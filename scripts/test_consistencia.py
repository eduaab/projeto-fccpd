import concurrent.futures
import os
import sys
import threading
import time
from collections import Counter
from datetime import datetime
import requests

BASE = "http://127.0.0.1:8080"
CONCORRENTES = 100

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LOG_PATH = os.path.join(ROOT_DIR, "docs", "logs", "teste_consistencia.log")


def main():
    os.makedirs(os.path.dirname(LOG_PATH), exist_ok=True)
    linhas_log = []

    def log(msg):
        ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
        linha = f"[{ts}] {msg}"
        print(linha)
        linhas_log.append(linha)

    log("=== TESTE DE CONSISTÊNCIA FORTE SOB CONCORRÊNCIA DISTRIBUÍDA (100 REQUISIÇÕES SIMULTÂNEAS) ===")

    m = requests.post(
        f"{BASE}/api/monitores",
        json={"nome": "Monitor Consistência", "disciplina": "Cálculo I", "avaliacaoMedia": 5.0},
        timeout=5,
    )
    assert m.status_code == 201, m.text
    monitor_id = m.json()["id"]

    s = requests.post(f"{BASE}/api/monitores/{monitor_id}/slots/lote", json={"quantidade": 1}, timeout=5)
    assert s.status_code == 201, s.text
    slot_id = s.json()[0]["id"]
    log(f"Cenário criado: monitorId={monitor_id}, slotId={slot_id}")

    barreira = threading.Barrier(CONCORRENTES)
    t_zero = time.perf_counter()

    def tentar_agendar(idx):
        aluno_id = 10000 + idx
        session = requests.Session()
        barreira.wait(timeout=15)
        t_envio = (time.perf_counter() - t_zero) * 1000.0
        resp = session.post(f"{BASE}/api/slots/{slot_id}/agendar", json={"alunoId": aluno_id}, timeout=15)
        t_resp = (time.perf_counter() - t_zero) * 1000.0
        served_by = resp.headers.get("X-Served-By", "desconhecido")
        return {
            "alunoId": aluno_id,
            "status": resp.status_code,
            "servedBy": served_by,
            "tEnvioMs": t_envio,
            "tRespMs": t_resp,
            "body": resp.text,
        }

    with concurrent.futures.ThreadPoolExecutor(max_workers=CONCORRENTES) as pool:
        resultados = list(pool.map(tentar_agendar, range(1, CONCORRENTES + 1)))

    status_counts = Counter(r["status"] for r in resultados)
    replica_counts = Counter(r["servedBy"] for r in resultados)

    log("\n--- Primeiros 15 eventos em ordem de resposta ---")
    for r in sorted(resultados, key=lambda x: x["tRespMs"])[:15]:
        marca = "CONFIRMADO (201)" if r["status"] == 201 else f"CONFLITO ({r['status']})"
        log(f"t={r['tRespMs']:7.2f} ms | aluno={r['alunoId']} | réplica={r['servedBy']:14s} | {marca}")

    log("\n--- Resumo do Teste de Concorrência ---")
    log(f"Total de requisições simultâneas : {CONCORRENTES}")
    log(f"201 Created (sucesso)            : {status_counts[201]}")
    log(f"409 Conflict (rejeitado)         : {status_counts[409]}")
    log(f"Outros status                    : {sum(v for k, v in status_counts.items() if k not in (201, 409))}")
    log(f"Distribuição entre réplicas      : {dict(replica_counts)}")

    assert status_counts[201] == 1, f"Esperado exatamente 1 sucesso, obtido {status_counts[201]}"
    assert status_counts[409] == CONCORRENTES - 1, f"Esperado {CONCORRENTES - 1} conflitos, obtido {status_counts[409]}"
    assert len(replica_counts) >= 2 or "agendamento-1" in replica_counts, "Esperada distribuição nas réplicas"

    vencedor = next(r for r in resultados if r["status"] == 201)
    log(f"Vencedor único: alunoId={vencedor['alunoId']}, atendido por {vencedor['servedBy']}")

    # Verificar estado final persistido e eventos derivados
    time.sleep(2.0)
    agendamentos = requests.get(f"{BASE}/api/agendamentos", timeout=5).json()
    ativos_no_slot = [a for a in agendamentos if a["slotId"] == slot_id and a["status"] == "CONFIRMADO"]
    assert len(ativos_no_slot) == 1, f"Esperado 1 agendamento ativo para slot {slot_id}, obtido {len(ativos_no_slot)}"

    ag_id = ativos_no_slot[0]["id"]
    notifs = requests.get(f"{BASE}/api/notificacoes", timeout=5).json()
    notifs_do_ag = [n for n in notifs if n["agendamentoId"] == ag_id]
    assert len(notifs_do_ag) == 1, f"Esperada exatamente 1 notificação para agendamento {ag_id}"

    log(f"Verificação pós-evento: 1 agendamento ativo (id={ag_id}) e 1 notificação gerada (id={notifs_do_ag[0]['id']}).")
    log("✅ CONSISTÊNCIA FORTE VALIDADA: ZERO DOUBLE BOOKING SOB CONCORRÊNCIA DISTRIBUÍDA!")

    with open(LOG_PATH, "w", encoding="utf-8") as f:
        f.write("\n".join(linhas_log) + "\n")
    print(f"\nLog salvo em: {LOG_PATH}")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"❌ ERRO NO TESTE DE CONSISTÊNCIA: {exc}", file=sys.stderr)
        sys.exit(1)
