import json
import os
import subprocess
import sys
import time
from collections import Counter
from datetime import datetime
import requests

BASE = "http://127.0.0.1:8080"
ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PIDS_FILE = os.path.join(ROOT_DIR, ".local-runtime", "pids.json")
LOG_PATH = os.path.join(ROOT_DIR, "docs", "logs", "teste_tolerancia_falhas.log")


def load_state():
    with open(PIDS_FILE, "r", encoding="utf-8-sig") as f:
        return json.load(f)


def save_state(state):
    with open(PIDS_FILE, "w", encoding="utf-8") as f:
        json.dump(state, f, indent=2, ensure_ascii=False)


def find_service(state, name):
    for s in state["services"]:
        if s["name"] == name:
            return s
    raise KeyError(f"Serviço {name} não encontrado em pids.json")


def kill_pid(pid):
    subprocess.run(["taskkill", "/F", "/PID", str(pid)], check=False, stdout=subprocess.PIPE, stderr=subprocess.PIPE)


def start_service(svc):
    jar_path = os.path.join(ROOT_DIR, svc["jar"])
    cmd = ["java"] + svc["jvmProps"] + ["-jar", jar_path]
    out_f = open(svc["outLog"], "a", encoding="utf-8")
    err_f = open(svc["errLog"], "a", encoding="utf-8")
    proc = subprocess.Popen(
        cmd,
        cwd=ROOT_DIR,
        stdout=out_f,
        stderr=err_f,
        creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0,
    )
    svc["pid"] = proc.pid
    health_url = f"http://127.0.0.1:{svc['port']}/actuator/health"
    deadline = time.time() + 60
    while time.time() < deadline:
        try:
            r = requests.get(health_url, timeout=2)
            if r.status_code == 200 and r.json().get("status") == "UP":
                return proc.pid
        except Exception:
            pass
        time.sleep(0.4)
    raise RuntimeError(f"Serviço {svc['name']} não voltou a ficar UP dentro de 60s")


def tail_lines(path, n=12):
    if not os.path.exists(path):
        return []
    with open(path, "r", encoding="utf-8", errors="replace") as f:
        return [line.rstrip("\r\n") for line in f.readlines()[-n:]]


def main():
    os.makedirs(os.path.dirname(LOG_PATH), exist_ok=True)
    linhas = []

    def log(msg):
        ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
        linha = f"[{ts}] {msg}"
        print(linha)
        linhas.append(linha)

    state = load_state()

    log("==========================================================================")
    log("TESTE DE TOLERÂNCIA A FALHAS AO VIVO - SISTEMA DISTRIBUÍDO DE MONITORIAS")
    log("==========================================================================")

    # ------------------------------------------------------------------
    # CENÁRIO 1: Queda abrupta de réplica (agendamento-1) + Failover Gateway
    # ------------------------------------------------------------------
    log("\n--- CENÁRIO 1: Queda abrupta de agendamento-1 durante carga de agendamentos ---")
    m = requests.post(
        f"{BASE}/api/monitores",
        json={"nome": "Monitor Failover", "disciplina": "Redes de Computadores", "avaliacaoMedia": 4.9},
        timeout=5,
    )
    assert m.status_code == 201
    monitor_id = m.json()["id"]

    slots_resp = requests.post(f"{BASE}/api/monitores/{monitor_id}/slots/lote", json={"quantidade": 30}, timeout=10)
    assert slots_resp.status_code == 201
    slot_ids = [s["id"] for s in slots_resp.json()]

    svc_ag1 = find_service(state, "agendamento-1")
    replicas_usadas = Counter()
    failovers_observados = 0

    for idx, slot_id in enumerate(slot_ids, start=1):
        if idx == 9:
            log(f"[FALHA INJETADA] Derrubando agendamento-1 abruptamente (PID={svc_ag1['pid']})!")
            kill_pid(svc_ag1["pid"])
            time.sleep(0.3)

        resp = requests.post(f"{BASE}/api/slots/{slot_id}/agendar", json={"alunoId": 20000 + idx}, timeout=10)
        assert resp.status_code == 201, f"Falha inesperada no slot {slot_id}: {resp.status_code} {resp.text}"
        served_by = resp.headers.get("X-Served-By", "?")
        failover_hdr = resp.headers.get("X-Gateway-Failover", "false")
        replicas_usadas[served_by] += 1
        if failover_hdr == "true":
            failovers_observados += 1
        if idx in (1, 2, 8, 9, 10, 15, 30):
            log(f"Req #{idx:02d} -> HTTP {resp.status_code} | X-Served-By={served_by} | X-Gateway-Failover={failover_hdr}")

    status_meio = requests.get(f"{BASE}/gateway/status", timeout=5).json()
    log(f"Estado do cluster com agendamento-1 derrubado: {json.dumps(status_meio['agendamentoReplicas'])}")
    assert any(r["status"] == "DOWN" for r in status_meio["agendamentoReplicas"])

    log("Recuperando agendamento-1...")
    novo_pid_ag1 = start_service(svc_ag1)
    save_state(state)
    time.sleep(2.0)  # aguarda healthcheck ativo do gateway marcar UP
    status_pos = requests.get(f"{BASE}/gateway/status", timeout=5).json()
    log(f"agendamento-1 recuperado (novo PID={novo_pid_ag1}). Cluster após recuperação: {json.dumps(status_pos['agendamentoReplicas'])}")
    assert all(r["status"] == "UP" for r in status_pos["agendamentoReplicas"])
    log(f"✅ CENÁRIO 1 OK: 30/30 agendamentos atendidos sem erro! Distribuição={dict(replicas_usadas)}, failovers={failovers_observados}")

    # ------------------------------------------------------------------
    # CENÁRIO 2: Queda do consumidor notificacao-service + Fila Durável AMQP
    # ------------------------------------------------------------------
    log("\n--- CENÁRIO 2: Queda de notificacao-service + fila durável sem perda de mensagens ---")
    cont_antes = requests.get(f"{BASE}/api/notificacoes/contagem", timeout=5).json()["enviadas"]
    svc_notif = find_service(state, "notificacao-service")
    log(f"Notificações enviadas antes da queda: {cont_antes}")
    log(f"[FALHA INJETADA] Derrubando notificacao-service (PID={svc_notif['pid']})!")
    kill_pid(svc_notif["pid"])
    time.sleep(0.8)

    slots2 = requests.post(f"{BASE}/api/monitores/{monitor_id}/slots/lote", json={"quantidade": 15}, timeout=10).json()
    for i, s in enumerate(slots2, start=1):
        r = requests.post(f"{BASE}/api/slots/{s['id']}/agendar", json={"alunoId": 30000 + i}, timeout=10)
        assert r.status_code == 201
    log("15 agendamentos concluídos (HTTP 201) mesmo com notificacao-service FORA DO AR (desacoplamento comprovado).")

    time.sleep(1.5)  # garante que outbox relay já enviou tudo ao broker durável
    outbox_pend = requests.get(f"{BASE}/api/agendamentos/outbox/pendentes", timeout=5).json()["pendentes"]
    log(f"Eventos pendentes no Outbox após envio ao broker durável: {outbox_pend}")

    log("Religando notificacao-service...")
    novo_pid_notif = start_service(svc_notif)
    save_state(state)
    log(f"notificacao-service religado (novo PID={novo_pid_notif}). Aguardando drenagem da fila durável...")

    deadline = time.time() + 20
    cont_depois = cont_antes
    while time.time() < deadline:
        cont_depois = requests.get(f"{BASE}/api/notificacoes/contagem", timeout=5).json()["enviadas"]
        if cont_depois >= cont_antes + 15:
            break
        time.sleep(0.5)

    log(f"Notificações enviadas após recuperação: {cont_depois} (esperado >= {cont_antes + 15})")
    assert cont_depois == cont_antes + 15, f"Esperado {cont_antes + 15}, obtido {cont_depois}"
    log("✅ CENÁRIO 2 OK: Todas as 15 mensagens persistidas na fila durável foram entregues sem perda nem duplicação!")

    # ------------------------------------------------------------------
    # CENÁRIO 3: Falha Permanente + Retry Exponencial + DLQ + Reprocessamento
    # ------------------------------------------------------------------
    log("\n--- CENÁRIO 3: Retry exponencial (3x) -> DLQ -> Reprocessamento manual ---")
    requests.post(f"{BASE}/api/notificacoes/simulacao?modo=PERMANENTE&atrasoMs=0", timeout=5)
    dlq_antes = len(requests.get(f"{BASE}/api/notificacoes/dlq", timeout=5).json())
    cont_pre_dlq = requests.get(f"{BASE}/api/notificacoes/contagem", timeout=5).json()["enviadas"]

    slot_dlq = requests.post(f"{BASE}/api/monitores/{monitor_id}/slots/lote", json={"quantidade": 1}, timeout=5).json()[0]["id"]
    ag_dlq = requests.post(f"{BASE}/api/slots/{slot_dlq}/agendar", json={"alunoId": 999999}, timeout=5)
    assert ag_dlq.status_code == 201
    ag_dlq_id = ag_dlq.json()["id"]
    log(f"Agendamento {ag_dlq_id} criado com modo=PERMANENTE ativo no consumidor; aguardando 3 retries (200ms+500ms+1000ms)...")

    deadline = time.time() + 12
    dlq_list = []
    while time.time() < deadline:
        dlq_list = requests.get(f"{BASE}/api/notificacoes/dlq", timeout=5).json()
        if len(dlq_list) > dlq_antes:
            break
        time.sleep(0.4)

    assert len(dlq_list) > dlq_antes, "Evento deveria ter chegado à DLQ"
    ultimo_dlq = dlq_list[0]
    log(f"Evento capturado na DLQ: id={ultimo_dlq['id']}, eventId={ultimo_dlq['eventId']}, tentativas={ultimo_dlq['tentativas']}, motivo={ultimo_dlq['motivoErro']}")

    # Desliga falha simulada e reprocessa DLQ
    requests.post(f"{BASE}/api/notificacoes/simulacao?modo=OFF&atrasoMs=0", timeout=5)
    reproc = requests.post(f"{BASE}/api/notificacoes/dlq/reprocessar", timeout=5).json()
    log(f"Reprocessamento da DLQ acionado: {reproc}")

    deadline = time.time() + 10
    cont_pos_dlq = cont_pre_dlq
    while time.time() < deadline:
        cont_pos_dlq = requests.get(f"{BASE}/api/notificacoes/contagem", timeout=5).json()["enviadas"]
        if cont_pos_dlq >= cont_pre_dlq + 1:
            break
        time.sleep(0.4)

    assert cont_pos_dlq == cont_pre_dlq + 1, f"Esperada entrega após reprocessamento da DLQ ({cont_pre_dlq + 1}), obtido {cont_pos_dlq}"
    log("✅ CENÁRIO 3 OK: Retry exponencial + DLQ + Reprocessamento sem perda de evento!")

    # Anexar trechos reais dos logs dos serviços Java
    log("\n--- Trechos reais dos logs dos serviços (api-gateway & notificacao-service) ---")
    gw_log = os.path.join(ROOT_DIR, ".local-runtime", "logs", "api-gateway.out.log")
    notif_log = os.path.join(ROOT_DIR, ".local-runtime", "logs", "notificacao-service.out.log")

    log("[api-gateway.out.log - últimos eventos de failover/health]")
    for line in [l for l in tail_lines(gw_log, 120) if ("FAILOVER" in l or "HEALTH" in l)][-10:]:
        log("  " + line)

    log("[notificacao-service.out.log - últimos eventos de retry/DLQ/ACK]")
    for line in [l for l in tail_lines(notif_log, 120) if any(k in l for k in ("RETRY", "DLQ", "ACK", "SIMULACAO"))][-15:]:
        log("  " + line)

    with open(LOG_PATH, "w", encoding="utf-8") as f:
        f.write("\n".join(linhas) + "\n")
    print(f"\nLog salvo em: {LOG_PATH}")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"❌ ERRO NO TESTE DE TOLERÂNCIA A FALHAS: {exc}", file=sys.stderr)
        sys.exit(1)
