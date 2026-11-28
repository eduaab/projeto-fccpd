import sys
import time
import requests

BASE = "http://127.0.0.1:8080"


def esperar_condicao(fn, timeout=10.0, interval=0.3, desc="condição"):
    deadline = time.time() + timeout
    while time.time() < deadline:
        val = fn()
        if val:
            return val
        time.sleep(interval)
    raise AssertionError(f"Timeout esperando {desc}")


def main():
    print("== 1. Verificando /gateway/status ==")
    st = requests.get(f"{BASE}/gateway/status", timeout=5).json()
    print("Gateway status:", st)
    assert all(r["status"] == "UP" for r in st["agendamentoReplicas"]), "Todas réplicas devem estar UP"
    assert st["notificacaoService"]["status"] == "UP"
    assert st["analyticsService"]["status"] == "UP"

    print("\n== 2. Criando Monitor e Slots ==")
    m = requests.post(
        f"{BASE}/api/monitores",
        json={"nome": "Prof. Marcos Silva", "disciplina": "Sistemas Distribuídos", "avaliacaoMedia": 4.9},
        timeout=5,
    )
    assert m.status_code == 201, m.text
    monitor = m.json()
    monitor_id = monitor["id"]
    print(f"Monitor criado: id={monitor_id}, X-Served-By={m.headers.get('X-Served-By')}")

    s = requests.post(
        f"{BASE}/api/monitores/{monitor_id}/slots/lote",
        json={"quantidade": 2},
        timeout=5,
    )
    assert s.status_code == 201, s.text
    slots = s.json()
    slot1_id = slots[0]["id"]
    print(f"Slots criados: {[x['id'] for x in slots]}")

    print("\n== 3. Agendando Slot 1 ==")
    ag = requests.post(f"{BASE}/api/slots/{slot1_id}/agendar", json={"alunoId": 7001}, timeout=5)
    assert ag.status_code == 201, ag.text
    ag_data = ag.json()
    ag_id = ag_data["id"]
    print(f"Agendamento confirmado: id={ag_id}, X-Served-By={ag.headers.get('X-Served-By')}")

    print("\n== 4. Validando entrega assíncrona em Notificação e Analytics ==")
    notif_ok = esperar_condicao(
        lambda: any(n["agendamentoId"] == ag_id for n in requests.get(f"{BASE}/api/notificacoes", timeout=5).json()),
        timeout=10.0,
        desc="notificação do agendamento",
    )
    assert notif_ok
    print("Notificação assíncrona entregue com sucesso.")

    stats_ok = esperar_condicao(
        lambda: any(
            d["disciplina"] == "Sistemas Distribuídos" and d["totalConfirmados"] >= 1
            for d in requests.get(f"{BASE}/api/analytics/resumo", timeout=5).json()["porDisciplina"]
        ),
        timeout=10.0,
        desc="estatística de analytics",
    )
    assert stats_ok
    print("Analytics atualizado via consumo assíncrono.")

    print("\n== 5. Cancelando e re-agendando o mesmo Slot ==")
    canc = requests.post(f"{BASE}/api/agendamentos/{ag_id}/cancelar", timeout=5)
    assert canc.status_code == 200, canc.text
    assert canc.json()["status"] == "CANCELADO"

    ag2 = requests.post(f"{BASE}/api/slots/{slot1_id}/agendar", json={"alunoId": 7002}, timeout=5)
    assert ag2.status_code == 201, ag2.text
    print(f"Re-agendamento após cancelamento OK: id={ag2.json()['id']}")

    print("\n== 6. Testando Otimização Paralela vs Sequencial ==")
    comp = requests.post(
        f"{BASE}/api/analytics/otimizacao/comparar",
        json={"totalAlunos": 2000, "totalSlots": 400, "iteracoesHash": 200, "threads": 6, "seed": 42},
        timeout=30,
    )
    assert comp.status_code == 200, comp.text
    c = comp.json()
    print(
        f"Sequencial: {c['sequencial']['tempoTotalMs']} ms | "
        f"Paralelo ({c['paralelo']['threadsUtilizadas']} threads): {c['paralelo']['tempoTotalMs']} ms | "
        f"Speedup: {c['speedup']}x | Checksums iguais: {c['checksumsIguais']}"
    )
    assert c["checksumsIguais"] is True
    assert c["speedup"] > 1.2

    print("\n✅ TESTE E2E COMPLETO APROVADO!")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"❌ ERRO NO TESTE E2E: {exc}", file=sys.stderr)
        sys.exit(1)
