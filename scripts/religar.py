"""Religa serviços derrubados durante a demonstração (modo nativo Windows).

Uso:
    python scripts/religar.py                 # religa todos os serviços que estão fora do ar
    python scripts/religar.py agendamento-1   # religa só o serviço informado
"""
import json
import os
import subprocess
import sys
import time
import urllib.request

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PIDS_FILE = os.path.join(ROOT_DIR, ".local-runtime", "pids.json")


def carregar():
    with open(PIDS_FILE, "r", encoding="utf-8-sig") as f:
        return json.load(f)


def salvar(state):
    with open(PIDS_FILE, "w", encoding="utf-8") as f:
        json.dump(state, f, indent=2, ensure_ascii=False)


def saudavel(porta):
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{porta}/actuator/health", timeout=2) as r:
            return json.loads(r.read().decode()).get("status") == "UP"
    except Exception:
        return False


def porta_aberta(porta):
    import socket
    with socket.socket() as s:
        s.settimeout(0.5)
        return s.connect_ex(("127.0.0.1", porta)) == 0


def esta_no_ar(svc):
    if svc["name"] == "local-amqp-broker":
        return porta_aberta(svc["port"])
    return saudavel(svc["port"])


def iniciar(svc):
    jar = os.path.join(ROOT_DIR, svc["jar"])
    cmd = ["java"] + svc["jvmProps"] + ["-jar", jar]
    flags = 0
    if os.name == "nt":
        flags = subprocess.CREATE_NO_WINDOW | subprocess.CREATE_NEW_PROCESS_GROUP | subprocess.DETACHED_PROCESS
    with open(svc["outLog"], "a", encoding="utf-8") as out_f, open(svc["errLog"], "a", encoding="utf-8") as err_f:
        proc = subprocess.Popen(cmd, cwd=ROOT_DIR, stdout=out_f, stderr=err_f, creationflags=flags)
    svc["pid"] = proc.pid
    print(f"[RELIGAR] {svc['name']} iniciado (PID={proc.pid}), aguardando ficar UP...", flush=True)
    limite = time.time() + 90
    while time.time() < limite:
        if esta_no_ar(svc):
            print(f"[OK] {svc['name']} está UP na porta {svc['port']}.")
            return True
        if proc.poll() is not None:
            print(f"[ERRO] {svc['name']} encerrou ao iniciar. Veja {svc['errLog']}")
            return False
        time.sleep(0.5)
    print(f"[ERRO] {svc['name']} não ficou UP em 90 s. Veja {svc['outLog']}")
    return False


def main():
    if not os.path.exists(PIDS_FILE):
        sys.exit("pids.json não encontrado. Suba o ambiente antes com scripts\\start-local.ps1")
    state = carregar()
    alvo = sys.argv[1] if len(sys.argv) > 1 else None
    servicos = [s for s in state["services"] if alvo is None or s["name"] == alvo]
    if alvo and not servicos:
        nomes = ", ".join(s["name"] for s in state["services"])
        sys.exit(f"Serviço '{alvo}' não existe. Opções: {nomes}")

    religados = 0
    for svc in servicos:
        if esta_no_ar(svc):
            if alvo:
                print(f"[INFO] {svc['name']} já está no ar.")
            continue
        if iniciar(svc):
            religados += 1
        salvar(state)

    if religados == 0 and not alvo:
        print("[INFO] Todos os serviços já estão no ar.")


if __name__ == "__main__":
    main()
