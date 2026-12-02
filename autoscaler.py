"""Autoscaler horizontal simples para Docker Compose + CeleryExecutor.

Decisao:
- aumenta um worker por ciclo quando existe trabalho pendente no Redis;
- mantem quando ha tarefas ativas ou reservadas;
- reduz um worker por vez somente apos ciclos ociosos consecutivos;
- antes de reduzir, cancela o consumo da fila no worker escolhido e espera
  suas tarefas ativas e reservadas terminarem.
"""

from __future__ import annotations

import argparse
from datetime import datetime
import json
import re
from pathlib import Path
import subprocess
import time


RAIZ = Path(__file__).resolve().parent
COMPOSE = RAIZ / "airflow-workers" / "docker-compose-workers-dynamic.yaml"
LOG = RAIZ / "evidencias" / "autoscaler.log"
APP_CELERY = "airflow.providers.celery.executors.celery_executor.app"


def executar(argumentos: list[str], timeout: int = 60, exigir: bool = True) -> str:
    try:
        resultado = subprocess.run(
            argumentos,
            cwd=RAIZ / "airflow-workers",
            text=True,
            capture_output=True,
            timeout=timeout,
            encoding="utf-8",
            errors="replace",
        )
    except subprocess.TimeoutExpired as erro:
        if exigir:
            raise RuntimeError(
                f"Comando excedeu {timeout}s: {' '.join(argumentos)}"
            ) from erro
        stdout = erro.stdout.decode("utf-8", errors="replace") if isinstance(erro.stdout, bytes) else (erro.stdout or "")
        stderr = erro.stderr.decode("utf-8", errors="replace") if isinstance(erro.stderr, bytes) else (erro.stderr or "")
        return (stdout + "\n" + stderr).strip()
    if exigir and resultado.returncode != 0:
        raise RuntimeError(
            f"Comando falhou ({resultado.returncode}): {' '.join(argumentos)}\n"
            f"{resultado.stdout}\n{resultado.stderr}"
        )
    return (resultado.stdout + "\n" + resultado.stderr).strip()


def registrar(workers: int, pendentes: int, ativas: int, reservadas: int, decisao: str, motivo: str) -> None:
    LOG.parent.mkdir(parents=True, exist_ok=True)
    linha = (
        f"{datetime.now().astimezone().isoformat(timespec='seconds')} | "
        f"workers={workers} | pendentes={pendentes} | em_execucao={ativas} | "
        f"reservadas={reservadas} | decisao={decisao} | motivo={motivo}"
    )
    print(linha, flush=True)
    with LOG.open("a", encoding="utf-8") as arquivo:
        arquivo.write(linha + "\n")


def quantidade_workers() -> int:
    saida = executar(
        ["docker", "compose", "-f", str(COMPOSE), "ps", "-q", "airflow-worker"],
        exigir=False,
    )
    return len([linha for linha in saida.splitlines() if linha.strip()])


def pendentes_redis() -> int:
    saida = executar(
        ["docker", "exec", "atividade02-redis", "redis-cli", "LLEN", "default"],
        exigir=False,
    )
    numeros = re.findall(r"(?m)^\s*(\d+)\s*$", saida)
    return int(numeros[-1]) if numeros else 0


def inspecionar(tipo: str) -> dict[str, list]:
    saida = executar(
        [
            "docker", "exec", "atividade02-scheduler", "celery", "--app", APP_CELERY,
            "inspect", tipo, "--timeout", "5", "--json",
        ],
        timeout=20,
        exigir=False,
    )
    inicio = saida.find("{")
    fim = saida.rfind("}")
    if inicio < 0 or fim < inicio:
        return {}
    try:
        dados = json.loads(saida[inicio : fim + 1])
        return dados if isinstance(dados, dict) else {}
    except json.JSONDecodeError:
        return {}


def total(tipo: str) -> int:
    return sum(len(itens or []) for itens in inspecionar(tipo).values())


def escalar(quantidade: int) -> None:
    executar(
        [
            "docker", "compose", "-f", str(COMPOSE), "up", "-d", "--no-recreate",
            "--scale", f"airflow-worker={quantidade}",
        ],
        timeout=180,
    )


def ultimo_worker() -> tuple[str, str] | None:
    ids = executar(
        ["docker", "compose", "-f", str(COMPOSE), "ps", "-q", "airflow-worker"],
        exigir=False,
    ).splitlines()
    candidatos = []
    for container_id in ids:
        detalhe = executar(
            ["docker", "inspect", "--format", "{{.Name}}|{{.Config.Hostname}}", container_id],
            exigir=False,
        ).strip().lstrip("/")
        if "|" not in detalhe:
            continue
        nome, hostname = detalhe.split("|", 1)
        numero = int(re.search(r"-(\d+)$", nome).group(1)) if re.search(r"-(\d+)$", nome) else 0
        candidatos.append((numero, nome, hostname))
    if not candidatos:
        return None
    _, nome, hostname = max(candidatos)
    return nome, f"celery@{hostname}"


def drenar_e_reduzir(atual: int) -> bool:
    alvo = ultimo_worker()
    if alvo is None:
        return False
    nome, celery_id = alvo
    executar(
        [
            "docker", "exec", "atividade02-scheduler", "celery", "--app", APP_CELERY,
            "control", "cancel_consumer", "default", "-d", celery_id, "--timeout", "10",
        ],
        timeout=20,
        exigir=False,
    )

    limite = time.monotonic() + 120
    while time.monotonic() < limite:
        ativas = len(inspecionar("active").get(celery_id, []))
        reservadas = len(inspecionar("reserved").get(celery_id, []))
        if ativas == 0 and reservadas == 0:
            escalar(atual - 1)
            registrar(atual - 1, pendentes_redis(), total("active"), total("reserved"), "reduzir", f"reducao segura confirmada; removido {nome}")
            return True
        time.sleep(3)
    registrar(atual, pendentes_redis(), total("active"), total("reserved"), "manter", f"drenagem de {nome} excedeu 120s")
    return False


def principal(intervalo: int, ciclos_ociosos: int, minimo: int, maximo: int) -> None:
    atual = quantidade_workers()
    if atual < minimo:
        escalar(minimo)
    ociosos = 0
    while True:
        atual = quantidade_workers()
        pendentes = pendentes_redis()
        ativas = total("active")
        reservadas = total("reserved")

        if pendentes > 0 and atual < maximo:
            registrar(atual, pendentes, ativas, reservadas, "aumentar", "fila Redis possui tarefas pendentes")
            escalar(atual + 1)
            ociosos = 0
        elif pendentes == 0 and ativas == 0 and reservadas == 0:
            ociosos += 1
            if atual > minimo and ociosos >= ciclos_ociosos:
                registrar(atual, pendentes, ativas, reservadas, "reduzir", f"ociosidade estavel por {ociosos} ciclos; iniciando drenagem")
                drenar_e_reduzir(atual)
                ociosos = 0
            else:
                registrar(atual, pendentes, ativas, reservadas, "manter", f"ocioso por {ociosos}/{ciclos_ociosos} ciclos")
        else:
            ociosos = 0
            motivo = "limite maximo atingido" if pendentes > 0 and atual >= maximo else "ha tarefas ativas ou reservadas"
            registrar(atual, pendentes, ativas, reservadas, "manter", motivo)
        time.sleep(intervalo)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--intervalo", type=int, default=5)
    parser.add_argument("--ciclos-ociosos", type=int, default=3)
    parser.add_argument("--minimo", type=int, default=1)
    parser.add_argument("--maximo", type=int, default=5)
    args = parser.parse_args()
    principal(args.intervalo, args.ciclos_ociosos, args.minimo, args.maximo)

