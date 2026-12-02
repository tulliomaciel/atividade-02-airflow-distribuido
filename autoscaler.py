"""Autoscaler horizontal simples para Docker Compose + CeleryExecutor.

Decisao:
- aumenta um worker por ciclo quando existe trabalho pendente no Redis;
- mantem quando o Airflow registra tarefas em execucao ou enfileiradas;
- reduz um worker por vez somente apos ciclos ociosos consecutivos;
- antes de reduzir, cancela o consumo da fila no worker escolhido e espera
  Redis e Airflow confirmarem que nao ha trabalho pendente.
"""

from __future__ import annotations

import argparse
from datetime import datetime
import re
from pathlib import Path
import subprocess
import time


RAIZ = Path(__file__).resolve().parent
COMPOSE = RAIZ / "airflow-workers" / "docker-compose-workers-dynamic.yaml"
LOG = RAIZ / "evidencias" / "autoscaler.log"
APP_CELERY = "airflow.providers.celery.executors.celery_executor.app"


def executar(argumentos: list[str], timeout: int = 60, exigir: bool = True) -> str | None:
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
        return None
    if exigir and resultado.returncode != 0:
        raise RuntimeError(
            f"Comando falhou ({resultado.returncode}): {' '.join(argumentos)}\n"
            f"{resultado.stdout}\n{resultado.stderr}"
        )
    if resultado.returncode != 0:
        return None
    return (resultado.stdout + "\n" + resultado.stderr).strip()


def _valor(valor: int | None) -> str:
    return "indisponivel" if valor is None else str(valor)


def registrar(
    workers: int | None,
    pendentes: int | None,
    ativas: int | None,
    enfileiradas: int | None,
    decisao: str,
    motivo: str,
) -> None:
    LOG.parent.mkdir(parents=True, exist_ok=True)
    linha = (
        f"{datetime.now().astimezone().isoformat(timespec='seconds')} | "
        f"workers={_valor(workers)} | pendentes={_valor(pendentes)} | "
        f"em_execucao={_valor(ativas)} | enfileiradas={_valor(enfileiradas)} | "
        f"decisao={decisao} | motivo={motivo}"
    )
    print(linha, flush=True)
    with LOG.open("a", encoding="utf-8") as arquivo:
        arquivo.write(linha + "\n")


def quantidade_workers() -> int | None:
    saida = executar(
        ["docker", "compose", "-f", str(COMPOSE), "ps", "-q", "airflow-worker"],
        exigir=False,
    )
    if saida is None:
        return None
    return len([linha for linha in saida.splitlines() if linha.strip()])


def pendentes_redis() -> int | None:
    saida = executar(
        ["docker", "exec", "atividade02-redis", "redis-cli", "LLEN", "default"],
        exigir=False,
    )
    if saida is None:
        return None
    numeros = re.findall(r"(?m)^\s*(\d+)\s*$", saida)
    return int(numeros[-1]) if numeros else None


def estado_tarefas_airflow() -> tuple[int | None, int | None]:
    saida = executar(
        [
            "docker", "exec", "atividade02-postgres", "psql", "-U", "airflow",
            "-d", "airflow", "-Atc",
            "SELECT count(*) FILTER (WHERE state = 'running'), "
            "count(*) FILTER (WHERE state = 'queued') FROM task_instance",
        ],
        timeout=20,
        exigir=False,
    )
    if saida is None:
        return None, None
    correspondencia = re.search(r"(?m)^\s*(\d+)\|(\d+)\s*$", saida)
    if correspondencia is None:
        return None, None
    return int(correspondencia.group(1)), int(correspondencia.group(2))


def consumo_interrompido(resposta: str | None, celery_id: str) -> bool:
    if resposta is None:
        return False
    return (
        f"{celery_id}: OK" in resposta
        and "no longer consuming from default" in resposta
    )


def restaurar_consumo(celery_id: str) -> None:
    executar(
        [
            "docker", "exec", "atividade02-scheduler", "celery", "--app", APP_CELERY,
            "control", "add_consumer", "default", "-d", celery_id, "--timeout", "10",
        ],
        timeout=45,
        exigir=False,
    )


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
    )
    if ids is None:
        return None
    ids = ids.splitlines()
    candidatos = []
    for container_id in ids:
        detalhe = executar(
            ["docker", "inspect", "--format", "{{.Name}}|{{.Config.Hostname}}", container_id],
            exigir=False,
        )
        if detalhe is None:
            continue
        detalhe = detalhe.strip().lstrip("/")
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
    resposta = executar(
        [
            "docker", "exec", "atividade02-scheduler", "celery", "--app", APP_CELERY,
            "control", "cancel_consumer", "default", "-d", celery_id, "--timeout", "10",
        ],
        timeout=45,
        exigir=False,
    )
    if not consumo_interrompido(resposta, celery_id):
        restaurar_consumo(celery_id)
        registrar(
            atual,
            pendentes_redis(),
            None,
            None,
            "manter",
            f"Celery nao confirmou a interrupcao do consumo de {nome}",
        )
        return False

    limite = time.monotonic() + 120
    while time.monotonic() < limite:
        pendentes = pendentes_redis()
        ativas, enfileiradas = estado_tarefas_airflow()
        if pendentes is None or ativas is None or enfileiradas is None:
            registrar(atual, pendentes, ativas, enfileiradas, "manter", f"telemetria indisponivel durante drenagem de {nome}")
            time.sleep(3)
            continue
        if pendentes == 0 and ativas == 0 and enfileiradas == 0:
            escalar(atual - 1)
            novas_ativas, novas_enfileiradas = estado_tarefas_airflow()
            registrar(atual - 1, pendentes_redis(), novas_ativas, novas_enfileiradas, "reduzir", f"reducao segura confirmada; removido {nome}")
            return True
        time.sleep(3)
    ativas, enfileiradas = estado_tarefas_airflow()
    restaurar_consumo(celery_id)
    registrar(atual, pendentes_redis(), ativas, enfileiradas, "manter", f"drenagem de {nome} excedeu 120s")
    return False


def principal(intervalo: int, ciclos_ociosos: int, minimo: int, maximo: int) -> None:
    atual = quantidade_workers()
    if atual is None:
        raise RuntimeError("Nao foi possivel consultar a quantidade inicial de workers")
    if atual < minimo:
        escalar(minimo)
    ociosos = 0
    while True:
        atual = quantidade_workers()
        pendentes = pendentes_redis()
        ativas, enfileiradas = estado_tarefas_airflow()

        if atual is None or pendentes is None:
            ociosos = 0
            registrar(atual, pendentes, ativas, enfileiradas, "manter", "telemetria de Docker ou Redis indisponivel")
        elif pendentes > 0 and atual < maximo:
            registrar(atual, pendentes, ativas, enfileiradas, "aumentar", "fila Redis possui tarefas pendentes")
            escalar(atual + 1)
            ociosos = 0
        elif ativas is None or enfileiradas is None:
            ociosos = 0
            registrar(atual, pendentes, ativas, enfileiradas, "manter", "estado de tarefas do Airflow indisponivel; ociosidade nao confirmada")
        elif pendentes == 0 and ativas == 0 and enfileiradas == 0:
            ociosos += 1
            if atual > minimo and ociosos >= ciclos_ociosos:
                registrar(atual, pendentes, ativas, enfileiradas, "reduzir", f"ociosidade estavel por {ociosos} ciclos; iniciando drenagem")
                drenar_e_reduzir(atual)
                ociosos = 0
            else:
                registrar(atual, pendentes, ativas, enfileiradas, "manter", f"ocioso por {ociosos}/{ciclos_ociosos} ciclos")
        else:
            ociosos = 0
            motivo = "limite maximo atingido" if pendentes > 0 and atual >= maximo else "ha tarefas em execucao ou enfileiradas"
            registrar(atual, pendentes, ativas, enfileiradas, "manter", motivo)
        time.sleep(intervalo)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--intervalo", type=int, default=5)
    parser.add_argument("--ciclos-ociosos", type=int, default=3)
    parser.add_argument("--minimo", type=int, default=1)
    parser.add_argument("--maximo", type=int, default=5)
    args = parser.parse_args()
    principal(args.intervalo, args.ciclos_ociosos, args.minimo, args.maximo)

