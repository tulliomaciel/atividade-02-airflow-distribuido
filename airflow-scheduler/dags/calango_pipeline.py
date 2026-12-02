"""Pipeline manual da Calango Investimentos.

O agendamento foi definido como manual (schedule=None) para permitir a
simulacao controlada de cinco DagRuns simultaneas exigida pela atividade.
"""

from datetime import timedelta
import json
import os
import socket
import time

import pendulum
from airflow.decorators import dag, task
from airflow.operators.python import get_current_context


API_BASE = "https://fakestoreapi.com"
TABELAS = {
    "users": "usuarios",
    "products": "produtos",
    "carts": "carrinhos",
}


def _conectar():
    import psycopg2

    return psycopg2.connect(os.environ["CALANGO_DATABASE_URL"])


def _capturar(endpoint: str, tabela: str, esquema: str) -> dict:
    import requests
    from psycopg2.extras import Json, execute_values

    contexto = get_current_context()
    run_id = contexto["run_id"]
    worker = socket.gethostname()

    resposta = requests.get(f"{API_BASE}/{endpoint}", timeout=30)
    resposta.raise_for_status()
    registros = resposta.json()
    if not isinstance(registros, list):
        raise ValueError(f"Resposta inesperada em {endpoint}: lista esperada")

    print(f"Endpoint {endpoint}: {len(registros)} registros recebidos no worker {worker}.")
    print("Simulando 20 segundos de processamento.")
    time.sleep(20)

    linhas = [(run_id, int(item["id"]), Json(item)) for item in registros]
    with _conectar() as conexao:
        with conexao.cursor() as cursor:
            execute_values(
                cursor,
                f"""
                INSERT INTO {esquema}.{tabela} (dag_run_id, registro_id, payload)
                VALUES %s
                ON CONFLICT (dag_run_id, registro_id)
                DO UPDATE SET payload = EXCLUDED.payload, capturado_em = NOW()
                """,
                linhas,
            )

    return {
        "endpoint": endpoint,
        "tabela": f"{esquema}.{tabela}",
        "quantidade": len(registros),
        "run_id": run_id,
        "worker": worker,
    }


@dag(
    dag_id="calango_fakestore_distribuido",
    description="Captura users, products e carts em paralelo e persiste no PostgreSQL",
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"),
    catchup=False,
    max_active_runs=5,
    max_active_tasks=20,
    tags=["atividade-02", "celery", "fakestore", "calango"],
    default_args={"retries": 2, "retry_delay": timedelta(seconds=10)},
)
def calango_pipeline():
    @task
    def preparar_banco() -> str:
        esquema = "calango"
        with _conectar() as conexao:
            with conexao.cursor() as cursor:
                cursor.execute("CREATE SCHEMA IF NOT EXISTS calango")
                for tabela in TABELAS.values():
                    cursor.execute(
                        f"""
                        CREATE TABLE IF NOT EXISTS calango.{tabela} (
                            dag_run_id TEXT NOT NULL,
                            registro_id INTEGER NOT NULL,
                            payload JSONB NOT NULL,
                            capturado_em TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                            PRIMARY KEY (dag_run_id, registro_id)
                        )
                        """
                    )
        return esquema

    @task(task_id="capturar_usuarios")
    def capturar_usuarios(esquema: str) -> dict:
        return _capturar("users", "usuarios", esquema)

    @task(task_id="capturar_produtos")
    def capturar_produtos(esquema: str) -> dict:
        return _capturar("products", "produtos", esquema)

    @task(task_id="capturar_carrinhos")
    def capturar_carrinhos(esquema: str) -> dict:
        return _capturar("carts", "carrinhos", esquema)

    @task
    def validar_persistencia(resultados: list[dict]) -> dict:
        import requests

        validacao = {}
        with _conectar() as conexao:
            with conexao.cursor() as cursor:
                for resultado in resultados:
                    endpoint = resultado["endpoint"]
                    tabela = resultado["tabela"]
                    run_id = resultado["run_id"]
                    esperado = len(requests.get(f"{API_BASE}/{endpoint}", timeout=30).json())
                    cursor.execute(
                        f"SELECT COUNT(*) FROM {tabela} WHERE dag_run_id = %s",
                        (run_id,),
                    )
                    persistido = cursor.fetchone()[0]
                    if persistido != esperado:
                        raise ValueError(
                            f"Validacao falhou em {tabela}: API={esperado}, banco={persistido}"
                        )
                    validacao[endpoint] = {
                        "api": esperado,
                        "banco": persistido,
                        "status": "ok",
                    }

        print("Validacao concluida: " + json.dumps(validacao, ensure_ascii=False))
        return validacao

    esquema = preparar_banco()
    usuarios = capturar_usuarios(esquema)
    produtos = capturar_produtos(esquema)
    carrinhos = capturar_carrinhos(esquema)
    validar_persistencia([usuarios, produtos, carrinhos])


calango_pipeline()

