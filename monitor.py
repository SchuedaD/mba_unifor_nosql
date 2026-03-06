import json
import os
import time
from datetime import datetime
from typing import Any, Optional

import redis
import requests
from cassandra.cluster import Cluster
from neo4j import GraphDatabase
from pymongo import MongoClient


def env_int(name: str, default: int) -> int:
    raw_value = os.getenv(name)
    if raw_value is None:
        return default
    try:
        return int(raw_value)
    except ValueError:
        print(f"[CONFIG] Valor invalido para {name}: {raw_value}. Usando {default}.")
        return default


SYMBOL = os.getenv("SYMBOL", "BTCUSDT").upper()
API_URL = os.getenv(
    "API_URL",
    f"https://api.binance.com/api/v3/ticker/price?symbol={SYMBOL}",
)
REDIS_TTL_SECONDS = env_int("REDIS_TTL_SECONDS", 7)
POLL_INTERVAL_SECONDS = env_int("POLL_INTERVAL_SECONDS", 5)
MAX_CYCLES = env_int("MAX_CYCLES", 0)

REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = env_int("REDIS_PORT", 6379)

MONGO_URI = os.getenv("MONGO_URI", "mongodb://admin:admin123@localhost:27017/")
MONGO_DB = os.getenv("MONGO_DB", "inteligencia_mercado")
MONGO_COLLECTION = os.getenv("MONGO_COLLECTION", "cotacoes_raw")

CASSANDRA_HOST = os.getenv("CASSANDRA_HOST", "localhost")
CASSANDRA_PORT = env_int("CASSANDRA_PORT", 9042)
CASSANDRA_KEYSPACE = os.getenv("CASSANDRA_KEYSPACE", "inteligencia_mercado")

NEO4J_URI = os.getenv("NEO4J_URI", "bolt://localhost:7687")
NEO4J_USER = os.getenv("NEO4J_USER", "neo4j")
NEO4J_PASSWORD = os.getenv("NEO4J_PASSWORD", "senha12345")

INVESTIDORES = ["Alice", "Bob", "Carlos"]

QUOTE_KEY = f"cotacao:{SYMBOL}"
PAYLOAD_KEY = f"payload:{SYMBOL}"
LAST_PRICE_KEY = f"ultimo_preco:{SYMBOL}"


def connect_redis() -> Optional[redis.Redis]:
    try:
        client = redis.Redis(
            host=REDIS_HOST,
            port=REDIS_PORT,
            decode_responses=True,
            socket_connect_timeout=3,
            socket_timeout=3,
        )
        client.ping()
        print("[REDIS] Conectado.")
        return client
    except Exception as exc:
        print(f"[REDIS] Erro de conexao: {exc}")
        return None


def connect_mongo() -> tuple[Optional[MongoClient], Optional[Any]]:
    try:
        client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=3000)
        client.admin.command("ping")
        collection = client[MONGO_DB][MONGO_COLLECTION]
        print("[MONGO] Conectado.")
        return client, collection
    except Exception as exc:
        print(f"[MONGO] Erro de conexao: {exc}")
        return None, None


def connect_cassandra() -> tuple[Optional[Cluster], Optional[Any]]:
    try:
        cluster = Cluster([CASSANDRA_HOST], port=CASSANDRA_PORT)
        session = cluster.connect()
        session.execute("SELECT release_version FROM system.local")
        print("[CASSANDRA] Conectado.")
        return cluster, session
    except Exception as exc:
        print(f"[CASSANDRA] Erro de conexao: {exc}")
        return None, None


def connect_neo4j() -> Optional[Any]:
    try:
        driver = GraphDatabase.driver(NEO4J_URI, auth=(NEO4J_USER, NEO4J_PASSWORD))
        driver.verify_connectivity()
        print("[NEO4J] Conectado.")
        return driver
    except Exception as exc:
        print(f"[NEO4J] Erro de conexao: {exc}")
        return None


def setup_cassandra(session: Any) -> bool:
    try:
        session.execute(
            f"""
            CREATE KEYSPACE IF NOT EXISTS {CASSANDRA_KEYSPACE}
            WITH replication = {{'class': 'SimpleStrategy', 'replication_factor': 1}}
            """
        )
        session.set_keyspace(CASSANDRA_KEYSPACE)
        session.execute(
            """
            CREATE TABLE IF NOT EXISTS historico_precos (
                moeda text,
                data_coleta timestamp,
                valor double,
                variacao double,
                origem text,
                PRIMARY KEY ((moeda), data_coleta)
            ) WITH CLUSTERING ORDER BY (data_coleta DESC)
            """
        )
        print("[CASSANDRA] Keyspace e tabela prontos.")
        return True
    except Exception as exc:
        print(f"[CASSANDRA] Erro no setup inicial: {exc}")
        return False


def setup_neo4j(driver: Any) -> bool:
    query = """
    MERGE (m:Moeda {simbolo: $simbolo})
    WITH m
    UNWIND $investidores AS nome
    MERGE (i:Investidor {nome: nome})
    MERGE (i)-[:ACOMPANHA]->(m)
    """
    try:
        with driver.session() as session:
            session.run(query, simbolo=SYMBOL, investidores=INVESTIDORES)
        print("[NEO4J] Investidores e relacionamentos garantidos.")
        return True
    except Exception as exc:
        print(f"[NEO4J] Erro no setup inicial: {exc}")
        return False


def fetch_price_from_api() -> tuple[Optional[str], Optional[float], Optional[dict[str, Any]]]:
    try:
        response = requests.get(API_URL, timeout=8)
        response.raise_for_status()
        payload = response.json()
        if "price" not in payload:
            raise ValueError("Resposta da API sem campo 'price'.")
        symbol = str(payload.get("symbol", SYMBOL)).upper()
        price = float(payload["price"])
        return symbol, price, payload
    except Exception as exc:
        print(f"[API] Erro ao buscar cotacao: {exc}")
        return None, None, None


def format_price(value: float) -> str:
    return f"${value:,.2f}"


def load_json(raw_value: Optional[str]) -> Optional[dict[str, Any]]:
    if not raw_value:
        return None
    try:
        return json.loads(raw_value)
    except json.JSONDecodeError:
        return None


def notify_investors(driver: Any, symbol: str) -> bool:
    query = """
    MATCH (i:Investidor)-[:ACOMPANHA]->(:Moeda {simbolo: $simbolo})
    RETURN i.nome AS nome
    ORDER BY i.nome
    """
    try:
        with driver.session() as session:
            result = session.run(query, simbolo=symbol)
            names = [record["nome"] for record in result]
        if names:
            print(f"[NEO4J] Notificando investidores: {', '.join(names)}.")
        else:
            print("[NEO4J] Nenhum investidor acompanha esta moeda.")
        return True
    except Exception as exc:
        print(f"[NEO4J] Erro ao consultar investidores: {exc}")
        return False


def main() -> None:
    redis_client = connect_redis()
    mongo_client, mongo_collection = connect_mongo()
    cassandra_cluster, cassandra_session = connect_cassandra()
    neo4j_driver = connect_neo4j()

    if cassandra_session is not None and not setup_cassandra(cassandra_session):
        cassandra_session = None
        if cassandra_cluster is not None:
            cassandra_cluster.shutdown()
            cassandra_cluster = None

    if neo4j_driver is not None and not setup_neo4j(neo4j_driver):
        neo4j_driver.close()
        neo4j_driver = None

    print(
        "[CONFIG] "
        f"symbol={SYMBOL}, api_url={API_URL}, redis_ttl={REDIS_TTL_SECONDS}s, "
        f"poll_interval={POLL_INTERVAL_SECONDS}s, max_cycles={MAX_CYCLES}"
    )

    last_price_fallback: Optional[float] = None
    cycle_count = 0

    try:
        while True:
            cycle_count += 1
            print(f"\nConsultando preco do ativo {SYMBOL}...")

            if redis_client is None:
                redis_client = connect_redis()
            if mongo_collection is None:
                mongo_client, mongo_collection = connect_mongo()
            if cassandra_session is None:
                cassandra_cluster, cassandra_session = connect_cassandra()
                if cassandra_session is not None and not setup_cassandra(cassandra_session):
                    cassandra_session = None
                    if cassandra_cluster is not None:
                        cassandra_cluster.shutdown()
                        cassandra_cluster = None
            if neo4j_driver is None:
                neo4j_driver = connect_neo4j()
                if neo4j_driver is not None and not setup_neo4j(neo4j_driver):
                    neo4j_driver.close()
                    neo4j_driver = None

            data_coleta = datetime.now()
            source = "api"
            symbol = SYMBOL
            price: Optional[float] = None
            payload: dict[str, Any] = {}

            if redis_client is not None:
                try:
                    cached_price = redis_client.get(QUOTE_KEY)
                    if cached_price is not None:
                        price = float(cached_price)
                        source = "cache"
                        cached_payload = load_json(redis_client.get(PAYLOAD_KEY))
                        payload = cached_payload or {"symbol": symbol, "price": str(price)}
                        print("[REDIS] Cache Hit! Cotacao recuperada do Redis.")
                    else:
                        print("[REDIS] Cache Miss! Fui na API da Binance.")
                except Exception as exc:
                    print(f"[REDIS] Erro na leitura do cache: {exc}")
                    redis_client = None
            else:
                print("[REDIS] Indisponivel. Buscando preco direto na API.")

            if price is None:
                symbol_api, price_api, payload_api = fetch_price_from_api()
                if price_api is None or payload_api is None:
                    print("[LOOP] Sem preco valido neste ciclo.")
                    if MAX_CYCLES > 0 and cycle_count >= MAX_CYCLES:
                        print(f"[LOOP] MAX_CYCLES={MAX_CYCLES} atingido. Encerrando.")
                        break
                    time.sleep(POLL_INTERVAL_SECONDS)
                    continue
                symbol = symbol_api or symbol
                price = price_api
                payload = payload_api
                source = "api"

                if redis_client is not None:
                    try:
                        redis_client.setex(QUOTE_KEY, REDIS_TTL_SECONDS, str(price))
                        redis_client.setex(
                            PAYLOAD_KEY,
                            REDIS_TTL_SECONDS,
                            json.dumps(payload, ensure_ascii=False),
                        )
                        print(f"[REDIS] Cache atualizado com TTL de {REDIS_TTL_SECONDS}s.")
                    except Exception as exc:
                        print(f"[REDIS] Erro ao atualizar cache: {exc}")
                        redis_client = None
            else:
                symbol = str(payload.get("symbol", symbol)).upper()

            variacao: Optional[float] = None
            if redis_client is not None:
                try:
                    previous = redis_client.get(LAST_PRICE_KEY)
                    if previous is not None:
                        variacao = price - float(previous)
                    redis_client.set(LAST_PRICE_KEY, str(price))
                except Exception as exc:
                    print(f"[REDIS] Erro ao calcular variacao: {exc}")
                    redis_client = None
            else:
                if last_price_fallback is not None:
                    variacao = price - last_price_fallback
                last_price_fallback = price

            document = {
                "Moeda": symbol,
                "Valor": price,
                "Variacao": variacao,
                "data_coleta": data_coleta,
                "origem": source,
                "payload_api": payload,
            }

            if mongo_collection is not None:
                try:
                    mongo_collection.insert_one(document)
                    print("[MONGO] Payload bruto salvo no Data Lake.")
                except Exception as exc:
                    print(f"[MONGO] Erro ao salvar documento: {exc}")
                    if mongo_client is not None:
                        mongo_client.close()
                    mongo_client = None
                    mongo_collection = None
            else:
                print("[MONGO] Indisponivel. Documento nao salvo neste ciclo.")

            if cassandra_session is not None:
                try:
                    cassandra_session.execute(
                        """
                        INSERT INTO historico_precos (moeda, data_coleta, valor, variacao, origem)
                        VALUES (%s, %s, %s, %s, %s)
                        """,
                        (symbol, data_coleta, float(price), variacao, source),
                    )
                    print(f"[CASSANDRA] Preco de {format_price(price)} gravado na serie temporal.")
                except Exception as exc:
                    print(f"[CASSANDRA] Erro ao inserir historico: {exc}")
                    cassandra_session = None
                    if cassandra_cluster is not None:
                        cassandra_cluster.shutdown()
                        cassandra_cluster = None
            else:
                print("[CASSANDRA] Indisponivel. Registro nao salvo neste ciclo.")

            if variacao is None:
                print(f"[INFO] Preco atual: {symbol} {format_price(price)} | variacao: N/A")
            else:
                sign = "+" if variacao >= 0 else ""
                print(
                    f"[INFO] Preco atual: {symbol} {format_price(price)} "
                    f"| variacao: {sign}{variacao:.8f}"
                )

            if neo4j_driver is not None:
                if not notify_investors(neo4j_driver, symbol):
                    neo4j_driver.close()
                    neo4j_driver = None
            else:
                print("[NEO4J] Indisponivel. Consulta de investidores nao executada.")

            if MAX_CYCLES > 0 and cycle_count >= MAX_CYCLES:
                print(f"[LOOP] MAX_CYCLES={MAX_CYCLES} atingido. Encerrando.")
                break

            time.sleep(POLL_INTERVAL_SECONDS)
    except KeyboardInterrupt:
        print("\n[LOOP] Encerramento solicitado pelo usuario.")
    finally:
        if redis_client is not None:
            try:
                redis_client.close()
            except Exception:
                pass
        if mongo_client is not None:
            try:
                mongo_client.close()
            except Exception:
                pass
        if cassandra_cluster is not None:
            try:
                cassandra_cluster.shutdown()
            except Exception:
                pass
        if neo4j_driver is not None:
            try:
                neo4j_driver.close()
            except Exception:
                pass
        print("[LOOP] Recursos finalizados.")


if __name__ == "__main__":
    main()
