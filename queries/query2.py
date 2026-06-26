import redis
from time import perf_counter


r = redis.Redis(
    host="localhost",
    port=6379,
    decode_responses=True
)

REGION_NAME = "EUROPE"
SIZE = 15
TYPE_SUFFIX = "BRASS"
Q2_META_KEY = f"q2:materialized:{REGION_NAME}:{SIZE}:{TYPE_SUFFIX}:meta"
Q2_TOP_ROWS_KEY = f"q2:materialized:{REGION_NAME}:{SIZE}:{TYPE_SUFFIX}:top_rows"


def main():
    start_time = perf_counter()
    items_found = 0

    metadata = r.hgetall(Q2_META_KEY)
    if not metadata:
        print("Estrutura materializada da Query 2 nao encontrada. Rode o import_q2.py.")
        print("Itens encontrados: 0")
        print(f"Tempo de execucao: {perf_counter() - start_time:.6f} segundos")
        return

    row_keys = r.lrange(Q2_TOP_ROWS_KEY, 0, -1)
    if not row_keys:
        print("Nenhuma linha materializada encontrada para a Query 2.")
        print("Itens encontrados: 0")
        print(f"Tempo de execucao: {perf_counter() - start_time:.6f} segundos")
        return

    pipe = r.pipeline(transaction=False)
    for row_key in row_keys:
        pipe.hgetall(row_key)

    rows = pipe.execute()

    for row in rows:
        if not row:
            continue

        print(
            {
                "s_acctbal": float(row["s_acctbal"]),
                "s_name": row["s_name"],
                "n_name": row["n_name"],
                "p_partkey": int(row["p_partkey"]),
                "p_mfgr": row["p_mfgr"],
                "s_address": row["s_address"],
                "s_phone": row["s_phone"],
                "s_comment": row["s_comment"]
            }
        )
        items_found += 1

    elapsed_time = perf_counter() - start_time
    print(f"Itens encontrados: {items_found}")
    print(f"Tempo de execucao: {elapsed_time:.6f} segundos")


if __name__ == "__main__":
    main()
