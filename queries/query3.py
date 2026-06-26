import redis
from time import perf_counter


r = redis.Redis(
    host="localhost",
    port=6379,
    decode_responses=True
)

MKTSEGMENT = "BUILDING"
ORDER_DATE = "1995-03-15"
Q3_META_KEY = f"q3:materialized:{MKTSEGMENT}:{ORDER_DATE}:meta"
Q3_ROWS_KEY = f"q3:materialized:{MKTSEGMENT}:{ORDER_DATE}:rows"


def main():
    start_time = perf_counter()
    items_found = 0

    metadata = r.hgetall(Q3_META_KEY)
    if not metadata:
        print("Estrutura materializada da Query 3 nao encontrada. Rode o import_q3.py.")
        print("Itens encontrados: 0")
        print(f"Tempo de execucao: {perf_counter() - start_time:.6f} segundos")
        return

    row_keys = r.lrange(Q3_ROWS_KEY, 0, -1)
    if not row_keys:
        print("Nenhuma linha materializada encontrada para a Query 3.")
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
                "l_orderkey": int(row["l_orderkey"]),
                "revenue": float(row["revenue"]),
                "o_orderdate": row["o_orderdate"],
                "o_shippriority": int(row["o_shippriority"])
            }
        )
        items_found += 1

    elapsed_time = perf_counter() - start_time
    print(f"Itens encontrados: {items_found}")
    print(f"Tempo de execucao: {elapsed_time:.6f} segundos")


if __name__ == "__main__":
    main()
