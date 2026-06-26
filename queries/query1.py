import redis
from string import ascii_uppercase
from time import perf_counter

r = redis.Redis(
    host='localhost',
    port=6379,
    decode_responses=True
)

def get_q1_keys():
    keys = sorted(r.smembers("q1:keys"))
    if keys:
        return keys

    # Fallback para bases já importadas antes da criação do conjunto q1:keys.
    fallback_keys = []
    for returnflag in ascii_uppercase:
        for linestatus in ascii_uppercase:
            key = f"q1:{returnflag}:{linestatus}"
            if r.exists(key):
                fallback_keys.append(key)
    return fallback_keys


start_time = perf_counter()
items_found = 0

for key in get_q1_keys():

    result = r.hgetall(key)

    if not result:
        continue

    items_found += 1
    count = int(result["count_order"])

    print({
        "group": key,
        "sum_qty": float(result["sum_qty"]),
        "sum_base_price": float(result["sum_base_price"]),
        "sum_disc_price": float(result["sum_disc_price"]),
        "sum_charge": float(result["sum_charge"]),
        "avg_qty": float(result["sum_qty"]) / count,
        "avg_price": float(result["sum_base_price"]) / count,
        "avg_disc": float(result["sum_discount"]) / count,
        "count_order": count
    })

elapsed_time = perf_counter() - start_time

print(f"Itens encontrados: {items_found}")
print(f"Tempo de execucao: {elapsed_time:.6f} segundos")
