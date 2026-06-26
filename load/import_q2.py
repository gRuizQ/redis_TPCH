import redis
from collections import defaultdict
from pathlib import Path
from time import perf_counter


r = redis.Redis(
    host="localhost",
    port=6379,
    decode_responses=True
)

BATCH_SIZE = 5000
DATA_DIR = Path(__file__).resolve().parents[1] / "data"
Q2_REGION_NAME = "EUROPE"
Q2_SIZE = 15
Q2_TYPE_SUFFIX = "BRASS"
Q2_META_KEY = f"q2:materialized:{Q2_REGION_NAME}:{Q2_SIZE}:{Q2_TYPE_SUFFIX}:meta"
Q2_TOP_ROWS_KEY = (
    f"q2:materialized:{Q2_REGION_NAME}:{Q2_SIZE}:{Q2_TYPE_SUFFIX}:top_rows"
)
Q2_ROW_KEYS_KEY = (
    f"q2:materialized:{Q2_REGION_NAME}:{Q2_SIZE}:{Q2_TYPE_SUFFIX}:row_keys"
)


def chunk_items(mapping, size):
    chunk = {}

    for key, value in mapping.items():
        chunk[key] = value
        if len(chunk) >= size:
            yield chunk
            chunk = {}

    if chunk:
        yield chunk


def chunk_list(items, size):
    for start in range(0, len(items), size):
        yield items[start:start + size]


def delete_redis_keys(keys):
    for chunk in chunk_list(list(keys), BATCH_SIZE):
        pipe = r.pipeline(transaction=False)
        for key in chunk:
            pipe.delete(key)
        pipe.execute()


def clear_materialized_q2():
    old_row_keys = list(r.smembers(Q2_ROW_KEYS_KEY))
    keys_to_delete = old_row_keys + [Q2_META_KEY, Q2_TOP_ROWS_KEY, Q2_ROW_KEYS_KEY]
    delete_redis_keys(keys_to_delete)


def import_regions():
    region_names = {}
    pipe = r.pipeline(transaction=False)
    loaded = 0

    data_file = DATA_DIR / "region.tbl"
    with data_file.open("r", encoding="utf-8") as file:
        for idx, line in enumerate(file, start=1):
            fields = line.rstrip("\n").split("|")
            if len(fields) < 3:
                continue

            regionkey = fields[0]
            name = fields[1].strip().upper()
            comment = fields[2]

            region_names[regionkey] = name

            pipe.hset(
                f"region:{regionkey}",
                mapping={
                    "regionkey": regionkey,
                    "name": name,
                    "comment": comment
                }
            )
            pipe.hset("region:name_to_key", name, regionkey)
            loaded += 1

            if idx % BATCH_SIZE == 0:
                pipe.execute()

    pipe.execute()
    return region_names, loaded


def import_nations(region_names):
    nation_info = {}
    pipe = r.pipeline(transaction=False)
    loaded = 0

    data_file = DATA_DIR / "nation.tbl"
    with data_file.open("r", encoding="utf-8") as file:
        for idx, line in enumerate(file, start=1):
            fields = line.rstrip("\n").split("|")
            if len(fields) < 4:
                continue

            nationkey = fields[0]
            name = fields[1].strip().upper()
            regionkey = fields[2]
            comment = fields[3]

            nation_info[nationkey] = {
                "nationkey": nationkey,
                "name": name,
                "regionkey": regionkey
            }

            pipe.hset(
                f"nation:{nationkey}",
                mapping={
                    "nationkey": nationkey,
                    "name": name,
                    "regionkey": regionkey,
                    "regionname": region_names[regionkey],
                    "comment": comment
                }
            )
            pipe.hset("nation:name_to_key", name, nationkey)
            pipe.sadd(f"nation:region:{regionkey}", nationkey)
            loaded += 1

            if idx % BATCH_SIZE == 0:
                pipe.execute()

    pipe.execute()
    return nation_info, loaded


def import_suppliers(nation_info, region_names):
    supplier_info = {}
    pipe = r.pipeline(transaction=False)
    loaded = 0

    data_file = DATA_DIR / "supplier.tbl"
    with data_file.open("r", encoding="utf-8") as file:
        for idx, line in enumerate(file, start=1):
            fields = line.rstrip("\n").split("|")
            if len(fields) < 7:
                continue

            suppkey = fields[0]
            name = fields[1]
            address = fields[2]
            nationkey = fields[3]
            phone = fields[4]
            acctbal = float(fields[5])
            comment = fields[6]
            nation_name = nation_info[nationkey]["name"]
            regionkey = nation_info[nationkey]["regionkey"]
            regionname = region_names[regionkey]

            supplier_info[suppkey] = {
                "suppkey": suppkey,
                "name": name,
                "address": address,
                "nationkey": nationkey,
                "nation_name": nation_name,
                "regionkey": regionkey,
                "regionname": regionname,
                "phone": phone,
                "acctbal": acctbal,
                "comment": comment
            }

            pipe.hset(
                f"supplier:{suppkey}",
                mapping={
                    "suppkey": suppkey,
                    "name": name,
                    "address": address,
                    "nationkey": nationkey,
                    "nation_name": nation_name,
                    "regionkey": regionkey,
                    "regionname": regionname,
                    "phone": phone,
                    "acctbal": acctbal,
                    "comment": comment
                }
            )
            pipe.sadd(f"supplier:nation:{nationkey}", suppkey)
            pipe.sadd(f"supplier:region:{regionkey}", suppkey)
            loaded += 1

            if idx % BATCH_SIZE == 0:
                pipe.execute()

    pipe.execute()
    return supplier_info, loaded


def import_parts():
    candidate_parts = {}
    pipe = r.pipeline(transaction=False)
    loaded = 0

    data_file = DATA_DIR / "part.tbl"
    with data_file.open("r", encoding="utf-8") as file:
        for idx, line in enumerate(file, start=1):
            fields = line.rstrip("\n").split("|")
            if len(fields) < 9:
                continue

            partkey = fields[0]
            name = fields[1]
            mfgr = fields[2]
            brand = fields[3]
            part_type = fields[4]
            size = int(fields[5])
            container = fields[6]
            retailprice = float(fields[7])
            comment = fields[8]
            type_suffix = part_type.split()[-1].upper()

            if size == Q2_SIZE and type_suffix == Q2_TYPE_SUFFIX:
                candidate_parts[partkey] = {
                    "p_partkey": int(partkey),
                    "p_mfgr": mfgr
                }

            pipe.hset(
                f"part:{partkey}",
                mapping={
                    "partkey": partkey,
                    "name": name,
                    "mfgr": mfgr,
                    "brand": brand,
                    "type": part_type,
                    "type_suffix": type_suffix,
                    "size": size,
                    "container": container,
                    "retailprice": retailprice,
                    "comment": comment
                }
            )
            pipe.sadd(f"part:size:{size}", partkey)
            pipe.sadd(f"part:type_suffix:{type_suffix}", partkey)
            pipe.sadd(f"part:size_suffix:{size}:{type_suffix}", partkey)
            loaded += 1

            if idx % BATCH_SIZE == 0:
                pipe.execute()

    pipe.execute()
    return candidate_parts, loaded


def import_partsupp(supplier_info, candidate_parts, target_regionkey):
    min_supplycost_by_region = defaultdict(dict)
    best_supplycosts = {}
    best_suppliers = defaultdict(list)
    pipe = r.pipeline(transaction=False)
    loaded = 0

    data_file = DATA_DIR / "partsupp.tbl"
    with data_file.open("r", encoding="utf-8") as file:
        for idx, line in enumerate(file, start=1):
            fields = line.rstrip("\n").split("|")
            if len(fields) < 5:
                continue

            partkey = fields[0]
            suppkey = fields[1]
            availqty = int(fields[2])
            supplycost = float(fields[3])
            comment = fields[4]
            supplier = supplier_info.get(suppkey)

            if supplier is None:
                continue

            regionkey = supplier["regionkey"]

            pipe.hset(
                f"partsupp:{partkey}:{suppkey}",
                mapping={
                    "partkey": partkey,
                    "suppkey": suppkey,
                    "availqty": availqty,
                    "supplycost": supplycost,
                    "comment": comment,
                    "regionkey": regionkey
                }
            )
            pipe.sadd(f"partsupp:part:{partkey}", suppkey)
            pipe.zadd(
                f"partsupp:part:{partkey}:region:{regionkey}:costs",
                {suppkey: supplycost}
            )

            current_min = min_supplycost_by_region[regionkey].get(partkey)
            if current_min is None or supplycost < current_min:
                min_supplycost_by_region[regionkey][partkey] = supplycost

            if partkey in candidate_parts and regionkey == target_regionkey:
                current_best = best_supplycosts.get(partkey)

                if current_best is None or supplycost < current_best:
                    best_supplycosts[partkey] = supplycost
                    best_suppliers[partkey] = [suppkey]
                elif supplycost == current_best:
                    best_suppliers[partkey].append(suppkey)

            loaded += 1

            if idx % BATCH_SIZE == 0:
                pipe.execute()

    pipe.execute()

    for regionkey, mapping in min_supplycost_by_region.items():
        min_cost_key = f"q2:min_supplycost:region:{regionkey}"
        for chunk in chunk_items(mapping, BATCH_SIZE):
            r.hset(min_cost_key, mapping=chunk)

    return loaded, best_supplycosts, best_suppliers


def materialize_q2_rows(candidate_parts, supplier_info, best_supplycosts, best_suppliers):
    rows = []

    for partkey, suppkeys in best_suppliers.items():
        part = candidate_parts[partkey]

        for suppkey in suppkeys:
            supplier = supplier_info[suppkey]
            rows.append(
                {
                    "s_suppkey": suppkey,
                    "s_acctbal": supplier["acctbal"],
                    "s_name": supplier["name"],
                    "n_name": supplier["nation_name"],
                    "p_partkey": part["p_partkey"],
                    "p_mfgr": part["p_mfgr"],
                    "s_address": supplier["address"],
                    "s_phone": supplier["phone"],
                    "s_comment": supplier["comment"],
                    "ps_supplycost": best_supplycosts[partkey]
                }
            )

    rows.sort(
        key=lambda row: (
            -row["s_acctbal"],
            row["n_name"],
            row["s_name"],
            row["p_partkey"]
        )
    )

    clear_materialized_q2()

    materialized_rows = rows
    pipe = r.pipeline(transaction=False)

    pipe.hset(
        Q2_META_KEY,
        mapping={
            "region_name": Q2_REGION_NAME,
            "size": Q2_SIZE,
            "type_suffix": Q2_TYPE_SUFFIX,
            "total_rows": len(rows),
            "materialized_rows": len(materialized_rows)
        }
    )

    for idx, row in enumerate(materialized_rows, start=1):
        row_key = (
            "q2:materialized:"
            f"{Q2_REGION_NAME}:{Q2_SIZE}:{Q2_TYPE_SUFFIX}:"
            f"row:{row['p_partkey']}:{row['s_suppkey']}"
        )
        pipe.hset(row_key, mapping=row)
        pipe.rpush(Q2_TOP_ROWS_KEY, row_key)
        pipe.sadd(Q2_ROW_KEYS_KEY, row_key)

        if idx % BATCH_SIZE == 0:
            pipe.execute()

    pipe.execute()

    return len(rows), len(materialized_rows)


def main():
    start_time = perf_counter()

    region_names, region_count = import_regions()
    target_regionkey = r.hget("region:name_to_key", Q2_REGION_NAME)
    nation_info, nation_count = import_nations(region_names)
    supplier_info, supplier_count = import_suppliers(
        nation_info,
        region_names
    )
    candidate_parts, part_count = import_parts()
    partsupp_count, best_supplycosts, best_suppliers = import_partsupp(
        supplier_info,
        candidate_parts,
        target_regionkey
    )
    total_rows, materialized_rows = materialize_q2_rows(
        candidate_parts,
        supplier_info,
        best_supplycosts,
        best_suppliers
    )

    elapsed_time = perf_counter() - start_time

    print("Importacao da Query 2 finalizada.")
    print(f"Regions carregadas: {region_count}")
    print(f"Nations carregadas: {nation_count}")
    print(f"Suppliers carregados: {supplier_count}")
    print(f"Parts carregadas: {part_count}")
    print(f"Parts candidatas da Q2: {len(candidate_parts)}")
    print(f"Partsupp carregadas: {partsupp_count}")
    print(f"Linhas finais da Q2: {total_rows}")
    print(f"Linhas materializadas para leitura: {materialized_rows}")
    print(f"Tempo de execucao: {elapsed_time:.6f} segundos")


if __name__ == "__main__":
    main()
