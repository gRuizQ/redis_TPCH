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
PROGRESS_INTERVAL = 100000
DATA_DIR = Path(__file__).resolve().parents[1] / "data"
Q3_MKTSEGMENT = "BUILDING"
Q3_DATE = "1995-03-15"
Q3_META_KEY = f"q3:materialized:{Q3_MKTSEGMENT}:{Q3_DATE}:meta"
Q3_ROWS_KEY = f"q3:materialized:{Q3_MKTSEGMENT}:{Q3_DATE}:rows"
Q3_ROW_KEYS_KEY = f"q3:materialized:{Q3_MKTSEGMENT}:{Q3_DATE}:row_keys"
Q3_REVENUE_BY_ORDER_KEY = f"q3:revenue_by_order:{Q3_MKTSEGMENT}:{Q3_DATE}"
Q3_ELIGIBLE_ORDERS_KEY = f"q3:eligible_orders:{Q3_MKTSEGMENT}:{Q3_DATE}"
Q3_ELIGIBLE_ORDERS_BY_DATE_KEY = (
    f"q3:eligible_orders_by_date:{Q3_MKTSEGMENT}:{Q3_DATE}"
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


def clear_materialized_q3():
    old_row_keys = list(r.smembers(Q3_ROW_KEYS_KEY))
    keys_to_delete = old_row_keys + [
        Q3_META_KEY,
        Q3_ROWS_KEY,
        Q3_ROW_KEYS_KEY,
        Q3_REVENUE_BY_ORDER_KEY,
        Q3_ELIGIBLE_ORDERS_KEY,
        Q3_ELIGIBLE_ORDERS_BY_DATE_KEY
    ]
    delete_redis_keys(keys_to_delete)


def import_customers():
    target_customers = set()
    pipe = r.pipeline(transaction=False)
    loaded = 0

    data_file = DATA_DIR / "customer.tbl"
    with data_file.open("r", encoding="utf-8") as file:
        for idx, line in enumerate(file, start=1):
            fields = line.rstrip("\n").split("|")
            if len(fields) < 8:
                continue

            custkey = fields[0]
            name = fields[1]
            address = fields[2]
            nationkey = fields[3]
            phone = fields[4]
            acctbal = float(fields[5])
            mktsegment = fields[6].strip().upper()
            comment = fields[7]

            pipe.hset(
                f"customer:{custkey}",
                mapping={
                    "custkey": custkey,
                    "name": name,
                    "address": address,
                    "nationkey": nationkey,
                    "phone": phone,
                    "acctbal": acctbal,
                    "mktsegment": mktsegment,
                    "comment": comment
                }
            )
            pipe.sadd(f"customer:mktsegment:{mktsegment}", custkey)

            if mktsegment == Q3_MKTSEGMENT:
                target_customers.add(custkey)

            loaded += 1

            if idx % BATCH_SIZE == 0:
                pipe.execute()

            if idx % PROGRESS_INTERVAL == 0:
                print(f"{idx:,} customers processados...")

    pipe.execute()
    return target_customers, loaded


def import_orders(target_customers):
    candidate_orders = {}
    pipe = r.pipeline(transaction=False)
    loaded = 0

    data_file = DATA_DIR / "orders.tbl"
    with data_file.open("r", encoding="utf-8") as file:
        for idx, line in enumerate(file, start=1):
            fields = line.rstrip("\n").split("|")
            if len(fields) < 9:
                continue

            orderkey = fields[0]
            custkey = fields[1]
            orderstatus = fields[2]
            totalprice = float(fields[3])
            orderdate = fields[4]
            orderpriority = fields[5]
            clerk = fields[6]
            shippriority = int(fields[7])
            comment = fields[8]

            if custkey not in target_customers or orderdate >= Q3_DATE:
                continue

            candidate_orders[orderkey] = {
                "l_orderkey": int(orderkey),
                "o_orderdate": orderdate,
                "o_shippriority": shippriority
            }

            pipe.hset(
                f"orders:{orderkey}",
                mapping={
                    "orderkey": orderkey,
                    "custkey": custkey,
                    "orderstatus": orderstatus,
                    "totalprice": totalprice,
                    "orderdate": orderdate,
                    "orderpriority": orderpriority,
                    "clerk": clerk,
                    "shippriority": shippriority,
                    "comment": comment,
                    "q3_candidate": "1"
                }
            )
            pipe.sadd(Q3_ELIGIBLE_ORDERS_KEY, orderkey)
            pipe.zadd(
                Q3_ELIGIBLE_ORDERS_BY_DATE_KEY,
                {orderkey: int(orderdate.replace("-", ""))}
            )

            loaded += 1

            if idx % BATCH_SIZE == 0:
                pipe.execute()

            if idx % PROGRESS_INTERVAL == 0:
                print(f"{idx:,} orders processados...")

    pipe.execute()
    return candidate_orders, loaded


def import_lineitems(candidate_orders):
    revenue_by_order = defaultdict(float)
    qualifying_lineitems = 0

    data_file = DATA_DIR / "lineitem.tbl"
    with data_file.open("r", encoding="utf-8") as file:
        for idx, line in enumerate(file, start=1):
            fields = line.rstrip("\n").split("|")
            if len(fields) < 16:
                continue

            orderkey = fields[0]
            shipdate = fields[10]

            if orderkey not in candidate_orders or shipdate <= Q3_DATE:
                continue

            extendedprice = float(fields[5])
            discount = float(fields[6])
            revenue_by_order[orderkey] += extendedprice * (1 - discount)
            qualifying_lineitems += 1

            if idx % PROGRESS_INTERVAL == 0:
                print(f"{idx:,} lineitems processados...")

    for chunk in chunk_items(revenue_by_order, BATCH_SIZE):
        r.hset(Q3_REVENUE_BY_ORDER_KEY, mapping=chunk)

    return revenue_by_order, qualifying_lineitems


def materialize_q3_rows(candidate_orders, revenue_by_order):
    rows = []

    for orderkey, revenue in revenue_by_order.items():
        order = candidate_orders[orderkey]
        rows.append(
            {
                "l_orderkey": order["l_orderkey"],
                "revenue": revenue,
                "o_orderdate": order["o_orderdate"],
                "o_shippriority": order["o_shippriority"]
            }
        )

    rows.sort(
        key=lambda row: (
            -row["revenue"],
            row["o_orderdate"],
            row["l_orderkey"]
        )
    )

    materialized_rows = rows
    pipe = r.pipeline(transaction=False)

    pipe.hset(
        Q3_META_KEY,
        mapping={
            "mktsegment": Q3_MKTSEGMENT,
            "date": Q3_DATE,
            "total_rows": len(rows),
            "materialized_rows": len(materialized_rows)
        }
    )

    for row in materialized_rows:
        row_key = (
            f"q3:materialized:{Q3_MKTSEGMENT}:{Q3_DATE}:"
            f"row:{row['l_orderkey']}"
        )
        pipe.hset(row_key, mapping=row)
        pipe.rpush(Q3_ROWS_KEY, row_key)
        pipe.sadd(Q3_ROW_KEYS_KEY, row_key)

    pipe.execute()
    return len(rows), len(materialized_rows)


def main():
    start_time = perf_counter()
    clear_materialized_q3()

    target_customers, customer_count = import_customers()
    candidate_orders, order_count = import_orders(target_customers)
    revenue_by_order, qualifying_lineitems = import_lineitems(candidate_orders)
    total_rows, materialized_rows = materialize_q3_rows(
        candidate_orders,
        revenue_by_order
    )

    elapsed_time = perf_counter() - start_time

    print("Importacao da Query 3 finalizada.")
    print(f"Customers carregados: {customer_count}")
    print(f"Customers alvo da Q3: {len(target_customers)}")
    print(f"Orders candidatas da Q3: {order_count}")
    print(f"Lineitems qualificadas da Q3: {qualifying_lineitems}")
    print(f"Linhas finais da Q3: {total_rows}")
    print(f"Linhas materializadas para leitura: {materialized_rows}")
    print(f"Tempo de execucao: {elapsed_time:.6f} segundos")


if __name__ == "__main__":
    main()
