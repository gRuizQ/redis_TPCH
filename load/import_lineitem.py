import redis
from datetime import datetime
from pathlib import Path

# Conexão com o Redis
r = redis.Redis(
    host='localhost',
    port=6379,
    decode_responses=True
)

BATCH_SIZE = 1000

Q1_LIMIT_DATE = "1998-09-02"
Q1_LIMIT_TIMESTAMP = datetime.strptime(
    Q1_LIMIT_DATE,
    "%Y-%m-%d"
).timestamp()

data_file = Path(__file__).resolve().parents[1] / "data" / "lineitem.tbl"

pipe = r.pipeline(transaction=False)

with data_file.open("r", encoding="utf-8") as file:

    for idx, line in enumerate(file):

        fields = line.strip().split('|')

        if len(fields) < 16:
            continue

        key = f"lineitem:{idx}"

        quantity = float(fields[4])
        extendedprice = float(fields[5])
        discount = float(fields[6])
        tax = float(fields[7])

        returnflag = fields[8]
        linestatus = fields[9]
        shipdate = fields[10]

        ship_timestamp = datetime.strptime(
            shipdate,
            "%Y-%m-%d"
        ).timestamp()

        # ==========================================================
        # 1) HASH principal
        # ==========================================================
        pipe.hset(
            key,
            mapping={
                "orderkey": fields[0],
                "partkey": fields[1],
                "suppkey": fields[2],
                "linenumber": fields[3],
                "quantity": quantity,
                "extendedprice": extendedprice,
                "discount": discount,
                "tax": tax,
                "returnflag": returnflag,
                "linestatus": linestatus,
                "shipdate": shipdate,
                "commitdate": fields[11],
                "receiptdate": fields[12],
                "shipinstruct": fields[13],
                "shipmode": fields[14],
                "comment": fields[15]
            }
        )

        # ==========================================================
        # 2) Índice por shipdate
        # ==========================================================
        pipe.zadd(
            "lineitem_by_shipdate",
            {
                key: ship_timestamp
            }
        )

        # ==========================================================
        # 3) Pré-agregação Q1
        # ==========================================================
        if ship_timestamp <= Q1_LIMIT_TIMESTAMP:

            aggregate_key = (
                f"q1:{returnflag}:{linestatus}"
            )

            pipe.sadd("q1:keys", aggregate_key)

            discounted_price = (
                extendedprice * (1 - discount)
            )

            charge = (
                discounted_price * (1 + tax)
            )

            pipe.hincrbyfloat(
                aggregate_key,
                "sum_qty",
                quantity
            )

            pipe.hincrbyfloat(
                aggregate_key,
                "sum_base_price",
                extendedprice
            )

            pipe.hincrbyfloat(
                aggregate_key,
                "sum_disc_price",
                discounted_price
            )

            pipe.hincrbyfloat(
                aggregate_key,
                "sum_charge",
                charge
            )

            pipe.hincrbyfloat(
                aggregate_key,
                "sum_discount",
                discount
            )

            pipe.hincrby(
                aggregate_key,
                "count_order",
                1
            )

        # ==========================================================
        # Executa o lote
        # ==========================================================
        if idx % BATCH_SIZE == 0 and idx > 0:
            pipe.execute()

        if idx % 100000 == 0:
            print(f"{idx:,} registros processados...")

# executa os comandos restantes
pipe.execute()

print("Importação finalizada.")
