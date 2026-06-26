import builtins
import re
import runpy
from pathlib import Path
from statistics import fmean


QUERY_PATH = Path(__file__).resolve().parents[1] / "queries" / "query1.py"
RUNS = 10
ITEMS_RE = re.compile(r"Itens encontrados:\s*(\d+)")
TIME_RE = re.compile(r"Tempo de execucao:\s*([0-9.]+)\s*segundos")


def execute_query():
    captured = {
        "items_found": None,
        "elapsed_time": None
    }
    original_print = builtins.print

    def capture_print(*args, **kwargs):
        if not args:
            return

        message = " ".join(str(arg) for arg in args)

        items_match = ITEMS_RE.fullmatch(message)
        if items_match:
            captured["items_found"] = int(items_match.group(1))
            return

        time_match = TIME_RE.fullmatch(message)
        if time_match:
            captured["elapsed_time"] = float(time_match.group(1))

    builtins.print = capture_print
    try:
        runpy.run_path(str(QUERY_PATH), run_name="__main__")
    finally:
        builtins.print = original_print

    if captured["items_found"] is None or captured["elapsed_time"] is None:
        raise RuntimeError("Nao foi possivel capturar os resultados da query 1.")

    return captured


def main():
    items_found_runs = []
    elapsed_time_runs = []

    for run_number in range(1, RUNS + 1):
        result = execute_query()
        items_found_runs.append(result["items_found"])
        elapsed_time_runs.append(result["elapsed_time"])

        print(
            f"Execucao {run_number}: "
            f"itens={result['items_found']} "
            f"tempo={result['elapsed_time']:.6f}s"
        )

    print(f"Media de itens encontrados: {fmean(items_found_runs):.2f}")
    print(f"Media de tempo de execucao: {fmean(elapsed_time_runs):.6f} segundos")


if __name__ == "__main__":
    main()
