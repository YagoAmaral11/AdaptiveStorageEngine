"""Compara uma saída JSONL produzida pelo engine com a resposta esperada."""

from __future__ import annotations

import json
import sys
from pathlib import Path


def read_jsonl(path: Path) -> list[dict]:
    rows: list[dict] = []
    for number, raw_line in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
        if not raw_line.strip():
            continue
        try:
            value = json.loads(raw_line)
        except json.JSONDecodeError as exc:
            raise ValueError(f"{path}:{number}: JSON inválido: {exc.msg}") from exc
        if not isinstance(value, dict):
            raise ValueError(f"{path}:{number}: cada linha deve ser um objeto JSON")
        rows.append(value)
    return rows


def main() -> int:
    if len(sys.argv) != 3:
        print("Uso: python scripts/check_results.py ESPERADO.jsonl RESULTADO.jsonl")
        return 2

    expected_path, actual_path = (Path(argument) for argument in sys.argv[1:])
    try:
        expected = read_jsonl(expected_path)
        actual = read_jsonl(actual_path)
    except (OSError, ValueError) as exc:
        print(f"ERRO: {exc}")
        return 2

    if len(expected) != len(actual):
        print(f"FALHOU: esperado {len(expected)} respostas; recebido {len(actual)}.")
        return 1

    for index, (wanted, received) in enumerate(zip(expected, actual), start=1):
        if wanted != received:
            print(f"FALHOU na linha {index}.")
            print(f"  Esperado: {json.dumps(wanted, ensure_ascii=False, sort_keys=True)}")
            print(f"  Recebido: {json.dumps(received, ensure_ascii=False, sort_keys=True)}")
            return 1

    print(f"PASS: {len(expected)} respostas conferidas.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
