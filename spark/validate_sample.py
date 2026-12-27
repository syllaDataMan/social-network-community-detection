"""Vérifie la cohérence du petit réseau d'exemple."""
import csv
from pathlib import Path

DATA = Path(__file__).resolve().parents[1] / "data" / "sample"


def read_rows(filename):
    with (DATA / filename).open(encoding="utf-8", newline="") as file:
        return list(csv.DictReader(file))


def main():
    users = read_rows("users.csv")
    edges = read_rows("edges.csv")
    ids = [row["user_id"].strip() for row in users]
    if not ids or any(not user_id for user_id in ids) or len(set(ids)) != len(ids):
        raise ValueError("Les identifiants doivent être présents et uniques")
    known = set(ids)
    seen = set()
    for edge in edges:
        source, target = edge["source"].strip(), edge["target"].strip()
        if source not in known or target not in known or source == target:
            raise ValueError(f"Relation invalide : {source}, {target}")
        pair = tuple(sorted((source, target)))
        if pair in seen:
            raise ValueError(f"Relation en double : {pair}")
        seen.add(pair)
    print(f"Données valides : {len(ids)} utilisateurs et {len(seen)} relations.")


if __name__ == "__main__":
    main()
