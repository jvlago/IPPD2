#!/usr/bin/env python3
"""
Valida os resultados gerados por Hadoop MapReduce e/ou Spark contra resultados_esperados.txt.
Uso:
  python3 scripts/validar_resultados.py --esperados resultados_esperados.txt --dir-saida /tmp/validacao/spark --consultas Q1,Q2,Q3,Q4,Q5
"""
import argparse
from pathlib import Path


def carregar_esperados(caminho: Path):
    secoes = {}
    atual = None
    for linha in caminho.read_text(encoding="utf-8").splitlines():
        linha = linha.strip()
        if not linha or linha.startswith("# ") or linha.startswith("Base gerada"):
            continue
        if linha.startswith("## "):
            qid = linha.split()[1]  # Q1, Q2, Q3, Q4, Q5
            atual = qid
            secoes[atual] = []
        elif atual:
            secoes[atual].append(linha)
    return secoes


def ler_partes_saida(pasta: Path):
    linhas = []
    if not pasta.exists():
        raise FileNotFoundError(f"Diretório de saída não encontrado: {pasta}")
    for arq in sorted(pasta.iterdir()):
        if arq.is_file() and arq.name.startswith("part-"):
            for l in arq.read_text(encoding="utf-8").splitlines():
                l = l.strip()
                if l:
                    linhas.append(l)
    return linhas


def validar_consulta(qid: str, esperado: list[str], obtido: list[str]) -> tuple[bool, str]:
    if qid == "Q1":
        ok = len(obtido) == 1 and int(obtido[0]) == int(esperado[0])
        return ok, f"esperado={esperado[0]}, obtido={obtido}"

    if qid == "Q5":
        exp_pairs = [(l.split(",")[0], int(l.split(",")[1])) for l in esperado]
        obt_pairs = [(l.split(",")[0], int(l.split(",")[1])) for l in obtido]
        ok = exp_pairs == obt_pairs
        return ok, f"esperado={exp_pairs}, obtido={obt_pairs}"

    # Q2, Q3, Q4: comparação independente da ordenação
    exp_dict = {l.split(",")[0]: int(l.split(",")[1]) for l in esperado}
    obt_dict = {l.split(",")[0]: int(l.split(",")[1]) for l in obtido}
    ok = exp_dict == obt_dict
    if ok:
        return True, f"{len(obt_dict)} chaves conferidas"
    diff_exp = {k: exp_dict[k] for k in exp_dict if obt_dict.get(k) != exp_dict[k]}
    diff_obt = {k: obt_dict[k] for k in obt_dict if exp_dict.get(k) != obt_dict[k]}
    return False, f"divergência: esperado={diff_exp}, obtido={diff_obt}"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--esperados", default="resultados_esperados.txt")
    parser.add_argument("--dir-saida", required=True, help="Diretório contendo subpastas Q1, Q2, ...")
    parser.add_argument("--consultas", default="Q1,Q2,Q3,Q4,Q5")
    args = parser.parse_args()

    esperados = carregar_esperados(Path(args.esperados))
    base_dir = Path(args.dir_saida)
    consultas = [c.strip() for c in args.consultas.split(",") if c.strip()]

    tudo_ok = True
    for qid in consultas:
        obtido = ler_partes_saida(base_dir / qid)
        ok, msg = validar_consulta(qid, esperados[qid], obtido)
        status = "OK" if ok else "FALHA"
        print(f"[{status}] {qid}: {msg}")
        if not ok:
            tudo_ok = False

    if not tudo_ok:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
