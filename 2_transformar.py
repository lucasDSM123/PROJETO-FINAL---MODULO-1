"""
2_transformar.py
----------------
Fase 2 do pipeline: Transformação e camada Silver.

O que este script faz:
  1) Lê cada tabela Raw (tudo em texto) em blocos;
  2) Converte os tipos: valores em texto com vírgula decimal -> DECIMAL,
     datas DD/MM/AAAA (texto) -> DATE;
  3) Calcula, em silver_viagem:
       valor_total  = valor_diarias + valor_passagens + valor_devolucao
                       + valor_outros_gastos
       duracao_dias = (data_fim - data_inicio) + 1 dia (inclusive)
  4) Respeita a integridade referencial: linhas de pagamento/passagem/trecho
     cujo id_viagem não exista em silver_viagem são descartadas (órfãs) e
     contadas no log, em vez de gerar erro de FK;
  5) É idempotente: dá TRUNCATE nas 4 tabelas Silver antes de carregar
     (a ordem de carga é sempre viagem -> pagamento/passagem/trecho, pois
     as demais dependem da FK para silver_viagem);
  6) É resiliente: cada etapa roda dentro de try/except.

Como executar:
    python 2_transformar.py
"""

from datetime import datetime

import pandas as pd

from config import TAMANHO_BLOCO
from banco import conectar, executar, inserir_em_lote


# ---------------------------------------------------------------------------
# Funções de conversão de texto -> tipo
# ---------------------------------------------------------------------------
VALORES_NULOS = {"", "sem informação", "n/a", "-", "null", "none", "nan"}


def texto_ou_none(valor):
    """Limpa espaços e trata valores 'vazios' (ex.: 'Sem informação') como None."""
    if valor is None:
        return None
    texto = str(valor).strip()
    if texto.lower() in VALORES_NULOS:
        return None
    return texto


def converter_valor(valor):
    """Converte texto '1.234,56' / '1234,56' (padrão BR) para float."""
    texto = texto_ou_none(valor)
    if texto is None:
        return None
    try:
        texto_normalizado = texto.replace(".", "").replace(",", ".")
        return float(texto_normalizado)
    except ValueError:
        return None


def converter_data(valor):
    """Converte texto 'DD/MM/AAAA' para date. Retorna None se vazio/inválido."""
    texto = texto_ou_none(valor)
    if texto is None:
        return None
    try:
        return datetime.strptime(texto, "%d/%m/%Y").date()
    except ValueError:
        return None


def converter_inteiro(valor):
    """Converte texto numérico (ex.: '3', '3,0') para int."""
    texto = texto_ou_none(valor)
    if texto is None:
        return None
    try:
        return int(float(texto.replace(",", ".")))
    except ValueError:
        return None


# ---------------------------------------------------------------------------
# Funções auxiliares de leitura/carga
# ---------------------------------------------------------------------------
def ler_tabela(conexao, tabela):
    """
    Lê a tabela inteira em um único DataFrame.

    Importante: NÃO usar chunksize aqui. Com mysql-connector-python (conexão
    "crua", sem SQLAlchemy), o cursor de um read_sql com chunksize fica
    parcialmente aberto entre os blocos; se outra query (o nosso INSERT de
    cada lote) rodar na mesma conexão antes do cursor ser todo consumido,
    o MySQL recusa com "Unread result found". Lendo a tabela inteira de uma
    vez, o cursor de leitura é fechado antes de qualquer INSERT começar.
    """
    return pd.read_sql(f"SELECT * FROM {tabela}", conexao)


def inserir_em_lotes(conexao, sql_insert, linhas, tamanho_bloco, rotulo):
    """Insere 'linhas' em blocos de tamanho_bloco, imprimindo o progresso."""
    total = 0
    for inicio in range(0, len(linhas), tamanho_bloco):
        lote = linhas[inicio: inicio + tamanho_bloco]
        inserir_em_lote(conexao, sql_insert, lote)
        total += len(lote)
        print(f"    ... {total} {rotulo} carregadas")
    return total


# ---------------------------------------------------------------------------
# Transformações por tabela
# ---------------------------------------------------------------------------
def transformar_viagem(conexao):
    print("\n-- Transformando raw_viagem -> silver_viagem --")

    sql_insert = (
        "INSERT IGNORE INTO silver_viagem "
        "(id_viagem, num_proposta, situacao, viagem_urgente, cod_orgao_superior, "
        "nome_orgao_superior, nome_viajante, cargo, data_inicio, data_fim, "
        "destinos, motivo, valor_diarias, valor_passagens, valor_devolucao, "
        "valor_outros_gastos, valor_total, duracao_dias) "
        "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)"
    )

    df = ler_tabela(conexao, "raw_viagem")
    linhas = []
    total_descartadas = 0

    for r in df.itertuples(index=False):
        id_viagem = texto_ou_none(r.id_viagem)
        nome_orgao_superior = texto_ou_none(r.nome_orgao_superior)

        # id_viagem é PK (NOT NULL) e nome_orgao_superior tem NOT NULL
        # na Silver: sem esses dois campos, a linha não pode ser gravada.
        if id_viagem is None or nome_orgao_superior is None:
            total_descartadas += 1
            continue

        data_inicio = converter_data(r.data_inicio)
        data_fim = converter_data(r.data_fim)

        valor_diarias = converter_valor(r.valor_diarias) or 0
        valor_passagens = converter_valor(r.valor_passagens) or 0
        valor_devolucao = converter_valor(r.valor_devolucao) or 0
        valor_outros_gastos = converter_valor(r.valor_outros_gastos) or 0
        valor_total = valor_diarias + valor_passagens + valor_devolucao + valor_outros_gastos

        duracao_dias = None
        if data_inicio is not None and data_fim is not None:
            duracao_dias = (data_fim - data_inicio).days + 1

        linhas.append((
            id_viagem,
            texto_ou_none(r.num_proposta),
            texto_ou_none(r.situacao),
            texto_ou_none(r.viagem_urgente),
            texto_ou_none(r.cod_orgao_superior),
            nome_orgao_superior,
            texto_ou_none(r.nome_viajante),
            texto_ou_none(r.cargo),
            data_inicio,
            data_fim,
            texto_ou_none(r.destinos),
            texto_ou_none(r.motivo),
            valor_diarias,
            valor_passagens,
            valor_devolucao,
            valor_outros_gastos,
            valor_total,
            duracao_dias,
        ))

    total_carregadas = inserir_em_lotes(conexao, sql_insert, linhas, TAMANHO_BLOCO, "viagens")
    print(
        f"[ok] silver_viagem: {total_carregadas} linhas carregadas, "
        f"{total_descartadas} descartadas (id_viagem ou nome_orgao_superior vazio)."
    )


def obter_ids_viagem_validos(conexao):
    """Retorna o conjunto de id_viagem já existentes em silver_viagem."""
    cursor = conexao.cursor()
    cursor.execute("SELECT id_viagem FROM silver_viagem")
    ids_validos = {linha[0] for linha in cursor.fetchall()}
    cursor.close()
    return ids_validos


def transformar_pagamento(conexao, ids_viagem_validos):
    print("\n-- Transformando raw_pagamento -> silver_pagamento --")

    sql_insert = (
        "INSERT INTO silver_pagamento "
        "(id_viagem, num_proposta, nome_orgao_pagador, nome_ug_pagadora, "
        "tipo_pagamento, valor) VALUES (%s,%s,%s,%s,%s,%s)"
    )

    df = ler_tabela(conexao, "raw_pagamento")
    linhas = []
    total_orfas = 0

    for r in df.itertuples(index=False):
        id_viagem = texto_ou_none(r.id_viagem)
        tipo_pagamento = texto_ou_none(r.tipo_pagamento)

        if id_viagem is None or id_viagem not in ids_viagem_validos:
            total_orfas += 1
            continue
        if tipo_pagamento is None:  # NOT NULL na Silver
            total_orfas += 1
            continue

        valor = converter_valor(r.valor) or 0

        linhas.append((
            id_viagem,
            texto_ou_none(r.num_proposta),
            texto_ou_none(r.nome_orgao_pagador),
            texto_ou_none(r.nome_ug_pagadora),
            tipo_pagamento,
            valor,
        ))

    total_carregadas = inserir_em_lotes(conexao, sql_insert, linhas, TAMANHO_BLOCO, "pagamentos")
    print(
        f"[ok] silver_pagamento: {total_carregadas} linhas carregadas, "
        f"{total_orfas} descartadas (id_viagem órfão ou tipo_pagamento vazio)."
    )


def transformar_passagem(conexao, ids_viagem_validos):
    print("\n-- Transformando raw_passagem -> silver_passagem --")

    sql_insert = (
        "INSERT INTO silver_passagem "
        "(id_viagem, meio_transporte, pais_origem_ida, uf_origem_ida, "
        "cidade_origem_ida, pais_destino_ida, uf_destino_ida, cidade_destino_ida, "
        "valor_passagem, taxa_servico, data_emissao) "
        "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)"
    )

    df = ler_tabela(conexao, "raw_passagem")
    linhas = []
    total_orfas = 0

    for r in df.itertuples(index=False):
        id_viagem = texto_ou_none(r.id_viagem)

        if id_viagem is None or id_viagem not in ids_viagem_validos:
            total_orfas += 1
            continue

        valor_passagem = converter_valor(r.valor_passagem) or 0
        taxa_servico = converter_valor(r.taxa_servico) or 0
        data_emissao = converter_data(r.data_emissao)

        linhas.append((
            id_viagem,
            texto_ou_none(r.meio_transporte),
            texto_ou_none(r.pais_origem_ida),
            texto_ou_none(r.uf_origem_ida),
            texto_ou_none(r.cidade_origem_ida),
            texto_ou_none(r.pais_destino_ida),
            texto_ou_none(r.uf_destino_ida),
            texto_ou_none(r.cidade_destino_ida),
            valor_passagem,
            taxa_servico,
            data_emissao,
        ))

    total_carregadas = inserir_em_lotes(conexao, sql_insert, linhas, TAMANHO_BLOCO, "passagens")
    print(
        f"[ok] silver_passagem: {total_carregadas} linhas carregadas, "
        f"{total_orfas} descartadas (id_viagem órfão)."
    )


def transformar_trecho(conexao, ids_viagem_validos):
    print("\n-- Transformando raw_trecho -> silver_trecho --")

    sql_insert = (
        "INSERT IGNORE INTO silver_trecho "
        "(id_viagem, sequencia_trecho, origem_data, origem_uf, origem_cidade, "
        "destino_data, destino_uf, destino_cidade, meio_transporte, numero_diarias) "
        "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)"
    )

    df = ler_tabela(conexao, "raw_trecho")
    linhas = []
    total_orfas = 0

    for r in df.itertuples(index=False):
        id_viagem = texto_ou_none(r.id_viagem)

        if id_viagem is None or id_viagem not in ids_viagem_validos:
            total_orfas += 1
            continue

        numero_diarias = converter_valor(r.numero_diarias) or 0

        linhas.append((
            id_viagem,
            converter_inteiro(r.sequencia_trecho),
            converter_data(r.origem_data),
            texto_ou_none(r.origem_uf),
            texto_ou_none(r.origem_cidade),
            converter_data(r.destino_data),
            texto_ou_none(r.destino_uf),
            texto_ou_none(r.destino_cidade),
            texto_ou_none(r.meio_transporte),
            numero_diarias,
        ))

    # INSERT IGNORE: silver_trecho tem UNIQUE(id_viagem, sequencia_trecho);
    # linhas duplicadas dessa combinação são ignoradas em vez de gerar erro.
    total_carregadas = inserir_em_lotes(conexao, sql_insert, linhas, TAMANHO_BLOCO, "trechos")
    print(
        f"[ok] silver_trecho: {total_carregadas} linhas carregadas, "
        f"{total_orfas} descartadas (id_viagem órfão)."
    )


# ---------------------------------------------------------------------------
# Execução principal
# ---------------------------------------------------------------------------
def main():
    print("== Fase 2: Transformação e camada Silver ==")

    try:
        conexao = conectar()
    except RuntimeError as erro:
        print(f"[erro] {erro}")
        return

    try:
        # Idempotente: limpa as 4 tabelas Silver antes de recarregar.
        # Desliga a checagem de FK temporariamente só para o TRUNCATE, pois
        # o MySQL não permite truncar uma tabela referenciada por FK mesmo
        # que ela já esteja vazia.
        try:
            executar(conexao, "SET FOREIGN_KEY_CHECKS = 0")
            for tabela in ("silver_trecho", "silver_passagem", "silver_pagamento", "silver_viagem"):
                executar(conexao, f"TRUNCATE TABLE {tabela}")
        finally:
            executar(conexao, "SET FOREIGN_KEY_CHECKS = 1")

        # 1) silver_viagem primeiro (tabela "pai")
        try:
            transformar_viagem(conexao)
        except Exception as erro:
            print(f"[erro] Falha ao transformar silver_viagem: {erro}")
            return  # sem viagem carregada, não faz sentido seguir

        ids_viagem_validos = obter_ids_viagem_validos(conexao)

        # 2) tabelas "filhas", na ordem que preferir
        for nome, funcao in (
            ("silver_pagamento", transformar_pagamento),
            ("silver_passagem", transformar_passagem),
            ("silver_trecho", transformar_trecho),
        ):
            try:
                funcao(conexao, ids_viagem_validos)
            except Exception as erro:
                print(f"[erro] Falha ao transformar {nome}: {erro}")

    finally:
        conexao.close()
        print("\n[ok] Conexão encerrada.")


if __name__ == "__main__":
    main()