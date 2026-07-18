"""
1_extrair.py
------------
Fase 1 do pipeline: Extração e camada Raw.

O que este script faz:
  1) Baixa o .zip do Google Drive (usando o DRIVE_FILE_ID do config.py);
  2) Extrai os 4 CSVs para a pasta data/;
  3) Lê cada CSV em blocos (chunks) e carrega na respectiva tabela Raw,
     SEM alterar o conteúdo (tudo é gravado como texto/VARCHAR);
  4) É idempotente: faz TRUNCATE na tabela Raw antes de carregar
     (rodar o script várias vezes não duplica registros);
  5) É resiliente: cada etapa crítica roda dentro de try/except,
     com mensagens de erro claras.

Como executar:
    python 1_extrair.py
"""

import zipfile
from pathlib import Path

import gdown
import pandas as pd

from config import ARQUIVOS, CSV_ENCODING, CSV_SEPARADOR, DRIVE_FILE_ID, PASTA_DADOS, TAMANHO_BLOCO
from banco import conectar, executar, inserir_em_lote


# ---------------------------------------------------------------------------
# Mapeamento: coluna oficial do CSV do Portal da Transparência -> coluna Raw
#
# IMPORTANTE: confira estes nomes contra o cabeçalho real dos seus CSVs
# (abra o arquivo e olhe a primeira linha) e ajuste aqui se necessário.
# Qualquer coluna do CSV que não estiver neste dicionário é ignorada.
# ---------------------------------------------------------------------------
MAPA_COLUNAS = {
    "viagem": {
        "Identificador do processo de viagem": "id_viagem",
        "Número da Proposta (PCDP)": "num_proposta",
        "Situação": "situacao",
        "Viagem Urgente": "viagem_urgente",
        "Justificativa Urgência Viagem": "justificativa_urgencia",
        "Código do órgão superior": "cod_orgao_superior",
        "Nome do órgão superior": "nome_orgao_superior",
        "Código órgão solicitante": "cod_orgao_solicitante",
        "Nome órgão solicitante": "nome_orgao_solicitante",
        "CPF viajante": "cpf_viajante",
        "Nome": "nome_viajante",
        "Cargo": "cargo",
        "Função": "funcao",
        "Descrição Função": "descricao_funcao",
        "Período - Data de início": "data_inicio",
        "Período - Data de fim": "data_fim",
        "Destinos": "destinos",
        "Motivo": "motivo",
        "Valor diárias": "valor_diarias",
        "Valor passagens": "valor_passagens",
        "Valor devolução": "valor_devolucao",
        "Valor outros gastos": "valor_outros_gastos",
    },
    "pagamento": {
        "Identificador do processo de viagem": "id_viagem",
        "Número da Proposta (PCDP)": "num_proposta",
        "Código do órgão superior": "cod_orgao_superior",
        "Nome do órgão superior": "nome_orgao_superior",
        "Codigo do órgão pagador": "cod_orgao_pagador",
        "Nome do órgao pagador": "nome_orgao_pagador",
        "Código da unidade gestora pagadora": "cod_ug_pagadora",
        "Nome da unidade gestora pagadora": "nome_ug_pagadora",
        "Tipo de pagamento": "tipo_pagamento",
        "Valor": "valor",
    },
    "passagem": {
        "Identificador do processo de viagem": "id_viagem",
        "Número da Proposta (PCDP)": "num_proposta",
        "Meio de transporte": "meio_transporte",
        "País - Origem ida": "pais_origem_ida",
        "UF - Origem ida": "uf_origem_ida",
        "Cidade - Origem ida": "cidade_origem_ida",
        "País - Destino ida": "pais_destino_ida",
        "UF - Destino ida": "uf_destino_ida",
        "Cidade - Destino ida": "cidade_destino_ida",
        "País - Origem volta": "pais_origem_volta",
        "UF - Origem volta": "uf_origem_volta",
        "Cidade - Origem volta": "cidade_origem_volta",
        "Pais - Destino volta": "pais_destino_volta",
        "UF - Destino volta": "uf_destino_volta",
        "Cidade - Destino volta": "cidade_destino_volta",
        "Valor da passagem": "valor_passagem",
        "Taxa de serviço": "taxa_servico",
        "Data da emissão/compra": "data_emissao",
        "Hora da emissão/compra": "hora_emissao",
    },
    "trecho": {
        "Identificador do processo de viagem": "id_viagem",
        "Número da Proposta (PCDP)": "num_proposta",
        "Sequência Trecho": "sequencia_trecho",
        "Origem - Data": "origem_data",
        "Origem - País": "origem_pais",
        "Origem - UF": "origem_uf",
        "Origem - Cidade": "origem_cidade",
        "Destino - Data": "destino_data",
        "Destino - País": "destino_pais",
        "Destino - UF": "destino_uf",
        "Destino - Cidade": "destino_cidade",
        "Meio de transporte": "meio_transporte",
        "Número Diárias": "numero_diarias",
        "Missao?": "missao",
    },
}


# ---------------------------------------------------------------------------
# 1) Download do .zip no Google Drive
# ---------------------------------------------------------------------------
def baixar_zip_do_drive(file_id, destino):
    """
    Baixa um arquivo público do Google Drive a partir do seu file_id.

    Usa a biblioteca 'gdown', que já sabe lidar com a página de aviso que o
    Drive mostra para arquivos grandes ("não foi possível verificar vírus").
    Uma tentativa manual com requests + cookie de confirmação não é mais
    suficiente: o Drive mudou esse fluxo e passou a exigir um token (uuid)
    obtido a partir do HTML da própria página de aviso, o que o gdown resolve.
    """
    try:
        destino.parent.mkdir(parents=True, exist_ok=True)
        caminho_baixado = gdown.download(id=file_id, output=str(destino), quiet=False)

        if not caminho_baixado or not destino.exists():
            raise RuntimeError(
                "O gdown não conseguiu baixar o arquivo. Confira se o "
                "DRIVE_FILE_ID está correto e se o arquivo está "
                "compartilhado como 'Qualquer pessoa com o link'."
            )

        if not zipfile.is_zipfile(destino):
            raise RuntimeError(
                f"O arquivo baixado em '{destino}' não é um .zip válido. "
                "Isso costuma acontecer quando o Drive devolveu uma página "
                "HTML de aviso em vez do arquivo (permissão de "
                "compartilhamento incorreta, ou o file_id aponta para uma "
                "pasta e não para um arquivo)."
            )

        print(f"[ok] .zip baixado em: {destino}")

    except Exception as erro:
        raise RuntimeError(f"Falha ao baixar o .zip do Google Drive: {erro}")


# ---------------------------------------------------------------------------
# 2) Extração do .zip
# ---------------------------------------------------------------------------
def extrair_zip(caminho_zip, pasta_destino):
    """
    Extrai todo o conteúdo do .zip para a pasta_destino.
    Alguns downloads do Drive vêm com um .zip dentro de outro .zip
    (ex.: data.zip -> data/viagens_2025_6meses.zip -> CSVs); então,
    após extrair, se sobrar algum .zip solto na pasta, extrai também.
    """
    try:
        with zipfile.ZipFile(caminho_zip, "r") as zip_ref:
            zip_ref.extractall(pasta_destino)
        print(f"[ok] .zip extraído em: {pasta_destino}")
    except zipfile.BadZipFile as erro:
        raise RuntimeError(f"O arquivo baixado não é um .zip válido: {erro}")

    # trata zip aninhado (um .zip dentro do outro)
    for zip_interno in pasta_destino.rglob("*.zip"):
        if zip_interno == caminho_zip:
            continue
        try:
            with zipfile.ZipFile(zip_interno, "r") as zip_ref:
                zip_ref.extractall(pasta_destino)
            print(f"[ok] zip aninhado extraído: {zip_interno.name}")
        except zipfile.BadZipFile:
            pass  # não era um zip aninhado válido, ignora


# ---------------------------------------------------------------------------
# 3) Carga de um CSV em blocos para a tabela Raw
# ---------------------------------------------------------------------------
def carregar_csv_para_raw(conexao, caminho_csv, tabela_raw, mapa_colunas):
    """
    Lê o CSV em blocos (chunksize) e insere cada bloco na tabela Raw,
    sem alterar o conteúdo (tudo tratado como texto).
    """
    if not caminho_csv.exists():
        raise FileNotFoundError(f"CSV não encontrado: {caminho_csv}")

    colunas_csv = list(mapa_colunas.keys())
    colunas_raw = list(mapa_colunas.values())

    sql_insert = (
        f"INSERT INTO {tabela_raw} ({', '.join(colunas_raw)}) "
        f"VALUES ({', '.join(['%s'] * len(colunas_raw))})"
    )

    total_linhas = 0
    leitor = pd.read_csv(
        caminho_csv,
        sep=CSV_SEPARADOR,
        encoding=CSV_ENCODING,
        dtype=str,
        keep_default_na=False,
        chunksize=TAMANHO_BLOCO,
    )

    for bloco in leitor:
        # alguns CSVs do Portal da Transparência trazem espaços a mais no
        # cabeçalho (ex.: "Identificador do processo de viagem " no Trecho)
        bloco.columns = bloco.columns.str.strip()

        # mantém apenas as colunas mapeadas e na ordem esperada
        colunas_presentes = [c for c in colunas_csv if c in bloco.columns]
        bloco = bloco[colunas_presentes]

        linhas = [tuple(linha) for linha in bloco.itertuples(index=False, name=None)]
        inserir_em_lote(conexao, sql_insert, linhas)
        total_linhas += len(linhas)
        print(f"    ... {total_linhas} linhas carregadas em {tabela_raw}")

    print(f"[ok] {tabela_raw}: {total_linhas} linhas carregadas no total.")


# ---------------------------------------------------------------------------
# Execução principal
# ---------------------------------------------------------------------------
def main():
    caminho_zip = PASTA_DADOS / "viagens.zip"

    print("== Fase 1: Extração e camada Raw ==")

    # 1) Download (pula se o .zip já existir, mas sempre pode forçar apagando a pasta data/)
    try:
        if not caminho_zip.exists():
            baixar_zip_do_drive(DRIVE_FILE_ID, caminho_zip)
        else:
            print(f"[info] .zip já existe em {caminho_zip}, pulando download.")
    except RuntimeError as erro:
        print(f"[erro] {erro}")
        return

    # 2) Extração
    try:
        extrair_zip(caminho_zip, PASTA_DADOS)
    except RuntimeError as erro:
        print(f"[erro] {erro}")
        return

    # 3) Carga na Raw (idempotente: TRUNCATE antes de carregar)
    try:
        conexao = conectar()
    except RuntimeError as erro:
        print(f"[erro] {erro}")
        return

    try:
        for chave, info in ARQUIVOS.items():
            encontrados = list(PASTA_DADOS.rglob(info["csv"]))
            caminho_csv = encontrados[0] if encontrados else PASTA_DADOS / info["csv"]
            tabela_raw = info["tabela_raw"]
            mapa_colunas = MAPA_COLUNAS[chave]

            print(f"\n-- Carregando {info['csv']} -> {tabela_raw} --")
            try:
                executar(conexao, f"TRUNCATE TABLE {tabela_raw}")
                carregar_csv_para_raw(conexao, caminho_csv, tabela_raw, mapa_colunas)
            except FileNotFoundError as erro:
                print(f"[erro] {erro}")
            except Exception as erro:
                print(f"[erro] Falha ao carregar {tabela_raw}: {erro}")

    finally:
        conexao.close()
        print("\n[ok] Conexão encerrada.")


if __name__ == "__main__":
    main()