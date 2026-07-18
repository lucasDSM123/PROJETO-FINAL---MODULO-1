# Pipeline de Dados — Viagens a Serviço (Portal da Transparência)

Pipeline de dados ponta a ponta (ETL) que transforma os dados brutos e
desorganizados de **Viagens a Serviço** do Portal da Transparência do
Governo Federal em métricas e gráficos confiáveis para tomada de decisão,
seguindo a **Arquitetura Medallion** (Raw → Silver → Gold).

## 1. Problema que resolve

Os dados de viagens a serviço são publicados pelo governo em sua forma
bruta (CSV, texto, sem tipagem, sem integridade referencial garantida).
Este projeto automatiza a extração, limpeza, modelagem e análise desses
dados, respondendo a perguntas de negócio reais, como:

- Quais órgãos mais gastam com viagens?
- Quais destinos têm o maior custo médio por viagem?
- Qual o meio de transporte mais usado?
- Qual órgão pagou mais no total?

## 2. Tecnologias utilizadas

- **Python 3** — extração, transformação e orquestração do pipeline
- **pandas** — leitura e tratamento dos CSVs em blocos
- **MySQL 8** — armazenamento das camadas Raw, Silver e Gold (tabelas e views)
- **mysql-connector-python** — conexão Python ↔ MySQL
- **gdown** — download automatizado do arquivo de dados no Google Drive
- **Jupyter Notebook + matplotlib** — camada Gold, perguntas de negócio e gráficos
- **python-dotenv (manual)** — leitura de credenciais via arquivo `.env`

### Arquitetura (Medallion)

```
Google Drive (.zip)
        │
        ▼
 1_extrair.py  ──────────►  RAW    (raw_viagem, raw_pagamento,
                                     raw_passagem, raw_trecho)
                                     100% VARCHAR, cópia fiel do CSV
        │
        ▼
 2_transformar.py ───────►  SILVER (silver_viagem, silver_pagamento,
                                     silver_passagem, silver_trecho)
                                     tipado, com PK/FK/constraints
        │
        ▼
 3_analise.ipynb ────────►  GOLD   (gold_resumo_viagens + view)
                                     métricas de negócio e gráficos
```

## 3. Como executar

### Pré-requisitos
- Python 3.10+
- MySQL Server 8 rodando localmente (ou acessível pela rede)

### Passo a passo

```bash
# 1. Clonar o repositório e entrar na pasta
git clone <url-do-repositorio>
cd _MySQL

# 2. Criar e ativar um ambiente virtual (opcional, mas recomendado)
python -m venv venv
source venv/bin/activate        # Linux/Mac
venv\Scripts\activate           # Windows

# 3. Instalar as dependências
pip install -r requirements.txt

# 4. Configurar as credenciais
cp .env.example .env
# edite o .env com usuário/senha do seu MySQL

# 5. Criar o banco e as tabelas
mysql -u root -p < 0_criar_banco.sql

# 6. Rodar o pipeline, na ordem
python 1_extrair.py       # baixa o .zip e carrega a camada Raw
python 2_transformar.py   # limpa, tipa e carrega a camada Silver

# 7. Abrir o notebook da camada Gold
jupyter notebook 3_analise.ipynb
```

O pipeline é **idempotente**: pode ser executado várias vezes sem duplicar
dados (cada etapa faz `TRUNCATE`/`DROP` antes de recarregar).

## 4. Melhorias futuras

- Tratar valores como `"Inválido"` em `destino_uf` na camada Silver (hoje
  passam como texto e distorcem métricas de custo médio por destino).
- Agendar a execução do pipeline (ex.: cron, Airflow) para atualização
  periódica automática.
- Adicionar testes automatizados de qualidade de dados (linhas órfãs,
  duplicidade, ranges de valores).
- Expandir a camada Gold para cruzar `silver_passagem` com `silver_trecho`.

## 5. Conclusões e insights

O período analisado (6 meses de 2025) mostra forte concentração de gastos:
o **Ministério da Justiça e Segurança Pública** lidera isoladamente tanto o
custo total de viagens quanto o total pago (~R$ 490 milhões), mais de 3
vezes o valor do segundo colocado (Ministério da Defesa). Os dois valores
muito próximos entre si (custo total x total pago) indicam boa consistência
entre as tabelas `silver_viagem` e `silver_pagamento`.

**Diárias** e **Passagem** dominam o valor médio pago por tipo de
pagamento, como esperado — são os dois componentes centrais de qualquer
viagem a serviço. Nos trechos, o **Veículo Oficial** é o meio de transporte
mais usado, à frente do modal aéreo, sugerindo grande volume de
deslocamentos intraestaduais/metropolitanos. Distrito Federal e São Paulo
concentram os destinos mais frequentes, coerente com o papel de DF como
capital administrativa e SP como polo econômico.

Uma inconsistência identificada durante a análise: o destino `"Inválido"`
aparece com o maior custo médio por viagem, à frente até do Distrito
Federal — evidência de que a coluna `destino_uf` carrega registros mal
preenchidos na fonte original que ainda não são tratados como nulos na
Silver. É um ponto de melhoria mapeado para a próxima iteração do
`2_transformar.py`.
