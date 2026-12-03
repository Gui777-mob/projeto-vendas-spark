# %% [markdown]
# # Plataforma de Vendas com Apache Kafka e Apache Spark (PySpark)
#
# **Arquitetura Ponta a Ponta (Batch + Structured Streaming + Analytics + Benchmarks + Testes Automatizados)**
#
# ```
# [produtor_vendas.py] ---> Tópico Kafka: vendas (localhost:9094)
#                                   |
#        +--------------------------+--------------------------+
#        | (Leitura Batch)                                     | (Structured Streaming)
#        v                                                     v
#  [Etapa 0: Diagnóstico]                            [Etapa 2: Painel Tempo Real]
#        |                                             - Schema + Limpeza + Filtro 'pago'
#        v                                             - Watermark (2 hours) + Dedup
#  [Etapa 1: Ingestão e Limpeza]                       - Janela de 1h x Categoria x Canal
#   - Quarentena (./output/quarentena_vendas)          - Checkpoint + Memory Sink
#   - Dedup por id_evento + Filtro status='pago'               |
#   - Broadcast Join c/ catalogo_produtos.csv                  |
#   - Escrita Parquet particionada por data_venda              |
#        |                                                     |
#        v                                                     v
#  [Etapa 3: 4 Relatórios Históricos] ---> [Etapa 4: Consistência Batch vs Stream + Benchmarks]
#                                                              |
#                                                              v
#                                          [Etapa 5: Suíte Automatizada de Testes (assert)]
# ```
#
# > **Dica de ambiente Docker:** Caso `docker compose up -d` acuse conflito de nome com containers antigos (`kafka-spark` / `kafka-ui-spark`), remova os antigos com `docker rm -f kafka-spark kafka-ui-spark` antes de subir novamente.

# %%
# ==============================================================================
# CONFIGURAÇÃO INICIAL, CAMINHOS RELATIVOS, LIMPEZA OPCIONAL E SESSÃO SPARK
# ==============================================================================
import os
import shutil
import socket
import statistics
import subprocess
import sys
import time
from decimal import Decimal
from pathlib import Path

import pyspark
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

# --- Parâmetros de execução (apenas caminhos relativos) ---
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9094")
KAFKA_TOPIC = "vendas"

PATH_CATALOGO = Path("./dados/catalogo_produtos.csv")
PATH_PARQUET_VENDAS = Path("./output/vendas_parquet")
PATH_PARQUET_QUARENTENA = Path("./output/quarentena_vendas")
PATH_PARQUET_SEM_PARTICAO = Path("./output/vendas_parquet_sem_particao")
PATH_CHECKPOINT_STREAM = Path("./checkpoints/painel_streaming")
PATH_PRODUTOR = Path("./produtor_vendas.py")

# Flags para facilitar execução limpa ("Run All") pelo avaliador do zero
LIMPAR_ARTEFATOS_LOCAIS = True          # Remove ./output e ./checkpoints antes de iniciar
AUTO_POPULAR_SE_TOPICO_VAZIO = True     # Publica eventos automaticamente caso o tópico esteja vazio
RECRIAR_TOPICO_KAFKA = False            # Se True, apaga e recria o tópico 'vendas' antes de publicar
QTD_EVENTOS_SE_VAZIO = 300_000          # Volume padrão do produtor_vendas.py
SEED_PRODUTOR = 42

# 1. Limpeza opcional de diretórios locais para reexecução idempotente do zero
if LIMPAR_ARTEFATOS_LOCAIS:
    for pasta in [Path("./output"), Path("./checkpoints")]:
        if pasta.exists():
            shutil.rmtree(pasta)
            print(f"[LIMPEZA] Diretório removido: {pasta}")

# 2. Verificação de conectividade com o broker Kafka e carga automática opcional
def verificar_porta_kafka(bootstrap: str, timeout: float = 3.0) -> bool:
    host, port_str = bootstrap.split(":")
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.settimeout(timeout)
        return sock.connect_ex((host, int(port_str))) == 0

assert verificar_porta_kafka(KAFKA_BOOTSTRAP), (
    f"Não foi possível conectar ao Kafka em {KAFKA_BOOTSTRAP}. "
    "Execute 'docker compose up -d' antes de rodar o notebook."
)
assert PATH_CATALOGO.exists(), f"Catálogo não encontrado em {PATH_CATALOGO}."

def garantir_topico_populado() -> None:
    """Garante que o tópico Kafka exista e contenha mensagens para execução ponta a ponta."""
    from confluent_kafka import Consumer, KafkaException, TopicPartition
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})
    md = admin.list_topics(timeout=10)

    if RECRIAR_TOPICO_KAFKA and KAFKA_TOPIC in md.topics:
        futuros_del = admin.delete_topics([KAFKA_TOPIC])
        for _, fut in futuros_del.items():
            fut.result()
        time.sleep(2.0)
        md = admin.list_topics(timeout=10)

    if KAFKA_TOPIC not in md.topics:
        futuros_add = admin.create_topics(
            [NewTopic(KAFKA_TOPIC, num_partitions=4, replication_factor=1)]
        )
        for _, fut in futuros_add.items():
            fut.result()
        print(f"[KAFKA] Tópico '{KAFKA_TOPIC}' criado com 4 partições.")
        time.sleep(1.5)
        md = admin.list_topics(timeout=10)

    # Soma a diferença (high - low watermark) em todas as partições do tópico,
    # com retry para aguardar eleição de líder logo após criação do tópico no KRaft
    total_msgs = 0
    parts = md.topics[KAFKA_TOPIC].partitions
    for tentativa in range(1, 11):
        consumer = Consumer({
            "bootstrap.servers": KAFKA_BOOTSTRAP,
            "group.id": "verificador-inicial-notebook",
            "enable.auto.commit": False,
        })
        try:
            total_msgs = 0
            for pid in parts:
                low, high = consumer.get_watermark_offsets(
                    TopicPartition(KAFKA_TOPIC, pid), timeout=10
                )
                total_msgs += max(0, high - low)
            break
        except KafkaException as exc:
            if tentativa == 10:
                raise
            print(f"[KAFKA] Aguardando líder das partições ({tentativa}/10): {exc}")
            time.sleep(1.5)
        finally:
            consumer.close()

    print(f"[KAFKA] Mensagens atualmente disponíveis no tópico '{KAFKA_TOPIC}': {total_msgs:,}")

    if total_msgs == 0 and AUTO_POPULAR_SE_TOPICO_VAZIO:
        assert PATH_PRODUTOR.exists(), f"Script {PATH_PRODUTOR} não encontrado para popular tópico."
        print(f"[KAFKA] Tópico vazio. Executando {PATH_PRODUTOR} (--n {QTD_EVENTOS_SE_VAZIO})...")
        subprocess.run(
            [
                sys.executable,
                str(PATH_PRODUTOR),
                "--n", str(QTD_EVENTOS_SE_VAZIO),
                "--seed", str(SEED_PRODUTOR),
                "--topico", KAFKA_TOPIC,
                "--bootstrap", KAFKA_BOOTSTRAP,
            ],
            check=True,
        )

garantir_topico_populado()

# 3. Inicialização da SparkSession em modo local[*] com conector Kafka compatível
spark_version = pyspark.__version__
scala_binary = "2.13" if int(spark_version.split(".")[0]) >= 4 else "2.12"
kafka_package = f"org.apache.spark:spark-sql-kafka-0-10_{scala_binary}:{spark_version}"

# Nota: -XX:-UseContainerSupport evita bug conhecido de cgroupv2 em builds iniciais do OpenJDK 17 no Linux
spark = (
    SparkSession.builder
    .appName("PlataformaVendasKafkaSpark")
    .master("local[*]")
    .config("spark.jars.packages", kafka_package)
    .config("spark.driver.extraJavaOptions", "-XX:-UseContainerSupport")
    .config("spark.executor.extraJavaOptions", "-XX:-UseContainerSupport")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.driver.memory", "2g")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

print(f"[SPARK] Sessão iniciada | PySpark {spark.version} | Pacote: {kafka_package}")
print(f"[SPARK] Paralelismo padrão local: {spark.sparkContext.defaultParallelism} threads")

# %% [markdown]
# ## Etapa 0: Inspeção Inicial e Diagnóstico dos Defeitos
#
# Nesta etapa fazemos uma leitura exploratória em lote (*batch*) do catálogo `./dados/catalogo_produtos.csv` e do tópico Kafka `vendas` para identificar empiricamente todos os problemas de qualidade de dados presentes no fluxo:
# 1. **JSONs quebrados/truncados** (capturados via `mode="PERMISSIVE"` e `_corrupt_record`).
# 2. **Campos nulos/vazios** e **erros de tipo/formato** (como timestamps inválidos).
# 3. **Violações de domínio/regras numéricas** (`quantidade <= 0`, `preco_unitario <= 0`, `desconto < 0` ou `desconto >= 1.0`, `frete < 0`, `sku` ausente no catálogo).
# 4. **Mensagens duplicadas (reenvios)** e comprovação empírica da chave correta de deduplicação (`id_evento` vs. `id_pedido`).
# 5. **Eventos atrasados (*late data*)**, medindo o atraso máximo em minutos em relação ao *event-time* já observado na partição para calibrar o *Watermark*.
# 6. **Distribuição de `status`** (`pago`, `cancelado`, `devolvido`) e **assimetria de SKUs (*Data Skew*)**.

# %%
# ==============================================================================
# ETAPA 0.1: INSPEÇÃO DO CATÁLOGO DE PRODUTOS E DEFINIÇÃO DOS SCHEMAS EXPLÍCITOS
# ==============================================================================
SCHEMA_CATALOGO = T.StructType([
    T.StructField("sku", T.StringType(), False),
    T.StructField("nome", T.StringType(), False),
    T.StructField("categoria", T.StringType(), False),
    T.StructField("preco", T.DoubleType(), False),
])

# Schema explícito do evento JSON com coluna especial para captura de JSONs corrompidos
SCHEMA_EVENTO_VENDA = T.StructType([
    T.StructField("id_evento", T.StringType(), True),
    T.StructField("id_pedido", T.StringType(), True),
    T.StructField("sku", T.StringType(), True),
    T.StructField("quantidade", T.IntegerType(), True),
    T.StructField("preco_unitario", T.DoubleType(), True),
    T.StructField("cliente_id", T.StringType(), True),
    T.StructField("canal", T.StringType(), True),
    T.StructField("forma_pagamento", T.StringType(), True),
    T.StructField("status", T.StringType(), True),
    T.StructField("desconto", T.DoubleType(), True),
    T.StructField("frete", T.DoubleType(), True),
    T.StructField("uf", T.StringType(), True),
    T.StructField("ts_evento", T.StringType(), True),
    T.StructField("_corrupt_record", T.StringType(), True),
])

df_catalogo = (
    spark.read
    .option("header", True)
    .schema(SCHEMA_CATALOGO)
    .csv(str(PATH_CATALOGO))
    .cache()
)

qtd_catalogo = df_catalogo.count()
qtd_skus_distintos_cat = df_catalogo.select("sku").distinct().count()
nulos_catalogo = df_catalogo.filter(
    F.col("sku").isNull() | F.col("nome").isNull() | F.col("categoria").isNull() | F.col("preco").isNull() | (F.col("preco") <= 0)
).count()

print(f"Total de produtos no catálogo: {qtd_catalogo} | SKUs únicos: {qtd_skus_distintos_cat} | Registros inválidos no catálogo: {nulos_catalogo}")
df_catalogo.orderBy("sku").show(20, truncate=False)

# %%
# ==============================================================================
# ETAPA 0.2: DIAGNÓSTICO COMPLETO DO TÓPICO KAFKA 'vendas' (AMOSTRA E CONTAGEM GLOBAL)
# ==============================================================================
df_kafka_raw = (
    spark.read
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", "earliest")
    .option("endingOffsets", "latest")
    .load()
)

# Parseia todos os eventos em modo PERMISSIVE para não abortar diante de JSONs truncados
df_diag = (
    df_kafka_raw
    .select(
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("raw_json"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.from_json(
            F.col("value").cast("string"),
            SCHEMA_EVENTO_VENDA,
            {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt_record"},
        ).alias("ev"),
    )
    .select("kafka_key", "raw_json", "kafka_partition", "kafka_offset", "ev.*")
    .withColumn("ts_evento_ts", F.to_timestamp("ts_evento", "yyyy-MM-dd'T'HH:mm:ss"))
    .cache()
)

total_mensagens_kafka = df_diag.count()
print(f"Total de mensagens brutas lidas do tópico '{KAFKA_TOPIC}': {total_mensagens_kafka:,}")

print("\n--- 1. Distribuição de mensagens por partição Kafka ---")
df_diag.groupBy("kafka_partition").agg(
    F.count("*").alias("qtd_mensagens"),
    F.min("kafka_offset").alias("min_offset"),
    F.max("kafka_offset").alias("max_offset"),
).orderBy("kafka_partition").show()

# Mapeamento consolidado de defeitos em uma única passagem agregada sobre os JSONs íntegros/quebrados
df_integros_json = df_diag.filter(F.col("_corrupt_record").isNull())
qtd_corrompidos = df_diag.filter(F.col("_corrupt_record").isNotNull()).count()

print(f"--- 2. JSONs Quebrados / Corrompidos: {qtd_corrompidos:,} ({qtd_corrompidos / total_mensagens_kafka * 100:.2f}%) ---")
df_diag.filter(F.col("_corrupt_record").isNotNull()).select("kafka_key", "_corrupt_record").show(5, truncate=False)

colunas_evento = [
    "id_evento", "id_pedido", "sku", "quantidade", "preco_unitario",
    "cliente_id", "canal", "forma_pagamento", "status", "desconto",
    "frete", "uf", "ts_evento",
]

print("--- 3. Contagem de Nulos/Vazios por Campo (apenas em JSONs sintaticamente válidos) ---")
exprs_nulos = [
    F.sum(
        F.when(
            F.col(c).isNull() | (F.trim(F.col(c).cast("string")) == ""), 1
        ).otherwise(0)
    ).alias(c)
    for c in colunas_evento
]
df_integros_json.select(*exprs_nulos).show(truncate=False)

print("--- 4. Valores Numéricos Inválidos, Fora de Domínio ou Erros de Tipo/Timestamp ---")
resumo_regras = df_integros_json.agg(
    F.sum(F.when(F.col("quantidade").isNotNull() & (F.col("quantidade") <= 0), 1).otherwise(0)).alias("qtd_menor_igual_zero"),
    F.sum(F.when(F.col("preco_unitario").isNotNull() & (F.col("preco_unitario") <= 0), 1).otherwise(0)).alias("preco_menor_igual_zero"),
    F.sum(F.when(F.col("desconto").isNotNull() & ((F.col("desconto") < 0.0) | (F.col("desconto") >= 1.0)), 1).otherwise(0)).alias("desconto_fora_0_1"),
    F.sum(F.when(F.col("frete").isNotNull() & (F.col("frete") < 0.0), 1).otherwise(0)).alias("frete_negativo"),
    F.sum(F.when(F.col("ts_evento").isNotNull() & F.col("ts_evento_ts").isNull(), 1).otherwise(0)).alias("timestamp_malformado"),
)
resumo_regras.show(truncate=False)

# Verifica SKUs que não constam no catálogo
skus_orfaos = (
    df_integros_json
    .filter(F.col("sku").isNotNull())
    .join(df_catalogo, on="sku", how="left_anti")
    .count()
)
print(f"SKUs preenchidos mas inexistentes no catálogo: {skus_orfaos}")

print("\n--- 5. Diagnóstico de Duplicatas e Escolha da Chave Única (id_evento vs. id_pedido) ---")
metricas_chaves = df_integros_json.agg(
    F.count("*").alias("linhas_json_valido"),
    F.countDistinct("id_evento").alias("id_evento_distintos"),
    F.countDistinct("id_pedido").alias("id_pedido_distintos"),
).collect()[0]
duplicatas_id_evento = metricas_chaves["linhas_json_valido"] - metricas_chaves["id_evento_distintos"]
print(
    f"Linhas com JSON válido: {metricas_chaves['linhas_json_valido']:,} | "
    f"id_evento distintos: {metricas_chaves['id_evento_distintos']:,} "
    f"(reenvios duplicados = {duplicatas_id_evento:,}) | "
    f"id_pedido distintos: {metricas_chaves['id_pedido_distintos']:,}"
)

print("Exemplo comprovando que um mesmo 'id_pedido' agrupa múltiplos 'id_evento' (itens distintos do pedido):")
(
    df_integros_json
    .groupBy("id_pedido")
    .agg(
        F.countDistinct("id_evento").alias("eventos_distintos_no_pedido"),
        F.collect_set("sku").alias("skus_do_pedido"),
    )
    .filter(F.col("eventos_distintos_no_pedido") > 1)
    .orderBy(F.desc("eventos_distintos_no_pedido"))
    .show(5, truncate=False)
)

print("--- 6. Diagnóstico de Eventos Atrasados (Late Data) por Partição ---")
janela_offset = (
    Window.partitionBy("kafka_partition")
    .orderBy("kafka_offset")
    .rowsBetween(Window.unboundedPreceding, -1)
)
df_atrasos = (
    df_integros_json
    .filter(F.col("ts_evento_ts").isNotNull())
    .withColumn("max_ts_observado_antes", F.max("ts_evento_ts").over(janela_offset))
    .withColumn(
        "atraso_minutos",
        F.when(
            F.col("max_ts_observado_antes").isNotNull()
            & (F.col("ts_evento_ts") < F.col("max_ts_observado_antes")),
            (F.unix_timestamp("max_ts_observado_antes") - F.unix_timestamp("ts_evento_ts")) / 60.0,
        ).otherwise(0.0),
    )
)
df_atrasos.select(
    F.sum(F.when(F.col("atraso_minutos") > 0, 1).otherwise(0)).alias("qtd_eventos_fora_de_ordem"),
    F.round(F.avg(F.when(F.col("atraso_minutos") > 0, F.col("atraso_minutos"))), 2).alias("atraso_medio_min"),
    F.round(F.percentile_approx(F.when(F.col("atraso_minutos") > 0, F.col("atraso_minutos")), 0.99), 2).alias("atraso_p99_min"),
    F.round(F.max("atraso_minutos"), 2).alias("atraso_maximo_min"),
).show(truncate=False)

print("--- 7. Distribuição de Status da Venda ---")
(
    df_integros_json
    .groupBy("status")
    .count()
    .withColumn("percentual_%", F.round(F.col("count") / total_mensagens_kafka * 100, 2))
    .orderBy(F.desc("count"))
    .show()
)

print("--- 8. Distribuição de SKUs (Evidência de Data Skew) ---")
(
    df_integros_json
    .groupBy("sku")
    .count()
    .join(df_catalogo.select("sku", "nome", "categoria"), on="sku", how="left")
    .withColumn("share_eventos_%", F.round(F.col("count") / total_mensagens_kafka * 100, 2))
    .orderBy(F.desc("count"))
    .show(20, truncate=False)
)

df_diag.unpersist()

# %% [markdown]
# ## Etapa 1: Ingestão, Limpeza e Armazenamento Histórico (Batch -> Parquet)
#
# Criamos funções modulares reutilizáveis tanto no modo **Batch** quanto no **Structured Streaming**:
# - **Quarentena (*Dead-Letter*):** Registros com JSON quebrado, campos obrigatórios nulos/vazios, `quantidade <= 0`, `preco_unitario <= 0`, `desconto < 0` ou `>= 1.0`, `frete < 0`, timestamp inválido ou SKU órfão são gravados em `./output/quarentena_vendas` com a coluna `motivo_rejeicao`.
# - **Deduplicação:** Por `id_evento` (no Batch mantendo a primeira ocorrência e no Streaming com `withWatermark("ts_evento_ts", "2 hours")` + `dropDuplicates(["id_evento", "ts_evento_ts"])`).
# - **Regra de Faturamento:** Filtramos exclusivamente `status == "pago"` para a camada analítica curada (`./output/vendas_parquet`), evitando que pedidos `cancelado` (~7%) ou `devolvido` (~3%) inflem receitas, quantidades vendidas ou ranking de clientes.
# - **Enriquecimento com Broadcast Join:** Join com `F.broadcast(df_catalogo)` eliminando *shuffle* na chave enviesada `sku` (`SKU-001` = ~40% dos eventos).
# - **Precisão Monetária:** Cálculos financeiros em ponto fixo `DECIMAL(14, 2)` (`valor_liquido = round(quantidade * preco_unitario * (1 - desconto), 2)`).
# - **Armazenamento e Prevenção de *Small Files*:** Escrita em Parquet particionada por `data_venda` precedida de `.repartition("data_venda")`, gerando exatamente **1 arquivo Parquet compactado por partição diária**.

# %%
# ==============================================================================
# ETAPA 1: FUNÇÕES COMPARTILHADAS DE TRANSFORMAÇÃO + PIPELINE BATCH -> PARQUET
# ==============================================================================
WATERMARK_DELAY = "2 hours"


def parsear_e_classificar_eventos(df_kafka: DataFrame) -> DataFrame:
    """Converte o payload binário do Kafka em colunas tipadas e classifica motivos de rejeição."""
    df_parsed = (
        df_kafka
        .select(
            F.col("key").cast("string").alias("kafka_key"),
            F.col("value").cast("string").alias("raw_json"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_ingest_ts"),
            F.from_json(
                F.col("value").cast("string"),
                SCHEMA_EVENTO_VENDA,
                {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt_record"},
            ).alias("ev"),
        )
        .select(
            "kafka_key", "raw_json", "kafka_partition", "kafka_offset", "kafka_ingest_ts", "ev.*"
        )
        .withColumn("ts_evento_ts", F.to_timestamp("ts_evento", "yyyy-MM-dd'T'HH:mm:ss"))
    )

    cond_nulo_critico = (
        F.col("id_evento").isNull() | (F.trim(F.col("id_evento")) == "")
        | F.col("id_pedido").isNull() | (F.trim(F.col("id_pedido")) == "")
        | F.col("sku").isNull() | (F.trim(F.col("sku")) == "")
        | F.col("quantidade").isNull()
        | F.col("preco_unitario").isNull()
        | F.col("cliente_id").isNull() | (F.trim(F.col("cliente_id")) == "")
        | F.col("canal").isNull() | (F.trim(F.col("canal")) == "")
        | F.col("forma_pagamento").isNull() | (F.trim(F.col("forma_pagamento")) == "")
        | F.col("status").isNull() | (F.trim(F.col("status")) == "")
        | F.col("desconto").isNull()
        | F.col("frete").isNull()
        | F.col("uf").isNull() | (F.trim(F.col("uf")) == "")
        | F.col("ts_evento").isNull() | (F.trim(F.col("ts_evento")) == "")
    )

    df_classificado = df_parsed.withColumn(
        "motivo_rejeicao",
        F.when(F.col("_corrupt_record").isNotNull(), F.lit("JSON_CORROMPIDO"))
        .when(cond_nulo_critico, F.lit("CAMPO_OBRIGATORIO_NULO"))
        .when(F.col("ts_evento_ts").isNull(), F.lit("TIMESTAMP_INVALIDO"))
        .when(F.col("quantidade") <= 0, F.lit("QUANTIDADE_INVALIDA"))
        .when(F.col("preco_unitario") <= 0, F.lit("PRECO_UNITARIO_INVALIDO"))
        .when((F.col("desconto") < 0.0) | (F.col("desconto") >= 1.0), F.lit("DESCONTO_INVALIDO"))
        .when(F.col("frete") < 0.0, F.lit("FRETE_INVALIDO"))
        .when(~F.col("status").isin("pago", "cancelado", "devolvido"), F.lit("STATUS_DESCONHECIDO"))
        .otherwise(F.lit(None).cast("string")),
    )
    return df_classificado


def transformar_vendas_pagas_enriquecidas(
    df_classificado: DataFrame,
    df_cat: DataFrame,
    modo_streaming: bool = False,
) -> DataFrame:
    """
    Aplica exatamente as mesmas regras de limpeza, deduplicação, filtro de faturamento ('pago')
    e enriquecimento com catálogo via Broadcast tanto para o Batch quanto para o Streaming.
    """
    df_validos = df_classificado.filter(F.col("motivo_rejeicao").isNull()).drop("_corrupt_record", "motivo_rejeicao")

    if modo_streaming:
        # Deduplicação em streaming com estado limitado pelo Watermark
        df_dedup = (
            df_validos
            .withWatermark("ts_evento_ts", WATERMARK_DELAY)
            .dropDuplicates(["id_evento", "ts_evento_ts"])
        )
    else:
        df_dedup = df_validos.dropDuplicates(["id_evento"])

    # Apenas vendas efetivamente pagas compõem o faturamento e as métricas comerciais
    df_pagos = df_dedup.filter(F.col("status") == "pago")

    df_cat_prep = df_cat.select(
        F.col("sku"),
        F.col("nome").alias("nome_produto"),
        F.col("categoria"),
        F.col("preco").cast("decimal(14,2)").alias("preco_catalogo"),
    )

    df_enriquecido = (
        df_pagos
        .join(F.broadcast(df_cat_prep), on="sku", how="inner")
        .withColumn("data_venda", F.to_date("ts_evento_ts"))
        .withColumn(
            "valor_bruto",
            F.round(F.col("quantidade") * F.col("preco_unitario"), 2).cast("decimal(14,2)"),
        )
        .withColumn(
            "valor_liquido",
            F.round(
                F.col("quantidade") * F.col("preco_unitario") * (F.lit(1.0) - F.col("desconto")),
                2,
            ).cast("decimal(14,2)"),
        )
        .withColumn(
            "valor_com_frete",
            F.round(
                F.col("quantidade") * F.col("preco_unitario") * (F.lit(1.0) - F.col("desconto"))
                + F.col("frete"),
                2,
            ).cast("decimal(14,2)"),
        )
        .select(
            "id_evento",
            "id_pedido",
            "ts_evento_ts",
            "data_venda",
            "cliente_id",
            "sku",
            "nome_produto",
            "categoria",
            "quantidade",
            F.col("preco_unitario").cast("decimal(14,2)").alias("preco_unitario"),
            "preco_catalogo",
            F.col("desconto").cast("decimal(6,4)").alias("desconto"),
            F.col("frete").cast("decimal(14,2)").alias("frete"),
            "valor_bruto",
            "valor_liquido",
            "valor_com_frete",
            "canal",
            "forma_pagamento",
            "uf",
            "status",
        )
    )
    return df_enriquecido


# --- Execução do Pipeline Batch (Etapa 1) ---
df_batch_classificado = parsear_e_classificar_eventos(df_kafka_raw).cache()
total_lido_batch = df_batch_classificado.count()

# Verifica também eventuais SKUs válidos que não existam no catálogo para enviá-los à quarentena
df_skus_invalidos = (
    df_batch_classificado
    .filter(F.col("motivo_rejeicao").isNull())
    .join(F.broadcast(df_catalogo.select("sku")), on="sku", how="left_anti")
    .withColumn("motivo_rejeicao", F.lit("SKU_INEXISTENTE_NO_CATALOGO"))
)

df_quarentena = (
    df_batch_classificado
    .filter(F.col("motivo_rejeicao").isNotNull())
    .unionByName(df_skus_invalidos)
)

# Salva quarentena compactada para auditoria (dead-letter)
(
    df_quarentena
    .coalesce(1)
    .write
    .mode("overwrite")
    .parquet(str(PATH_PARQUET_QUARENTENA))
)

# Contabiliza funil completo de conciliação de registros
qtd_quarentena = spark.read.parquet(str(PATH_PARQUET_QUARENTENA)).count()
df_tecnicamente_validos = (
    df_batch_classificado
    .filter(F.col("motivo_rejeicao").isNull())
    .join(F.broadcast(df_catalogo.select("sku")), on="sku", how="left_semi")
)
qtd_validos_com_duplicatas = df_tecnicamente_validos.count()
df_validos_dedup_todos_status = df_tecnicamente_validos.dropDuplicates(["id_evento"])
qtd_validos_unicos = df_validos_dedup_todos_status.count()
qtd_duplicatas_removidas = qtd_validos_com_duplicatas - qtd_validos_unicos
qtd_cancelados_devolvidos = df_validos_dedup_todos_status.filter(F.col("status") != "pago").count()

# Gera dataset limpo e enriquecido de vendas pagas e grava em Parquet particionado por data_venda
df_vendas_limpas_batch = transformar_vendas_pagas_enriquecidas(
    df_batch_classificado, df_catalogo, modo_streaming=False
)

# .repartition("data_venda") agrupa todos os registros do mesmo dia na mesma task,
# produzindo 1 único arquivo Parquet por partição diária (zero small files!)
(
    df_vendas_limpas_batch
    .repartition("data_venda")
    .write
    .mode("overwrite")
    .partitionBy("data_venda")
    .parquet(str(PATH_PARQUET_VENDAS))
)

df_batch_classificado.unpersist()

# Relatório de conciliação da Etapa 1
df_parquet_validacao_etapa1 = spark.read.parquet(str(PATH_PARQUET_VENDAS))
qtd_vendas_pagas_salvas = df_parquet_validacao_etapa1.count()

print("======================================================================")
print("RESUMO DE CONCILIAÇÃO DA INGESTÃO BATCH (ETAPA 1)")
print("======================================================================")
print(f"1. Total de mensagens lidas do Kafka         : {total_lido_batch:>10,}")
print(f"2. (-) Enviadas para Quarentena (defeituosas): {qtd_quarentena:>10,}")
print(f"3. (-) Duplicatas de registros válidos       : {qtd_duplicatas_removidas:>10,}")
print(f"4. (-) Vendas canceladas ou devolvidas       : {qtd_cancelados_devolvidos:>10,}")
print(f"5. (=) Vendas pagas limpas salvas em Parquet : {qtd_vendas_pagas_salvas:>10,}")
print("----------------------------------------------------------------------")
print("Detalhamento dos motivos de rejeição na Quarentena:")
(
    spark.read.parquet(str(PATH_PARQUET_QUARENTENA))
    .groupBy("motivo_rejeicao")
    .count()
    .orderBy(F.desc("count"))
    .show(truncate=False)
)

print("Partições criadas em './output/vendas_parquet' e quantidade de arquivos por partição:")
for part_dir in sorted(PATH_PARQUET_VENDAS.glob("data_venda=*")):
    arqs = list(part_dir.glob("*.parquet"))
    tam_kb = sum(a.stat().st_size for a in arqs) / 1024.0
    print(f"  - {part_dir.name}: {len(arqs)} arquivo(s) Parquet ({tam_kb:,.1f} KB)")

# %% [markdown]
# ## Etapa 2: Painel em Tempo Real (Structured Streaming)
#
# Construímos o pipeline em **Structured Streaming** (`spark.readStream.format("kafka")`) aplicando rigorosamente **a mesma função `parsear_e_classificar_eventos` + `transformar_vendas_pagas_enriquecidas`** da Etapa 1:
# - **`maxOffsetsPerTrigger = 50000`:** Processa os dados do Kafka em múltiplos micro-lotes progressivos, simulando o avanço contínuo do relógio de eventos e do *Watermark*.
# - **`withWatermark("ts_evento_ts", "2 hours")` + `dropDuplicates(["id_evento", "ts_evento_ts"])`:** Absorve 100% dos eventos atrasados (que chegam até ~55 minutos fora de ordem) e descarta reenvios duplicados mantendo o estado em memória limitado.
# - **Agregação em Janela de Tempo (`window` de `1 hour`):** Calcula `qtd_vendas`, `itens_vendidos` e `faturamento` por janela horária, `categoria` e `canal`.
# - **Tolerância a Falhas (`checkpointLocation`) + `outputMode("complete")` + `memory` sink:** Persiste offsets do Kafka e *state stores* em `./checkpoints/painel_streaming` e publica a tabela em memória `painel_vendas_tempo_real` para consulta SQL imediata no notebook (com `trigger(availableNow=True)` para processar determinísticamente todas as mensagens disponíveis e encerrar o *micro-batch loop* sem travar a execução sequencial do notebook; em operação 24x7 basta trocar por `trigger(processingTime="5 seconds")`).

# %%
# ==============================================================================
# ETAPA 2: STRUCTURED STREAMING COM WATERMARK, DEDUPLICAÇÃO, JANELA E CHECKPOINT
# ==============================================================================
# Encerra eventual query anterior de mesmo nome caso a célula seja reexecutada isoladamente
for q_ativa in spark.streams.active:
    if q_ativa.name == "painel_vendas_tempo_real":
        q_ativa.stop()

df_stream_kafka = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", 50_000)
    .load()
)

df_stream_classificado = parsear_e_classificar_eventos(df_stream_kafka)
df_stream_limpo = transformar_vendas_pagas_enriquecidas(
    df_stream_classificado, df_catalogo, modo_streaming=True
)

df_painel_janelas = (
    df_stream_limpo
    .groupBy(
        F.window("ts_evento_ts", "1 hour").alias("janela"),
        F.col("categoria"),
        F.col("canal"),
    )
    .agg(
        F.count("*").alias("qtd_vendas"),
        F.sum("quantidade").alias("itens_vendidos"),
        F.sum("valor_liquido").alias("faturamento"),
    )
    .select(
        F.col("janela.start").alias("inicio_janela"),
        F.col("janela.end").alias("fim_janela"),
        "categoria",
        "canal",
        "qtd_vendas",
        "itens_vendidos",
        "faturamento",
    )
)

t0_stream = time.perf_counter()
query_painel = (
    df_painel_janelas
    .writeStream
    .queryName("painel_vendas_tempo_real")
    .format("memory")
    .outputMode("complete")
    .option("checkpointLocation", str(PATH_CHECKPOINT_STREAM))
    .trigger(availableNow=True)  # Em produção contínua: .trigger(processingTime="5 seconds")
    .start()
)

query_painel.awaitTermination()
tempo_stream = time.perf_counter() - t0_stream

progresso_final = query_painel.recentProgress
print(
    f"[STREAMING] Processamento concluído em {tempo_stream:.2f}s | "
    f"Micro-lotes executados: {len(progresso_final)} | "
    f"Checkpoint salvo em: {PATH_CHECKPOINT_STREAM}"
)

print("\n--- Painel em Tempo Real: Faturamento e Itens Vendidos por Categoria (Consolidado do Stream) ---")
spark.sql("""
    SELECT
        categoria,
        SUM(qtd_vendas) AS qtd_vendas,
        SUM(itens_vendidos) AS itens_vendidos,
        CAST(SUM(faturamento) AS DECIMAL(14,2)) AS faturamento_total
    FROM painel_vendas_tempo_real
    GROUP BY categoria
    ORDER BY faturamento_total DESC
""").show(truncate=False)

print("--- Painel em Tempo Real: Faturamento e Itens Vendidos por Canal ---")
spark.sql("""
    SELECT
        canal,
        SUM(qtd_vendas) AS qtd_vendas,
        SUM(itens_vendidos) AS itens_vendidos,
        CAST(SUM(faturamento) AS DECIMAL(14,2)) AS faturamento_total
    FROM painel_vendas_tempo_real
    GROUP BY canal
    ORDER BY faturamento_total DESC
""").show(truncate=False)

print("--- Painel em Tempo Real: Amostra das Últimas 15 Janelas Horárias por Categoria ---")
spark.sql("""
    SELECT
        inicio_janela,
        fim_janela,
        categoria,
        SUM(qtd_vendas) AS qtd_vendas,
        SUM(itens_vendidos) AS itens_vendidos,
        CAST(SUM(faturamento) AS DECIMAL(14,2)) AS faturamento_janela
    FROM painel_vendas_tempo_real
    GROUP BY inicio_janela, fim_janela, categoria
    ORDER BY inicio_janela DESC, faturamento_janela DESC
    LIMIT 15
""").show(truncate=False)

# %% [markdown]
# ## Etapa 3: Relatórios Históricos (Consultas Analíticas no Parquet)
#
# Lemos os dados históricos limpos e particionados em `./output/vendas_parquet` para responder às 4 perguntas estratégicas de negócio usando Spark SQL e DataFrame API:
# 1. **Produtos mais vendidos** (em quantidade de itens e em faturamento líquido).
# 2. **Evolução do faturamento por dia e por categoria** (visão tabular detalhada e matriz pivotada por dia).
# 3. **Distribuição do faturamento por canal de venda e por estado (UF)**.
# 4. **Ranking dos clientes que mais compram**.

# %%
# ==============================================================================
# ETAPA 3: LEITURA DO PARQUET HISTÓRICO E 4 RELATÓRIOS ANALÍTICOS
# ==============================================================================
df_historico = spark.read.parquet(str(PATH_PARQUET_VENDAS)).cache()
df_historico.createOrReplaceTempView("vw_vendas_historico")

faturamento_global_hist = df_historico.agg(F.sum("valor_liquido")).collect()[0][0]
print(f"Total de registros no Parquet histórico: {df_historico.count():,} | Faturamento Líquido Total: R$ {faturamento_global_hist:,.2f}\n")

# --- Relatório 1: Produtos mais vendidos (em quantidade e em faturamento) ---
df_rel1_produtos = spark.sql("""
    SELECT
        sku,
        nome_produto,
        categoria,
        COUNT(*) AS qtd_eventos_venda,
        SUM(quantidade) AS total_itens_vendidos,
        CAST(SUM(valor_liquido) AS DECIMAL(14,2)) AS faturamento_liquido,
        CAST(AVG(valor_liquido) AS DECIMAL(14,2)) AS ticket_medio_item,
        ROUND(SUM(valor_liquido) * 100.0 / SUM(SUM(valor_liquido)) OVER (), 2) AS share_faturamento_pct
    FROM vw_vendas_historico
    GROUP BY sku, nome_produto, categoria
    ORDER BY faturamento_liquido DESC, total_itens_vendidos DESC
""")

print("=== RELATÓRIO 1A: Produtos Ordenados por Maior Faturamento Líquido ===")
df_rel1_produtos.show(20, truncate=False)

print("=== RELATÓRIO 1B: Top 10 Produtos Ordenados por Quantidade de Itens Vendidos ===")
df_rel1_produtos.orderBy(F.desc("total_itens_vendidos")).show(10, truncate=False)

# --- Relatório 2: Evolução do faturamento por dia e por categoria ---
df_rel2_dia_categoria = spark.sql("""
    SELECT
        data_venda,
        categoria,
        COUNT(*) AS qtd_vendas,
        SUM(quantidade) AS itens_vendidos,
        CAST(SUM(valor_liquido) AS DECIMAL(14,2)) AS faturamento_dia_categoria
    FROM vw_vendas_historico
    GROUP BY data_venda, categoria
    ORDER BY data_venda ASC, faturamento_dia_categoria DESC
""")

print("=== RELATÓRIO 2A: Evolução Diária por Categoria (Detalhado) ===")
df_rel2_dia_categoria.show(35, truncate=False)

print("=== RELATÓRIO 2B: Matriz Pivotada de Faturamento (Dia x Categoria) ===")
(
    df_rel2_dia_categoria
    .groupBy("data_venda")
    .pivot("categoria")
    .agg(F.first("faturamento_dia_categoria"))
    .fillna(0)
    .orderBy("data_venda")
    .show(truncate=False)
)

# --- Relatório 3: Distribuição do faturamento por canal de venda e por estado (UF) ---
df_rel3_canal_uf = spark.sql("""
    SELECT
        uf,
        canal,
        COUNT(*) AS qtd_vendas,
        SUM(quantidade) AS itens_vendidos,
        CAST(SUM(valor_liquido) AS DECIMAL(14,2)) AS faturamento_liquido,
        ROUND(SUM(valor_liquido) * 100.0 / SUM(SUM(valor_liquido)) OVER (), 2) AS share_global_pct
    FROM vw_vendas_historico
    GROUP BY uf, canal
    ORDER BY faturamento_liquido DESC
""")

print("=== RELATÓRIO 3A: Faturamento Distribuído por Estado (UF) e Canal ===")
df_rel3_canal_uf.show(30, truncate=False)

print("=== RELATÓRIO 3B: Matriz Pivotada UF x Canal + Total por UF ===")
(
    df_rel3_canal_uf
    .groupBy("uf")
    .pivot("canal", ["site", "app", "loja"])
    .agg(F.first("faturamento_liquido"))
    .fillna(0)
    .withColumn(
        "total_uf",
        (F.col("site") + F.col("app") + F.col("loja")).cast("decimal(14,2)"),
    )
    .orderBy(F.desc("total_uf"))
    .show(15, truncate=False)
)

# --- Relatório 4: Ranking dos clientes que mais compram ---
df_rel4_clientes = spark.sql("""
    SELECT
        cliente_id,
        COUNT(DISTINCT id_pedido) AS pedidos_distintos,
        COUNT(*) AS itens_eventos_comprados,
        SUM(quantidade) AS unidades_compradas,
        CAST(SUM(valor_liquido) AS DECIMAL(14,2)) AS faturamento_total_cliente,
        CAST(SUM(valor_liquido) / COUNT(DISTINCT id_pedido) AS DECIMAL(14,2)) AS ticket_medio_por_pedido
    FROM vw_vendas_historico
    GROUP BY cliente_id
    ORDER BY faturamento_total_cliente DESC, unidades_compradas DESC
""")

print("=== RELATÓRIO 4: Top 20 Clientes que Mais Compram (por Faturamento Líquido) ===")
df_rel4_clientes.show(20, truncate=False)

# %% [markdown]
# ## Etapa 4: Conferência de Consistência (Batch vs. Streaming) e Benchmarks de Desempenho
#
# ### 4.1 Conferência de Consistência: Histórico (Parquet/Batch) vs. Painel (Structured Streaming)
# Comparamos tanto os **totais globais** quanto a **quebra por categoria** entre o Parquet histórico da Etapa 1 e a tabela agregada em janelas `painel_vendas_tempo_real` da Etapa 2.
# - Como o *Watermark* (`2 hours`) é superior ao atraso máximo gerado pelo produtor (~55 minutos somando eventos fora de ordem e reenvios da janela recente) e ambos os fluxos utilizam aritmética exata `DECIMAL(14,2)`, os números devem bater com **diferença zero (`R$ 0,00`)**.
# - Caso em um ambiente produtivo chegassem eventos com atraso superior ao *Watermark* após o fechamento do estado da janela, o Streaming descartaria esses eventos tardios para proteger a memória, enquanto o reprocessamento Batch completo os incluiria — gerando uma pequena diferença residual positiva a favor do Batch.

# %%
# ==============================================================================
# ETAPA 4.1: CONFERÊNCIA DE CONSISTÊNCIA BATCH (PARQUET) VS. STREAMING (PAINEL)
# ==============================================================================
totais_batch = df_historico.agg(
    F.count("*").alias("qtd_vendas_batch"),
    F.sum("quantidade").alias("itens_batch"),
    F.sum("valor_liquido").cast("decimal(14,2)").alias("faturamento_batch"),
).collect()[0]

totais_stream = spark.sql("""
    SELECT
        SUM(qtd_vendas) AS qtd_vendas_stream,
        SUM(itens_vendidos) AS itens_stream,
        CAST(SUM(faturamento) AS DECIMAL(14,2)) AS faturamento_stream
    FROM painel_vendas_tempo_real
""").collect()[0]

diff_vendas = totais_batch["qtd_vendas_batch"] - totais_stream["qtd_vendas_stream"]
diff_itens = totais_batch["itens_batch"] - totais_stream["itens_stream"]
diff_faturamento = totais_batch["faturamento_batch"] - totais_stream["faturamento_stream"]

print("======================================================================")
print("CONFERÊNCIA GLOBAL: HISTÓRICO BATCH (PARQUET) VS. STRUCTURED STREAMING")
print("======================================================================")
print(f"Vendas Pagas -> Batch: {totais_batch['qtd_vendas_batch']:>12,} | Streaming: {totais_stream['qtd_vendas_stream']:>12,} | Diferença: {diff_vendas}")
print(f"Itens Totais -> Batch: {totais_batch['itens_batch']:>12,} | Streaming: {totais_stream['itens_stream']:>12,} | Diferença: {diff_itens}")
print(f"Faturamento  -> Batch: R$ {totais_batch['faturamento_batch']:>12,.2f} | Streaming: R$ {totais_stream['faturamento_stream']:>12,.2f} | Diferença: R$ {diff_faturamento:,.2f}")
print("======================================================================\n")

df_consistencia_categoria = (
    df_historico.groupBy("categoria").agg(
        F.count("*").alias("vendas_batch"),
        F.sum("quantidade").alias("itens_batch"),
        F.sum("valor_liquido").cast("decimal(14,2)").alias("fat_batch"),
    )
    .join(
        spark.sql("""
            SELECT
                categoria,
                SUM(qtd_vendas) AS vendas_stream,
                SUM(itens_vendidos) AS itens_stream,
                CAST(SUM(faturamento) AS DECIMAL(14,2)) AS fat_stream
            FROM painel_vendas_tempo_real
            GROUP BY categoria
        """),
        on="categoria",
        how="full_outer",
    )
    .withColumn("diff_itens", F.col("itens_batch") - F.col("itens_stream"))
    .withColumn("diff_faturamento", (F.col("fat_batch") - F.col("fat_stream")).cast("decimal(14,2)"))
    .orderBy(F.desc("fat_batch"))
)

print("--- Conferência Detalhada por Categoria ---")
df_consistencia_categoria.show(truncate=False)

# Liberamos o cache do histórico antes dos benchmarks para não interferir nas medições de I/O e shuffle
df_historico.unpersist()

# %% [markdown]
# ### 4.1B Contraste de Watermark: `2 hours` vs. `10 minutes` (O que se Ganha e o que se Perde)
#
# Para responder objetivamente *"o que se ganha e o que se perde"* na escolha do *Watermark*, comparamos nossa configuração de produção (`2 hours`) contra um *Watermark* curto de **`10 minutes`** em modo `update` com micro-lotes menores (`maxOffsetsPerTrigger = 1000`, ~20 min de *event-time* por lote):
# - **O que se ganha com `10 minutes`:** Menor retenção de estado na memória (*StateStore* expira janelas e chaves de deduplicação rapidamente).
# - **O que se perde com `10 minutes`:** Como o atraso real dos eventos no tópico chega a ~45–53 minutos, eventos atrasados chegam depois que o *Watermark* já avançou e **são descartados**, causando subcontagem de vendas e perda de faturamento frente ao Batch (Parquet).

# %%
# ==============================================================================
# ETAPA 4.1B: CONTRASTE EMPÍRICO DE WATERMARK (2 HOURS VS. 10 MINUTES)
# ==============================================================================
PATH_CHECKPOINT_WM10 = Path("./checkpoints/painel_wm_10min")
if PATH_CHECKPOINT_WM10.exists():
    shutil.rmtree(PATH_CHECKPOINT_WM10)

df_stream_wm10_raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", 1_000)
    .load()
)

df_stream_wm10_limpo = (
    parsear_e_classificar_eventos(df_stream_wm10_raw)
    .filter(F.col("motivo_rejeicao").isNull())
    .drop("_corrupt_record", "motivo_rejeicao")
    .withWatermark("ts_evento_ts", "10 minutes")
    .dropDuplicates(["id_evento", "ts_evento_ts"])
    .filter(F.col("status") == "pago")
    .join(
        F.broadcast(
            df_catalogo.select(
                "sku",
                F.col("nome").alias("nome_produto"),
                "categoria",
            )
        ),
        on="sku",
        how="inner",
    )
    .withColumn(
        "valor_liquido",
        F.round(
            F.col("quantidade") * F.col("preco_unitario") * (F.lit(1.0) - F.col("desconto")),
            2,
        ).cast("decimal(14,2)"),
    )
)

df_painel_wm10 = (
    df_stream_wm10_limpo
    .groupBy(F.window("ts_evento_ts", "1 hour"), F.col("categoria"), F.col("canal"))
    .agg(
        F.count("*").alias("qtd_vendas"),
        F.sum("quantidade").alias("itens_vendidos"),
        F.sum("valor_liquido").alias("faturamento"),
    )
)

estado_wm10_acumulado = {}


def acumular_lote_wm10(batch_df: DataFrame, _batch_id: int) -> None:
    for row in batch_df.collect():
        chave = (row["window"]["start"], row["window"]["end"], row["categoria"], row["canal"])
        estado_wm10_acumulado[chave] = (
            row["qtd_vendas"],
            row["itens_vendidos"],
            row["faturamento"],
        )


t0_wm10 = time.perf_counter()
query_wm10 = (
    df_painel_wm10
    .writeStream
    .foreachBatch(acumular_lote_wm10)
    .outputMode("update")
    .option("checkpointLocation", str(PATH_CHECKPOINT_WM10))
    .trigger(availableNow=True)
    .start()
)
query_wm10.awaitTermination()
tempo_wm10 = time.perf_counter() - t0_wm10

vendas_wm10 = sum(v[0] for v in estado_wm10_acumulado.values())
itens_wm10 = sum(v[1] for v in estado_wm10_acumulado.values())
fat_wm10 = sum((v[2] for v in estado_wm10_acumulado.values()), Decimal("0.00"))
descartes_state_wm10 = sum(
    op.get("numRowsDroppedByWatermark", 0)
    for p in query_wm10.recentProgress
    for op in p.get("stateOperators", [])
)

# Compara contra o total do Batch (Parquet) da Etapa 4.1 (referência sem perda)
perda_vendas_wm10 = totais_batch["qtd_vendas_batch"] - vendas_wm10
perda_itens_wm10 = totais_batch["itens_batch"] - itens_wm10
perda_fat_wm10 = totais_batch["faturamento_batch"] - fat_wm10

print(f"[WM 10 MIN] Concluído em {tempo_wm10:.2f}s | Micro-lotes: {len(query_wm10.recentProgress)} | Descartes diretos pelo Watermark: {descartes_state_wm10:,}")
print("\n=== TABELA COMPARATIVA: IMPACTO DO WATERMARK (2 HOURS VS. 10 MINUTES) ===")
spark.createDataFrame(
    [
        (
            "Batch (Parquet - Referência)",
            int(totais_batch["qtd_vendas_batch"]),
            int(totais_batch["itens_batch"]),
            float(totais_batch["faturamento_batch"]),
            0,
            0.0,
        ),
        (
            "Streaming Watermark 2 hours",
            int(totais_stream["qtd_vendas_stream"]),
            int(totais_stream["itens_stream"]),
            float(totais_stream["faturamento_stream"]),
            int(diff_vendas),
            float(diff_faturamento),
        ),
        (
            "Streaming Watermark 10 minutes",
            int(vendas_wm10),
            int(itens_wm10),
            float(fat_wm10),
            int(perda_vendas_wm10),
            float(perda_fat_wm10),
        ),
    ],
    ["cenario", "vendas_pagas", "itens_vendidos", "faturamento_rs", "vendas_perdidas", "faturamento_perdido_rs"],
).show(truncate=False)

# %% [markdown]
# ### 4.1C Prova Prática de Reinício com Checkpoint (Sem Perder nem Repetir Dados)
#
# Para comprovar que `checkpointLocation = ./checkpoints/painel_streaming` realmente permite **reiniciar o Structured Streaming sem reler mensagens antigas e sem duplicar nem perder dados**, executamos um experimento controlado:
# 1. Registramos o total atual no painel (`vendas_antes`, `itens_antes`, `faturamento_antes`) e o último `endOffset` salvo pelo checkpoint.
# 2. Publicamos **1.000 novos eventos válidos (`status = "pago"`)** no tópico `vendas` com `id_evento` inéditos e *timestamps* posteriores à última janela.
# 3. Reiniciamos a query de streaming apontando para o **mesmo `checkpointLocation`** e verificamos:
#    - `numInputRows` processados após o reinício é **exatamente 1.000** (não releu os 306 mil eventos anteriores);
#    - o total final do painel é **exatamente** `antes + delta_1000_eventos`.

# %%
# ==============================================================================
# ETAPA 4.1C: EXPERIMENTO DE REINÍCIO DO STREAMING COM O MESMO CHECKPOINT
# ==============================================================================
import json
from confluent_kafka import Producer as KafkaProducer

# 1. Estado do painel antes do reinício
estado_antes = spark.sql("""
    SELECT
        SUM(qtd_vendas) AS vendas,
        SUM(itens_vendidos) AS itens,
        CAST(SUM(faturamento) AS DECIMAL(14,2)) AS faturamento
    FROM painel_vendas_tempo_real
""").collect()[0]

ultimo_progresso_inicial = [p for p in query_painel.recentProgress if p.get("numInputRows", 0) > 0][-1]
end_offset_antes = ultimo_progresso_inicial["sources"][0]["endOffset"]

# 2. Publica exatamente 1.000 novos eventos válidos ('pago') com id_evento inéditos
QTD_NOVOS_EVENTOS_CKPT = 1_000
run_tag = int(time.time())
produtor_ckpt = KafkaProducer({"bootstrap.servers": KAFKA_BOOTSTRAP, "linger.ms": 10})

delta_itens_esperado = 0
delta_fat_esperado = Decimal("0.00")
base_ts_novos = time.strptime("2026-11-05T14:00:00", "%Y-%m-%dT%H:%M:%S")
ts_epoch_base = int(time.mktime(base_ts_novos))

for idx in range(QTD_NOVOS_EVENTOS_CKPT):
    ev_id = f"E_CKPT_{run_tag}_{idx:04d}"
    qtd_ev = (idx % 3) + 1
    preco_ev = 289.90
    desc_ev = 0.10 if (idx % 5 == 0) else 0.0
    ts_str = time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(ts_epoch_base + idx))

    payload = {
        "id_evento": ev_id,
        "id_pedido": f"P_CKPT_{run_tag}_{idx:04d}",
        "sku": "SKU-001",
        "quantidade": qtd_ev,
        "preco_unitario": preco_ev,
        "cliente_id": f"C{(idx % 50) + 1:04d}",
        "canal": ["site", "app", "loja"][idx % 3],
        "forma_pagamento": "pix",
        "status": "pago",
        "desconto": desc_ev,
        "frete": 0.0,
        "uf": "SP",
        "ts_evento": ts_str,
    }
    produtor_ckpt.produce(KAFKA_TOPIC, key=ev_id, value=json.dumps(payload))
    delta_itens_esperado += qtd_ev
    delta_fat_esperado += Decimal(str(round(qtd_ev * preco_ev * (1.0 - desc_ev), 2)))

produtor_ckpt.flush()
print(f"[CHECKPOINT TEST] {QTD_NOVOS_EVENTOS_CKPT:,} novos eventos publicados no tópico '{KAFKA_TOPIC}'.")
print(f"  Delta esperado -> +1,000 vendas | +{delta_itens_esperado:,} itens | +R$ {delta_fat_esperado:,.2f}")

# 3. Reinicia o Structured Streaming apontando para o MESMO checkpointLocation
df_stream_kafka_reinicio = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", 50_000)
    .load()
)

df_stream_reinicio_limpo = transformar_vendas_pagas_enriquecidas(
    parsear_e_classificar_eventos(df_stream_kafka_reinicio),
    df_catalogo,
    modo_streaming=True,
)

df_painel_reinicio = (
    df_stream_reinicio_limpo
    .groupBy(F.window("ts_evento_ts", "1 hour").alias("janela"), F.col("categoria"), F.col("canal"))
    .agg(
        F.count("*").alias("qtd_vendas"),
        F.sum("quantidade").alias("itens_vendidos"),
        F.sum("valor_liquido").alias("faturamento"),
    )
    .select(
        F.col("janela.start").alias("inicio_janela"),
        F.col("janela.end").alias("fim_janela"),
        "categoria",
        "canal",
        "qtd_vendas",
        "itens_vendidos",
        "faturamento",
    )
)

query_painel_reinicio = (
    df_painel_reinicio
    .writeStream
    .queryName("painel_vendas_tempo_real")
    .format("memory")
    .outputMode("complete")
    .option("checkpointLocation", str(PATH_CHECKPOINT_STREAM))
    .trigger(availableNow=True)
    .start()
)
query_painel_reinicio.awaitTermination()

progresso_reinicio = [p for p in query_painel_reinicio.recentProgress if p.get("numInputRows", 0) > 0]
linhas_lidas_reinicio = sum(p["numInputRows"] for p in progresso_reinicio)
start_offset_reinicio = progresso_reinicio[0]["sources"][0]["startOffset"]

estado_depois = spark.sql("""
    SELECT
        SUM(qtd_vendas) AS vendas,
        SUM(itens_vendidos) AS itens,
        CAST(SUM(faturamento) AS DECIMAL(14,2)) AS faturamento
    FROM painel_vendas_tempo_real
""").collect()[0]

print("\n=== RESULTADO DO REINÍCIO COM CHECKPOINT ===")
print(f"Mensagens lidas do Kafka após reinício : {linhas_lidas_reinicio:,} (esperado: {QTD_NOVOS_EVENTOS_CKPT:,})")
print(f"Offset inicial pós-reinício == Offset final pré-reinício? {start_offset_reinicio == end_offset_antes}")
print(f"Vendas antes : {estado_antes['vendas']:>10,} -> depois: {estado_depois['vendas']:>10,} (delta = +{estado_depois['vendas'] - estado_antes['vendas']:,})")
print(f"Itens antes  : {estado_antes['itens']:>10,} -> depois: {estado_depois['itens']:>10,} (delta = +{estado_depois['itens'] - estado_antes['itens']:,})")
print(f"Faturamento  : R$ {estado_antes['faturamento']:>12,.2f} -> R$ {estado_depois['faturamento']:>12,.2f} (delta = +R$ {estado_depois['faturamento'] - estado_antes['faturamento']:,.2f})")

# %% [markdown]
# ### 4.2 Benchmarks Estruturados de Desempenho
#
# Executamos **3 comparações experimentais rigorosas**, cada uma com **1 rodada de aquecimento (*warm-up*) descartada** seguida da **mediana de 5 execuções cronometradas** (`time.perf_counter()`) e inspeção do plano físico (`.explain()`):
# 1. **Comparação 1 (Mitigação de *Data Skew* no Join):** Join entre eventos de venda e catálogo **sem Broadcast** (`SortMergeJoin` sofrendo com o *skew* de ~40% em `SKU-001`) vs. **com `F.broadcast()`** (`BroadcastHashJoin` sem *shuffle* da tabela fato).
# 2. **Comparação 2 (`spark.sql.shuffle.partitions`):** `200` partições (padrão Spark para clusters grandes) vs. `8` partições (ajustado para `local[*]`) em uma agregação pesada multi-métrica por cliente (`countDistinct` + somas + ordenação).
# 3. **Comparação 3 (Bônus — *Partition Pruning* no Parquet):** Consulta filtrando um único dia (`data_venda = '2026-11-02'`) sobre um Parquet **sem `partitionBy`** (*Full Scan*) vs. **com `partitionBy("data_venda")`** (*Partition Pruning*).

# %%
# ==============================================================================
# ETAPA 4.2: BENCHMARKS DE DESEMPENHO (1 WARM-UP + MEDIANA DE 5 EXECUÇÕES)
# ==============================================================================
N_RODADAS_BENCHMARK = 5
resultados_benchmarks = {}


def medir_cenario(nome_cenario: str, fn_construir_df, n_runs: int = N_RODADAS_BENCHMARK) -> dict:
    """Executa 1 warm-up + n_runs execuções materializadas via .noop write, registrando plano e estatísticas."""
    # Captura plano físico formatado
    df_exemplo = fn_construir_df()
    plano_str = df_exemplo._sc._jvm.PythonSQLUtils.explainString(df_exemplo._jdf.queryExecution(), "simple")

    # 1 rodada de aquecimento (JIT / metadados / cache de sistema operacional)
    df_warmup = fn_construir_df()
    df_warmup.write.format("noop").mode("overwrite").save()

    tempos = []
    for _ in range(n_runs):
        t_ini = time.perf_counter()
        df_exec = fn_construir_df()
        df_exec.write.format("noop").mode("overwrite").save()
        tempos.append(time.perf_counter() - t_ini)

    mediana = statistics.median(tempos)
    media = statistics.mean(tempos)
    minimo = min(tempos)
    maximo = max(tempos)

    print(f"[{nome_cenario}]")
    print(f"  Tempos ({n_runs} runs): {[round(t, 4) for t in tempos]}")
    print(f"  Mediana: {mediana:.4f}s | Média: {media:.4f}s | Mín: {minimo:.4f}s | Máx: {maximo:.4f}s")

    info = {
        "cenario": nome_cenario,
        "tempos": tempos,
        "mediana": mediana,
        "media": media,
        "minimo": minimo,
        "maximo": maximo,
        "plano": plano_str,
    }
    resultados_benchmarks[nome_cenario] = info
    return info


# Prepara DataFrame fato enxuto em disco (apenas colunas brutas da venda, sem dados do catálogo)
# e recarrega o catálogo sem cache para comparação justa dos joins
df_catalogo.unpersist()

# --- COMPARAÇÃO 1: JOIN SEM BROADCAST (SortMergeJoin) VS. COM BROADCAST (BroadcastHashJoin) ---
print("======================================================================")
print("COMPARAÇÃO 1: JOIN VENDAS x CATÁLOGO SEM BROADCAST VS. COM BROADCAST")
print("======================================================================")

# Desabilita auto-broadcast (estático e adaptativo AQE) para forçar SortMergeJoin no cenário base
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
spark.conf.set("spark.sql.adaptive.autoBroadcastJoinThreshold", "-1")
spark.conf.set("spark.sql.shuffle.partitions", "16")


def query_join_sem_broadcast() -> DataFrame:
    vendas_fatos = spark.read.parquet(str(PATH_PARQUET_VENDAS)).select(
        "id_evento", "sku", "quantidade", "valor_liquido"
    )
    cat = spark.read.option("header", True).schema(SCHEMA_CATALOGO).csv(str(PATH_CATALOGO))
    return (
        vendas_fatos
        .join(cat, on="sku", how="inner")
        .groupBy("categoria", "nome")
        .agg(F.sum("quantidade").alias("itens"), F.sum("valor_liquido").alias("receita"))
    )


def query_join_com_broadcast() -> DataFrame:
    vendas_fatos = spark.read.parquet(str(PATH_PARQUET_VENDAS)).select(
        "id_evento", "sku", "quantidade", "valor_liquido"
    )
    cat = spark.read.option("header", True).schema(SCHEMA_CATALOGO).csv(str(PATH_CATALOGO))
    return (
        vendas_fatos
        .join(F.broadcast(cat), on="sku", how="inner")
        .groupBy("categoria", "nome")
        .agg(F.sum("quantidade").alias("itens"), F.sum("valor_liquido").alias("receita"))
    )


b1_sem = medir_cenario("1A_Join_Sem_Broadcast", query_join_sem_broadcast)
b1_com = medir_cenario("1B_Join_Com_Broadcast", query_join_com_broadcast)
ganho_b1 = b1_sem["mediana"] / b1_com["mediana"]
print(f"--> Speedup Com Broadcast vs. Sem Broadcast (pela mediana): {ganho_b1:.2f}x\n")

print("--- Plano de Execução (.explain) 1A: SEM Broadcast (SortMergeJoin) ---")
query_join_sem_broadcast().explain()

print("--- Plano de Execução (.explain) 1B: COM Broadcast (BroadcastHashJoin) ---")
query_join_com_broadcast().explain()

# Restaura limiar padrão de auto-broadcast (10 MB)
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(10 * 1024 * 1024))
spark.conf.set("spark.sql.adaptive.autoBroadcastJoinThreshold", str(10 * 1024 * 1024))

# --- COMPARAÇÃO 2: SHUFFLE PARTITIONS = 200 (PADRÃO) VS. 8 (AJUSTADO PARA LOCAL) ---
print("\n======================================================================")
print("COMPARAÇÃO 2: SPARK.SQL.SHUFFLE.PARTITIONS = 200 VS. 8 (AGREGAÇÃO PESADA)")
print("======================================================================")

# Desabilita temporariamente coalesce automático de partições do AQE para medir fielmente
# o escalonamento real das 200 vs. 8 partições de shuffle (mesmo comportamento do Streaming)
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "false")


def query_agregacao_pesada_clientes() -> DataFrame:
    return (
        spark.read.parquet(str(PATH_PARQUET_VENDAS))
        .groupBy("cliente_id", "uf")
        .agg(
            F.countDistinct("id_pedido").alias("pedidos_distintos"),
            F.countDistinct("sku").alias("skus_distintos"),
            F.sum("quantidade").alias("total_itens"),
            F.sum("valor_liquido").alias("faturamento_liquido"),
        )
        .orderBy(F.desc("faturamento_liquido"))
    )


spark.conf.set("spark.sql.shuffle.partitions", "200")
b2_200 = medir_cenario("2A_Shuffle_Partitions_200", query_agregacao_pesada_clientes)
print("--- Plano de Execução (.explain) 2A: shuffle.partitions = 200 ---")
query_agregacao_pesada_clientes().explain()

spark.conf.set("spark.sql.shuffle.partitions", "8")
b2_8 = medir_cenario("2B_Shuffle_Partitions_8", query_agregacao_pesada_clientes)
print("--- Plano de Execução (.explain) 2B: shuffle.partitions = 8 ---")
query_agregacao_pesada_clientes().explain()

ganho_b2 = b2_200["mediana"] / b2_8["mediana"]
print(f"--> Speedup Shuffle=8 vs. Shuffle=200 (pela mediana): {ganho_b2:.2f}x\n")

# Restaura AQE coalescePartitions para uso geral
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")

# --- COMPARAÇÃO 3 (OPCIONAL/BÔNUS): PARQUET SEM PARTITIONBY VS. COM PARTITIONBY (PRUNING) ---
print("======================================================================")
print("COMPARAÇÃO 3 (BÔNUS): PARQUET SEM PARTITIONBY VS. COM PARTITIONBY")
print("======================================================================")

# Grava uma cópia sem particionamento de diretório (mesmo número de arquivos = 5) para comparação justa
(
    spark.read.parquet(str(PATH_PARQUET_VENDAS))
    .repartition(5)
    .write
    .mode("overwrite")
    .parquet(str(PATH_PARQUET_SEM_PARTICAO))
)

DATA_FILTRO = "2026-11-02"


def query_parquet_sem_particao() -> DataFrame:
    return (
        spark.read.parquet(str(PATH_PARQUET_SEM_PARTICAO))
        .filter(F.col("data_venda") == F.lit(DATA_FILTRO).cast("date"))
        .groupBy("categoria", "canal")
        .agg(F.sum("quantidade").alias("itens"), F.sum("valor_liquido").alias("receita"))
    )


def query_parquet_com_particao() -> DataFrame:
    return (
        spark.read.parquet(str(PATH_PARQUET_VENDAS))
        .filter(F.col("data_venda") == F.lit(DATA_FILTRO).cast("date"))
        .groupBy("categoria", "canal")
        .agg(F.sum("quantidade").alias("itens"), F.sum("valor_liquido").alias("receita"))
    )


b3_sem = medir_cenario("3A_Parquet_Sem_PartitionBy", query_parquet_sem_particao)
b3_com = medir_cenario("3B_Parquet_Com_PartitionBy", query_parquet_com_particao)
ganho_b3 = b3_sem["mediana"] / b3_com["mediana"]
print(f"--> Speedup Com PartitionBy vs. Sem PartitionBy (pela mediana): {ganho_b3:.2f}x\n")

print("--- Plano de Execução (.explain) 3A: Parquet SEM partitionBy (PushedFilters em arquivo) ---")
query_parquet_sem_particao().explain()

print("--- Plano de Execução (.explain) 3B: Parquet COM partitionBy (PartitionFilters no diretório) ---")
query_parquet_com_particao().explain()

print("\n=== TABELA CONSOLIDADA DOS BENCHMARKS (MEDIANA DE 5 EXECUÇÕES APÓS WARM-UP) ===")
spark.createDataFrame(
    [
        (
            k,
            len(v["tempos"]),
            round(v["mediana"], 4),
            round(v["media"], 4),
            round(v["minimo"], 4),
            round(v["maximo"], 4),
        )
        for k, v in resultados_benchmarks.items()
    ],
    ["cenario", "rodadas", "mediana_s", "media_s", "min_s", "max_s"],
).show(truncate=False)

# %% [markdown]
# ## Etapa 5: Suíte de Validação e Testes Automatizados de Ponta a Ponta (`assert`)
#
# Esta célula executa uma bateria automatizada de testes de engenharia que comprova formalmente o atendimento de **100% dos requisitos técnicos e de qualidade de dados**:
# 1. Leitura bem-sucedida do tópico Kafka `vendas`.
# 2. Criação física e não-vacuidade dos arquivos Parquet (`vendas_parquet` e `quarentena_vendas`) e dos subdiretórios de `checkpoint` do Structured Streaming (`offsets`, `commits`, `state`), além do controle de *small files*.
# 3. Ausência absoluta de nulos críticos, JSONs corrompidos, valores negativos/zerados, status não-pagos e duplicatas de `id_evento` no Parquet final, mais equação exata de conservação de registros do Kafka.
# 4. Validação de retorno (`count() > 0`) e integridade dos 4 relatórios históricos da Etapa 3.
# 5. Consistência financeira e volumétrica entre Batch e Streaming dentro da tolerância (`<= R$ 0,01`).
# 6. Execução completa de todas as iterações dos benchmarks e verificação dos planos físicos gerados.

# %%
# ==============================================================================
# ETAPA 5: SUÍTE AUTOMATIZADA DE TESTES DE PONTA A PONTA
# ==============================================================================
testes_executados = []


def registrar_teste(nome: str, condicao: bool, detalhe: str = "") -> None:
    assert condicao, f"[FALHA NO TESTE] {nome} -> {detalhe}"
    testes_executados.append((nome, "PASSOU", detalhe))
    print(f"[PASS] {nome}" + (f" ({detalhe})" if detalhe else ""))


print("Iniciando suíte de validação automatizada de ponta a ponta...\n")

# 1. Verifica leitura do tópico Kafka 'vendas'
contagem_kafka_check = (
    spark.read.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", "earliest")
    .option("endingOffsets", "latest")
    .load()
    .count()
)
registrar_teste(
    "1. Leitura do tópico Kafka 'vendas'",
    contagem_kafka_check > 0,
    f"{contagem_kafka_check:,} mensagens lidas",
)

# 2. Verifica criação e conteúdo em disco do Parquet e Checkpoints + controle de small files
particoes_parquet = list(PATH_PARQUET_VENDAS.glob("data_venda=*"))
arquivos_parquet = list(PATH_PARQUET_VENDAS.rglob("*.parquet"))
bytes_parquet = sum(p.stat().st_size for p in arquivos_parquet)
registrar_teste(
    "2A. Diretório './output/vendas_parquet' particionado e não vazio",
    PATH_PARQUET_VENDAS.exists() and len(particoes_parquet) > 0 and len(arquivos_parquet) > 0 and bytes_parquet > 0,
    f"{len(particoes_parquet)} partições, {len(arquivos_parquet)} arquivos, {bytes_parquet:,} bytes",
)

max_arqs_por_particao = max(len(list(p.glob("*.parquet"))) for p in particoes_parquet)
registrar_teste(
    "2B. Prevenção de Small Files no Parquet particionado",
    max_arqs_por_particao <= 2,
    f"máx {max_arqs_por_particao} arquivo(s) Parquet por partição data_venda",
)

arquivos_quarentena = list(PATH_PARQUET_QUARENTENA.rglob("*.parquet"))
registrar_teste(
    "2C. Diretório './output/quarentena_vendas' criado e populado",
    PATH_PARQUET_QUARENTENA.exists() and len(arquivos_quarentena) > 0,
    f"{len(arquivos_quarentena)} arquivo(s) na quarentena",
)

subpastas_ckpt = ["offsets", "commits", "state"]
ckpt_valido = PATH_CHECKPOINT_STREAM.exists() and all(
    (PATH_CHECKPOINT_STREAM / sub).exists() and any((PATH_CHECKPOINT_STREAM / sub).iterdir())
    for sub in subpastas_ckpt
)
registrar_teste(
    "2D. Diretório de Checkpoint do Streaming íntegro (offsets, commits, state)",
    ckpt_valido,
    str(PATH_CHECKPOINT_STREAM),
)

# 3. Verifica qualidade rigorosa do Parquet final (zero nulos, zero corrompidos, zero duplicatas, regras válidas)
df_check_final = spark.read.parquet(str(PATH_PARQUET_VENDAS))
total_final = df_check_final.count()
id_eventos_unicos_final = df_check_final.select("id_evento").distinct().count()

registrar_teste(
    "3A. Parquet final contém vendas válidas",
    total_final > 0,
    f"{total_final:,} registros limpos",
)

registrar_teste(
    "3B. Zero duplicatas de 'id_evento' no Parquet final",
    total_final == id_eventos_unicos_final,
    f"total={total_final:,} == distintos={id_eventos_unicos_final:,}",
)

registrar_colunas_obrigatorias = [
    "id_evento", "id_pedido", "ts_evento_ts", "data_venda", "cliente_id",
    "sku", "nome_produto", "categoria", "quantidade", "preco_unitario",
    "desconto", "frete", "valor_liquido", "canal", "forma_pagamento", "uf", "status",
]
cond_qualquer_nulo = None
for col_name in registrar_colunas_obrigatorias:
    c_expr = F.col(col_name).isNull()
    cond_qualquer_nulo = c_expr if cond_qualquer_nulo is None else (cond_qualquer_nulo | c_expr)

qtd_nulos_finais = df_check_final.filter(cond_qualquer_nulo).count()
registrar_teste(
    "3C. Zero registros nulos críticos no Parquet final",
    qtd_nulos_finais == 0,
    f"nulos encontrados={qtd_nulos_finais}",
)

qtd_regras_violadas = df_check_final.filter(
    (F.col("quantidade") <= 0)
    | (F.col("preco_unitario") <= 0)
    | (F.col("desconto") < 0)
    | (F.col("desconto") >= 1)
    | (F.col("frete") < 0)
    | (F.col("valor_liquido") <= 0)
    | (F.col("status") != "pago")
).count()
registrar_teste(
    "3D. Zero JSONs corrompidos, valores negativos/zerados ou vendas canceladas/devolvidas no Parquet",
    ("_corrupt_record" not in df_check_final.columns) and (qtd_regras_violadas == 0),
    f"violações={qtd_regras_violadas}",
)

soma_conciliacao = qtd_quarentena + qtd_duplicatas_removidas + qtd_cancelados_devolvidos + total_final
registrar_teste(
    "3E. Equação de conservação 100% das mensagens do Kafka",
    soma_conciliacao == total_lido_batch,
    f"{qtd_quarentena:,} + {qtd_duplicatas_removidas:,} + {qtd_cancelados_devolvidos:,} + {total_final:,} == {total_lido_batch:,}",
)

# 4. Verifica que os 4 relatórios históricos retornam linhas válidas (count() > 0)
cnt_r1 = df_rel1_produtos.count()
cnt_r2 = df_rel2_dia_categoria.count()
cnt_r3 = df_rel3_canal_uf.count()
cnt_r4 = df_rel4_clientes.count()

registrar_teste("4A. Relatório 1 (Produtos mais vendidos) populado", cnt_r1 == qtd_catalogo and cnt_r1 > 0, f"{cnt_r1} produtos")
registrar_teste("4B. Relatório 2 (Faturamento por dia e categoria) populado", cnt_r2 > 0, f"{cnt_r2} linhas")
registrar_teste("4C. Relatório 3 (Faturamento por canal e UF) populado", cnt_r3 > 0, f"{cnt_r3} linhas")
registrar_teste("4D. Relatório 4 (Ranking de clientes) populado", cnt_r4 > 0, f"{cnt_r4:,} clientes")

# 5. Verifica consistência Batch vs. Streaming (global e por categoria)
tolerancia_reais = Decimal("0.01")
registrar_teste(
    "5A. Consistência de faturamento Batch vs. Streaming dentro da tolerância",
    abs(diff_faturamento) <= tolerancia_reais,
    f"diferença R$ {diff_faturamento:.2f} <= tolerância R$ {tolerancia_reais:.2f}",
)
registrar_teste(
    "5B. Consistência exata de itens vendidos e eventos Batch vs. Streaming",
    diff_itens == 0 and diff_vendas == 0,
    f"diff_itens={diff_itens}, diff_vendas={diff_vendas}",
)
max_diff_cat = df_consistencia_categoria.agg(F.max(F.abs(F.col("diff_faturamento")))).collect()[0][0]
registrar_teste(
    "5C. Consistência Batch vs. Streaming validada em 100% das categorias",
    max_diff_cat <= tolerancia_reais,
    f"maior diferença entre categorias = R$ {max_diff_cat:.2f}",
)
registrar_teste(
    "5D. Reinício com Checkpoint processou apenas os 1.000 eventos novos sem reler nem duplicar",
    (linhas_lidas_reinicio == QTD_NOVOS_EVENTOS_CKPT)
    and (start_offset_reinicio == end_offset_antes)
    and (estado_depois["vendas"] == estado_antes["vendas"] + QTD_NOVOS_EVENTOS_CKPT)
    and (estado_depois["itens"] == estado_antes["itens"] + delta_itens_esperado)
    and (abs(estado_depois["faturamento"] - (estado_antes["faturamento"] + delta_fat_esperado)) <= tolerancia_reais),
    f"lidos={linhas_lidas_reinicio:,}, delta_vendas=+{estado_depois['vendas'] - estado_antes['vendas']:,}, delta_fat=+R$ {estado_depois['faturamento'] - estado_antes['faturamento']:,.2f}",
)
registrar_teste(
    "5E. Contraste de Watermark comprova perda com 10 minutes vs. perda zero com 2 hours",
    (diff_vendas == 0) and (perda_vendas_wm10 > 0) and (perda_fat_wm10 > 0),
    f"WM 2h perda=0 | WM 10min perda={perda_vendas_wm10:,} vendas (R$ {perda_fat_wm10:,.2f})",
)

# 6. Verifica execução completa e validade dos Benchmarks
cenarios_esperados = [
    "1A_Join_Sem_Broadcast",
    "1B_Join_Com_Broadcast",
    "2A_Shuffle_Partitions_200",
    "2B_Shuffle_Partitions_8",
    "3A_Parquet_Sem_PartitionBy",
    "3B_Parquet_Com_PartitionBy",
]
benchmarks_ok = all(
    c in resultados_benchmarks
    and len(resultados_benchmarks[c]["tempos"]) == N_RODADAS_BENCHMARK
    and resultados_benchmarks[c]["mediana"] > 0
    for c in cenarios_esperados
)
registrar_teste(
    "6A. Benchmarks executaram todas as iterações com métricas válidas",
    benchmarks_ok,
    f"{len(cenarios_esperados)} cenários x {N_RODADAS_BENCHMARK} rodadas (+ warm-up)",
)

registrar_teste(
    "6B. Planos físicos confirmam SortMergeJoin vs. BroadcastHashJoin e PartitionFilters",
    ("SortMergeJoin" in resultados_benchmarks["1A_Join_Sem_Broadcast"]["plano"])
    and ("BroadcastHashJoin" in resultados_benchmarks["1B_Join_Com_Broadcast"]["plano"])
    and ("PartitionFilters" in resultados_benchmarks["3B_Parquet_Com_PartitionBy"]["plano"]),
    "Operadores físicos verificados via queryExecution",
)

print("\n======================================================================")
print(f"SUCESSO TOTAL: {len(testes_executados)}/{len(testes_executados)} TESTES AUTOMATIZADOS APROVADOS!")
print("======================================================================")
