from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F


def create_spark_session(app_name: str, config: dict = None) -> SparkSession:
    builder = SparkSession.builder.appName(app_name)

    if config:
        if 'master' in config:
            builder = builder.master(config['master'])

        for key, value in config.items():
            print(key)
            if key.startswith(("spark.", "spark.hadoop.")):
                builder = builder.config(key, value)

    spark = builder.getOrCreate()

    spark.sparkContext.setLogLevel(config.get("log_level", "WARN") if config else "WARN")

    return spark


def save_iceberg_table(spark: SparkSession, df, table_name, primary_keys, partitions=None, catalog="lakehouse") -> None:
    """
    Cria automaticamente o namespace se não existir e salva/atualiza uma tabela Iceberg no catálogo.
    """

    # Garante formato correto: catalog.namespace.table
    # Se o usuário passar apenas "tabela", assume "default"
    if "." not in table_name:
        namespace = "default"
        table = table_name
        full_table_name = f"{catalog}.{namespace}.{table}"
    else:
        namespace, table = table_name.split(".", 1)
        full_table_name = f"{catalog}.{namespace}.{table}"

    # --- Garante que o namespace existe ---
    try:
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {catalog}.{namespace}")
        print(f"✅ Namespace {catalog}.{namespace} verificado/criado.")
    except Exception as e:
        print(f"⚠️ Falha ao garantir namespace {catalog}.{namespace}: {e}")

    # --- Checa se a tabela já existe ---
    try:
        _ = spark.table(full_table_name)
        table_exists = True
    except Exception:
        table_exists = False

    # --- Criação da tabela ---
    if not table_exists:
        writer = df.writeTo(full_table_name).using("iceberg")
        if partitions:
            writer = writer.partitionedBy(*partitions)
        writer.create()
        rows = df.count()
        print(f"✅ Criada tabela {full_table_name} com {rows} linhas.")
        return

    # --- Caso já exista: merge/upsert ---
    print(f"🔄 Tabela {full_table_name} já existe — executando UPSERT...")

    alias_target = "target"
    alias_source = "source"

    merge_condition = " AND ".join([
        f"{alias_target}.{pk} = {alias_source}.{pk}" for pk in primary_keys
    ])

    try:
        target = spark.table(full_table_name).alias(alias_target)
        source = df.alias(alias_source)

        merge_builder = (
            target.merge(source, merge_condition)
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
        )

        # Compatibilidade com Spark 3.3+ e Iceberg 1.3+
        try:
            merge_result = merge_builder.executeWithResult()
            metrics = merge_result.summary()
        except AttributeError:
            merge_builder.execute()
            metrics = {}

        print(f"✅ Upsert concluído em {full_table_name}")
        print(f"→ Linhas inseridas: {metrics.get('rows_inserted', 'N/A')}")
        print(f"→ Linhas atualizadas: {metrics.get('rows_updated', 'N/A')}")
        if metrics.get("rows_deleted", 0):
            print(f"→ Linhas removidas: {metrics['rows_deleted']}")

    except Exception as e:
        print(f"❌ Erro durante merge em {full_table_name}: {e}")




def rename_columns(df, columns: dict):
    print("Renaming columns...")
    df_final = df.withColumnsRenamed(columns)
    return df_final
