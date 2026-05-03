from ksqldb import KSQLdbClient


client = KSQLdbClient('http://localhost:8088')

def setup_infrastructure():
    print("Configurando streams en ksqlDB")

    limpieza = [
        "DROP STREAM IF EXISTS clientes_premium;",
        "DROP STREAM IF EXISTS stream_credito_raw;"
    ]

    stream_source = """
    CREATE STREAM IF NOT EXISTS stream_credito_raw (
        ID INTEGER,
        Age INTEGER,
        Experience INTEGER,
        Income INTEGER,
        Education INTEGER,
        "Personal Loan" INTEGER,
        CCAvg INTEGER
    ) WITH (
        KAFKA_TOPIC='clientes',
        VALUE_FORMAT='JSON'
    );
    """
    stream_transformado = """
    CREATE STREAM IF NOT EXISTS clientes_premium AS
        SELECT 
            ID, 
            Age,
            Experience,
            Income,
            (Income / 12) AS Income_Monthly, 
            Education,
            `Personal Loan` AS Personal_loan,
            CCAvg
        FROM stream_credito_raw
        WHERE Education > 1;
    """

    try:

        for cmd in limpieza:
            client.ksql(cmd)
            client.ksql(stream_source)
        print("✅ Stream de origen listo.")
        
        client.ksql(stream_transformado)
        print("✅ Stream de transformación creado con éxito.")
        
    except Exception as e:
        print(f"❌ Error configurando ksqlDB: {e}")

if __name__ == "__main__":
    setup_infrastructure()