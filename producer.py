from confluent_kafka import Producer
import json
import time
import pandas as pd

df=pd.read_csv("Model_creditoPersonal.csv")

config = {
    'bootstrap.servers': 'localhost:29092',
    'client.id': 'producer-jorge'
}

producer = Producer(config)

def aviso_entrega(err, msg):
    if err is not None:
        print(f"❌ Error al enviar: {err}")
    else:
        print(f"✅ Mensaje en tópico '{msg.topic()}' | Valor: {msg.value().decode('utf-8')}")

print("🚀 Iniciando Productor... (Ctrl+C para detener)")

try:
    for i in df.index:
        datos = df.iloc[i].to_dict()
        
        producer.produce(
            'clientes', 
            key=str(datos['ID']), 
            value=json.dumps(datos), 
            callback=aviso_entrega
        )
        
        producer.poll(0)
        time.sleep(3)
        
except KeyboardInterrupt:
    print("\n🛑 Productor detenido.")
finally:
    producer.flush()