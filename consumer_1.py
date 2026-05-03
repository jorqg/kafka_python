from confluent_kafka import Consumer
import sqlite3
import json




# 'auto.offset.reset': 'earliest' lee desde el principio si es un grupo nuevo
topic='CLIENTES_PREMIUM'

config = {
    'bootstrap.servers': 'localhost:29092',
    'group.id': 'grupo-1',
    'auto.offset.reset': 'earliest', 
    'enable.auto.commit': True,
}

consumer = Consumer(config)
consumer.subscribe([topic])

print(f"Escuchando mensajes en el tópico '{topic}'...")

try:
    
    conn = sqlite3.connect('clientes_banco.db')
    cursor = conn.cursor()

    while True:
        msg = consumer.poll(1.0)
        if msg is None: continue
        if msg.error():
            print(f"Error: {msg.error()}")
            continue

        data = json.loads(msg.value().decode('utf-8'))
         
        val_id = data.get('ID')
        val_age = data.get('AGE')
        val_exp=data.get('EXPERIENCE')
        val_income=data.get('INCOME')
        val_income_monthly = data.get('INCOME_MONTHLY')
        val_edu = data.get('EDUCATION')
        val_personal_loan = data.get('PERSONAL_LOAN')
        val_ccavg = data.get('CCAVG')

        print(f"Procesando ID: {val_id}")

        try:
            
            cursor.execute('''
                INSERT INTO clientes (id, age, experience, income, income_monthly, education, personal_loan, ccavg) 
                VALUES (?, ?, ?, ?,?,?,?,?)
            ''', (val_id, val_age, val_exp, val_income, val_income_monthly, val_edu, val_personal_loan, val_ccavg ))
            
            conn.commit()
        except sqlite3.IntegrityError:
            print(f"⚠️ El ID {val_id} ya existe en la DB, saltando...")
        except Exception as e:
            print(f"❌ Error al insertar: {e}")

except KeyboardInterrupt:
    print("\n🛑 Consumidor detenido.")
finally:
    conn.close()
    consumer.close()