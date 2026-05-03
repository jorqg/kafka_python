import sqlite3

def crear_base_de_datos():
    
    conn = sqlite3.connect('clientes_banco.db')
    cursor = conn.cursor()

    cursor.execute('''
        CREATE TABLE IF NOT EXISTS clientes (
            id INTEGER PRIMARY KEY,
            age INTEGER,
            experience INTEGER,
            income INTEGER,
            income_monthly INTEGER,
            education INTEGER,
            personal_loan INTEGER,
            ccavg INTEGER
        )
    ''')
    conn.commit()
    
    conn.close()

if __name__ == "__main__":
    crear_base_de_datos()