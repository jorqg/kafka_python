import sqlite3

def consultar_datos():
    try:
        
        conn = sqlite3.connect('clientes_banco.db')
        cursor = conn.cursor()

        print("--- Contenido de la tabla 'clientes' ---")
        cursor.execute("SELECT * FROM clientes LIMIT 20;")
        
        filas = cursor.fetchall()
        
        if not filas:
            print("La tabla está vacía. ¿Está el consumidor encendido?")
        else:
            for fila in filas:
                print(fila)
        
        cursor.execute("SELECT COUNT(*) FROM clientes;")
        total = cursor.fetchone()[0]
        print(f"\n📊 Total de registros en la base de datos: {total}")
        #cursor.execute("drop table if exists clientes;")

    except sqlite3.Error as e:
        print(f"❌ Error al leer SQLite")
    finally:
        conn.close()

if __name__ == "__main__":
    consultar_datos()