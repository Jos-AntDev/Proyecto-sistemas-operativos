"""
    SISTEMAS OPERATIVOS II
    ----------------------
    28 / 11 / 2025

Edgar 
Mauricio 
Pablo
José Antonio

"""

import os
import sqlite3
import sys
import shutil

# --- Utils para acceder a recursos empaquetados ---
def resource_path(relative_path):
    """Devuelve ruta absoluta a un recurso (compatible con PyInstaller)."""
    try:
        base_path = sys._MEIPASS  # Carpeta temporal creada por PyInstaller
    except AttributeError:
        base_path = os.path.dirname(os.path.abspath(__file__))
    return os.path.join(base_path, relative_path)

# --- Carpetas externas donde vivirá la DB ---
APP_DATA = os.path.join(os.path.expanduser("~"), "MiNodoDistribuido")
BASE_DIR = os.path.join(APP_DATA, "data")
DB_PATH = os.path.join(BASE_DIR, "nodo.db")

# --- Rutas del SQL ---
INIT_SQL_PACKAGED = resource_path("init_sqlite.sql")
INIT_SQL_LOCAL = os.path.join(BASE_DIR, "init_sqlite.sql")


def copy_sql_file():
    """Copia el archivo SQL desde el ejecutable a la carpeta externa."""
    try:
        if not os.path.exists(INIT_SQL_LOCAL):
            shutil.copy(INIT_SQL_PACKAGED, INIT_SQL_LOCAL)
            print("[DB] Copiado init_sqlite.sql a:", INIT_SQL_LOCAL)
        return INIT_SQL_LOCAL
    except Exception as e:
        print("[DB ERROR] No se pudo copiar el archivo SQL:", e)
        return None


def get_connection():
    """Devuelve una conexión SQLite e inicializa DB si no existe."""
    if not os.path.exists(BASE_DIR):
        os.makedirs(BASE_DIR)

    if not os.path.exists(DB_PATH):
        print("[DB] Creando base de datos por primera vez...")
        conn = sqlite3.connect(DB_PATH)
        cursor = conn.cursor()

        sql_file = copy_sql_file()
        if sql_file:
            print("[DB] Ejecutando init_sqlite.sql...")
            try:
                with open(sql_file, "r", encoding="utf-8") as f:
                    cursor.executescript(f.read())
                print("[DB] Base inicializada correctamente.")
            except Exception as e:
                print("[DB ERROR] Falló al ejecutar el script SQL:", e)

        conn.commit()
        conn.close()

    return sqlite3.connect(DB_PATH, check_same_thread=False)
