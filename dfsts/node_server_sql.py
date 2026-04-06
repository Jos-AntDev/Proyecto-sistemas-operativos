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
import hashlib
import time
import grpc
from concurrent import futures
import threading
import math
import sys

from proto import services_pb2 as pb2
from proto import services_pb2_grpc as pb2_grpc
from versiones.files import main
from Network_connection import NetworkNode, get_local_ip
from distributor import distribuir_archivo, unir_archivo, DeleteChunk, CHUNK_SIZE
from db_manager import get_connection, DB_PATH

# Configuración general
BASE_DIR = os.path.abspath("espacioCompartido")
os.makedirs(BASE_DIR, exist_ok=True)

METADATA_UPDATED_CALLBACK = None
GRPC_PORT = 50051
MULTICAST_ADDR = "239.255.255.250"
MULTICAST_PORT = 5000
CHUNK_SIZE_BYTES = CHUNK_SIZE
NODE_STORAGE_CAPACITY_KB = 10485760

ACTIVE_PEERS_GOSSIP = {}
NODE_ID = f"NodoRPC-{get_local_ip()}:{GRPC_PORT}"


# ------------------ Funciones de DB ------------------

def execute_db_query(query, params=None, fetch=False, get_last_id=False): # <--- 🆕 Añadir nuevo parámetro
    last_row_id = None
    try:
        with get_connection() as conn:
            cur = conn.cursor()
            cur.execute(query, params or ())
            
            # Lógica para obtener el ID
            if get_last_id:
                # Recuperamos el ID de la última inserción en el mismo cursor
                last_row_id = cur.lastrowid
            
            result = cur.fetchall() if fetch else None
            conn.commit()
            
            # Devolvemos el ID si se solicitó
            if get_last_id:
                return last_row_id
            
            return result
    except Exception as e:
        print(f"[DB ERROR] {e}")
        # Asegúrate de devolver None en caso de error para evitar fallos
        return None

def obtener_archivos():
    # Retorna (nombre_archivo, id_archivo, size_kb)
    query = "SELECT nombre_archivo, id_archivo, size_kb FROM Archivo ORDER BY id_archivo;"
    return execute_db_query(query, fetch=True)

def getMetadatos(nameFile):
    metadatos = execute_db_query("SELECT id_archivo, nombre_archivo, size_kb, num_bloques FROM Archivo WHERE nombre_archivo =  ?;", (nameFile,) , fetch=True)
    id , name , size , numBlocks = metadatos[0]
    infoFile = f"ID : {id}\nNombre del archivo: {name}\nTamaño: {size}\nNúmero de bloques: {numBlocks}\nBloques\n"
    bloques = execute_db_query("SELECT * FROM Bloque WHERE id_archivo = ? ORDER BY id_bloque;", (id,), fetch=True)
    if bloques:
        for b in bloques:
            infoFile += f"Bloque {b[1]} en Nodo: {b[2]} de {b[5]}KB (Checksum: {b[4][:4]}...) estado: {b[3]}\n"
    return infoFile

# Función para imprimir toda la tabla de bloques
def obtener_todos_los_bloques():
    """Obtiene todos los bloques de la red."""
    query = """
    SELECT
        B.id_bloque,
        A.nombre_archivo,
        B.id_nodo,
        B.estado,
        B.size_kb
    FROM Bloque B
    JOIN Archivo A ON B.id_archivo = A.id_archivo
    ORDER BY B.id_bloque;
    """
    # Retorna (id_bloque, nombre_archivo, id_nodo, estado, size_kb)
    return execute_db_query(query, fetch=True)

def insert_node(node_id, size_kb, route):
    current_time = int(time.time())
    size_kb = int(size_kb)
    execute_db_query("""
        INSERT OR REPLACE INTO Nodo (id_nodo, size_kb, ruta_directorio, estado, ultima_actualizacion)
        VALUES (?, ?, ?, 1, ?);
    """, (node_id, size_kb, route, current_time))


def update_node_status(node_id, status_bool):
    current_time = int(time.time())
    execute_db_query("""
        UPDATE Nodo SET estado = ?, ultima_actualizacion = ?
        WHERE id_nodo = ?;
    """, (1 if status_bool else 0, current_time, node_id))

def get_all_active_nodes():
    """
    Retorna un diccionario {id_nodo: "ip:port"} con TODOS los nodos disponibles
    (vecinos remotos + el nodo local).
    """
    # 1. Copiamos el mapa de vecinos actuales
    # ACTIVE_PEERS_GOSSIP ya es { 'NodoRPC-IP...': 'IP:PORT' }
    nodes_map = ACTIVE_PEERS_GOSSIP.copy()

    # 2. Definimos nuestra identidad local
    my_grpc_addr = f"{get_local_ip()}:{GRPC_PORT}"
    
    # 3. Nos aseguramos de estar en el mapa (clave = NODE_ID, valor = IP:PORT)
    # NODE_ID es la variable global definida al inicio de node_server_sql
    nodes_map[NODE_ID] = my_grpc_addr

    return nodes_map


def insert_file_metadata(filename, file_size_bytes, num_bloques):
    file_size_kb = int(file_size_bytes / 1024)
    num_bloques = int(num_bloques)

    # Verificar si ya existe
    result = execute_db_query("SELECT id_archivo FROM Archivo WHERE nombre_archivo = ?;", (filename,), fetch=True)
    current_time = int(time.time())

    if result:
        file_id = result[0][0]
        execute_db_query("UPDATE Archivo SET size_kb=?, num_bloques=? WHERE id_archivo=?;",
                         (file_size_kb, num_bloques, file_id))
        return file_id
    else:
        execute_db_query("INSERT INTO Archivo (nombre_archivo, size_kb, fecha_creacion, num_bloques) VALUES (?, ?, ?, ?);",
                         (filename, file_size_kb, current_time, num_bloques))
        result = execute_db_query("SELECT last_insert_rowid();", fetch=True)
        return result[0][0]


def insert_block_metadata(file_id, block_index, node_id, checksum, size_kb):
    size_kb = int(size_kb)
    block_index = int(block_index)
    execute_db_query("""
        INSERT OR REPLACE INTO Bloque
        (id_bloque, id_archivo, id_nodo, checksum, size_kb, estado)
        VALUES (?, ?, ?, ?, ?, 1);
    """, (block_index, file_id, node_id, checksum, size_kb))


def get_node_id_from_address(node_addr):
    # 1. Verificar si la dirección buscada es la nuestra (Local)
    my_grpc_addr = f"{get_local_ip()}:{GRPC_PORT}"
    
    # Normalización simple por si acaso (evita errores por espacios)
    if node_addr.strip() == my_grpc_addr.strip():
        return NODE_ID
        
    # 2. Buscar en la lista de pares remotos (Gossip)
    return next((k for k, v in ACTIVE_PEERS_GOSSIP.items() if v == node_addr), None)


# ------------------ Funciones de hashing ------------------

def sha256_bytes(b):
    h = hashlib.sha256()
    h.update(b)
    return h.hexdigest()


# ------------------ Servidores gRPC ------------------

class BaseServicer:
    def __init__(self, callback):
        self.metadata_callback = callback

class DistribuirServicer(pb2_grpc.DistribuirServicer):
    def __init__(self, callback=None):
        self.metadata_callback = callback

    def SendChunk(self, request, context):
        filename = os.path.basename(request.filename)
        idx = request.id
        data = request.data
        expected_sha = request.sha256

        if sha256_bytes(data) != expected_sha:
            return pb2.ChunkResult(ok=False, msg="SHA mismatch")

        part_name = f"p{idx}_{filename}"
        tmp = os.path.join(BASE_DIR, part_name + ".tmp")
        final = os.path.join(BASE_DIR, part_name)

        try:
            with open(tmp, "wb") as fw:
                fw.write(data)
                fw.flush()
                try:
                    os.fsync(fw.fileno())
                except Exception:
                    pass
            os.replace(tmp, final)
        except Exception as e:
            return pb2.ChunkResult(ok=False, msg=f"Write error: {e}")

        return pb2.ChunkResult(ok=True, msg="OK")

    def ReceiveChunks(self, request, context):
        filename = os.path.basename(request.filename)
        path_file = os.path.join(BASE_DIR, filename)
        if not os.path.isfile(path_file):
            return pb2.ReceiveResult(ok=False, data=b"")
        try:
            with open(path_file, "rb") as rf:
                data = rf.read()
                return pb2.ReceiveResult(ok=True, data=data)
        except Exception:
            return pb2.ReceiveResult(ok=False, data=b"")


class MetadataSyncServicer(pb2_grpc.MetadataSyncServicer):
    def __init__(self, callback):
        self.metadata_callback = callback
        print(f"[MetadataSyncServicer] Inicializado con callback: {callback}")

    def SyncMetadata(self, request, context):
        execute_db_query("DELETE FROM Bloque")
        execute_db_query("DELETE FROM Archivo")
        execute_db_query("DELETE FROM Nodo WHERE id_nodo != ?;",(NODE_ID,))
        # nodos
        for n in request.nodos:
            insert_node(n.id_nodo, n.size_kb, n.ruta_directorio)
            execute_db_query("UPDATE Nodo SET estado=?, ultima_actualizacion=? WHERE id_nodo=?;",
                             (n.estado, int(n.ultima_actualizacion), n.id_nodo))

        # archivos
        for a in request.archivos:
            execute_db_query("""
                INSERT OR REPLACE INTO Archivo
                (id_archivo, nombre_archivo, size_kb, fecha_creacion, num_bloques)
                VALUES (?, ?, ?, ?, ?)
            """, (a.id_archivo, a.nombre_archivo, int(a.size_kb), int(a.fecha_creacion), int(a.num_bloques)))

        # bloques
        for b in request.bloques:
            execute_db_query("""
                INSERT OR REPLACE INTO Bloque
                (id_archivo, id_bloque, id_nodo, checksum, size_kb, estado)
                VALUES (?, ?, ?, ?, ?, ?)
            """, (b.id_archivo, int(b.id_bloque), b.id_nodo, b.checksum, int(b.size_kb), int(b.estado)))

        if self.metadata_callback:
            print("[gRPC] Metadatos sincronizados. Llamando a callback de UI.")
            self.metadata_callback()

        return pb2.Empty()

    def PullMetadata(self, request, context):
        pkg = pb2.MetadataPackage()
        nodos = execute_db_query("SELECT * FROM Nodo;", fetch=True)
        archivos = execute_db_query("SELECT * FROM Archivo;", fetch=True)
        bloques = execute_db_query("SELECT * FROM Bloque;", fetch=True)

        for n in nodos:
            pkg.nodos.add(id_nodo=n[0], size_kb=int(n[1]), ruta_directorio=n[2],
                          estado=int(n[3]), ultima_actualizacion=int(n[4]))

        for a in archivos:
            pkg.archivos.add(id_archivo=a[0], nombre_archivo=a[1],
                              size_kb=int(a[2]), fecha_creacion=int(a[3]), num_bloques=int(a[4]))

        for b in bloques:
            pkg.bloques.add(id_archivo=b[0], id_bloque=int(b[1]), id_nodo=b[2],
                             checksum=b[4], size_kb=int(b[5]), estado=int(b[3]))
        return pkg


# ------------------ Funciones de Distribución ------------------

def distribuir_archivo_local(file_path):
    """
    Función principal llamada desde la UI para iniciar la distribución de un archivo.
    """
    
    # 1. Validación inicial y obtención de metadatos del archivo
    if not os.path.isfile(file_path):
        print(f"Error: Archivo local no encontrado: {file_path}")
        return False
        
    filename = os.path.basename(file_path)
    file_size_bytes = os.path.getsize(file_path)
    file_size_kb = file_size_bytes / 1024
    num_bloques_total = math.ceil(file_size_bytes / CHUNK_SIZE_BYTES)
    
    if file_size_bytes == 0:
        print(f"[DIST] Archivo '{filename}' vacío. Distribución abortada.")
        return False
        
    # Verificar si el archivo ya existe en la DB
    if execute_db_query("SELECT id_archivo FROM Archivo WHERE nombre_archivo=?;", (filename,), fetch=True):
        print(f"[DIST] Archivo '{filename}' ya existe en la base de datos. Distribución abortada.")
        return False

    # 2. Insertar archivo principal en la tabla Archivo y obtener el ID
    file_id = None
    try:
        current_time = int(time.time())
        # 2a. Insertar el registro y OBTENER EL ID EN UNA SOLA LLAMADA
        file_id = execute_db_query( 
            "INSERT INTO Archivo (nombre_archivo, num_bloques, size_kb, fecha_creacion) VALUES (?, ?, ?, ?);",
            (filename, 0, file_size_kb, current_time),
            # Solicitar el ID de la última inserción
            get_last_id=True 
        )
        
        # 2b. Obtener el ID de la última inserción (asumiendo que execute_db_query soporta fetch=True)
        #result = execute_db_query("SELECT last_insert_rowid();", fetch=True)
        #file_id = result[0][0]
        
        if not file_id: raise Exception("No se pudo obtener el ID del archivo insertado.")
    except Exception as e:
        print(f"[DIST] Error al insertar en tabla Archivo: {e}")
        return False
        
    # 3. Preparar lista de nodos activos para la distribución
    # Se utiliza ACTIVE_PEERS_GOSSIP del código que pasaste.
    active_nodes_map = get_all_active_nodes()

    # CONVERSIÓN: Extraemos solo las direcciones IP (values) para el algoritmo de distribución
    nodes_for_distribution = list(active_nodes_map.values())

    # Excluir el propio nodo de la lista de distribución si está presente
    # (aunque distribuir_archivo puede enviarse a sí mismo si está incluido en la lista)

    
    if not nodes_for_distribution:
        print("[DIST] No hay otros nodos activos para distribuir el archivo. Abortando.")
        # Limpieza: ELIMINAMOS 'commit=True'
        execute_db_query("DELETE FROM Archivo WHERE id_archivo=?;", (file_id,)) 
        return False
        
    # 4. Iniciar la distribución (llama a la función del distributor.py)
    metadata_chunks = []
    try:
        print(f"\nDistribuyendo '{file_path}' ({num_bloques_total} bloques) a {len(nodes_for_distribution)} nodos.")
        
        metadata_chunks = distribuir_archivo(
            file_path, 
            nodes_for_distribution, 
            replicas=2, 
            workers=8
        )

    except Exception as e:
        print(f"[DIST] Falla crítica durante la distribución: {e}")
        # Limpieza: ELIMINAMOS 'commit=True'
        execute_db_query("DELETE FROM Archivo WHERE id_archivo=?;", (file_id,))
        return False

    if not metadata_chunks:
        print("[DIST] Distribución fallida o sin chunks generados.")
        # Limpieza: ELIMINAMOS 'commit=True'
        execute_db_query("DELETE FROM Archivo WHERE id_archivo=?;", (file_id,))
        return False
        
    # 5. Insertar metadatos de todos los bloques (incluyendo réplicas) en la tabla Bloque
    unique_block_indices = set()
    
    for idx, node_addr, sha, size_kb, _, _ in metadata_chunks:
        # node_addr es la dirección 'ip:port', necesitamos el ID del nodo para la DB
        node_id_full = get_node_id_from_address(node_addr)
        if node_id_full:
            # Función que inserta la metadata de un chunk en la DB. (insert_block_metadata hace commit interno)
            insert_block_metadata(file_id, idx, node_id_full, sha, size_kb)
            unique_block_indices.add(idx)
        else:
            print(f"[DIST] WARNING: No se encontró ID para la dirección {node_addr}. Saltando registro.")

    # 6. Actualizar el número total de bloques en la tabla Archivo
    num_blocks = len(unique_block_indices)
    if num_blocks > 0:
        # ELIMINAMOS 'commit=True'
        execute_db_query(
            "UPDATE Archivo SET num_bloques=? WHERE id_archivo=?;",
            (num_blocks, file_id)
        )
        print(f"[DIST] Metadata DB actualizada. {num_blocks} bloques únicos registrados.")
    else:
        print("[DIST] CRÍTICO: No se pudo registrar ningún bloque exitosamente.")
        # Limpieza: ELIMINAMOS 'commit=True'
        execute_db_query("DELETE FROM Archivo WHERE id_archivo=?;", (file_id,))
        return False

    # 7. Sincronización y Callback
    sync_metadata_with_all()
    if METADATA_UPDATED_CALLBACK:
        METADATA_UPDATED_CALLBACK()
        
    return True
    
def recuperar_archivo(filename):
    """
    Función llamada desde la UI para iniciar la recuperación de un archivo.
    Llama a la lógica de ensamble del distributor.
    """
    
    # 1. Obtener la lista completa de nodos activos (ID -> IP:PORT)
    # Se asume que get_all_active_nodes() retorna {node_id: "ip:port", ...}
    # Esta función debería consultar la tabla 'Nodo'
    try:
        active_nodes_map = get_all_active_nodes()
    except Exception as e:
        print(f"[RECUPERAR] Error al consultar nodos activos: {e}")
        raise RuntimeError("No se pudo obtener la lista de nodos activos de la DB.")

    if not active_nodes_map:
        raise RuntimeError("No hay nodos activos en la red para recuperar el archivo.")

    # 2. Definir la función de consulta a la DB que usará 'unir_archivo'
    # 'unir_archivo' espera una función que se llama como: execute_query(sql, params, fetch=True)
    def db_query_for_retriever(sql, params=(), fetch=False):
        # execute_db_query es la función real de tu módulo node_server_sql
        return execute_db_query(sql, params, fetch=fetch)

    # 3. Llamar a la función de ensamblaje distribuido
    try:
        # Pasar el nombre del archivo, la función de consulta y el mapa de nodos activos
        final_path = unir_archivo(filename, db_query_for_retriever, active_nodes_map)
        return final_path
        
    except FileNotFoundError as e:
        print(f"[RECUPERAR] Error: {e}")
        # Relanzamos para que la UI (dowloadFile) lo capture
        raise e 
        
    except RuntimeError as e:
        print(f"[RECUPERAR] Error de Ensamblaje: {e}")
        # Relanzamos para que la UI (dowloadFile) lo capture
        raise e
        
    except Exception as e:
        print(f"[RECUPERAR] Error inesperado durante la recuperación: {e}")
        # Relanzamos cualquier otro error inesperado
        raise e
def eliminar_archivo(filename):
    """
    Eliminación completa de un archivo distribuido:
    - Borra chunks en todos los nodos que lo tengan
    - Elimina metadata de Archivo y Bloque en la DB
    - Borra archivo ensamblado en BASE_DIR
    """

    print(f"\n[ELIMINADOR] Iniciando eliminación de '{filename}'")

    # 1) Obtener nodos activos (ID -> addr gRPC)
    active_nodes = get_all_active_nodes()
    if not active_nodes:
        raise RuntimeError("No hay nodos activos para eliminar el archivo.")

    # 2) Función interna de consulta
    def q(sql, params=(), fetch=False):
        return execute_db_query(sql, params, fetch=fetch)

    # 3) Obtener metadata del archivo
    row = q(
        "SELECT id_archivo, num_bloques FROM Archivo WHERE nombre_archivo=?;",
        (filename,),
        fetch=True
    )

    if not row:
        raise FileNotFoundError(f"No existe metadata para '{filename}'.")

    file_id, total_chunks = row[0]
    print(f"[ELIMINADOR] Archivo ID {file_id} con {total_chunks} bloques.")

    # 4) Eliminar chunks por nodo
    for idx in range(total_chunks):

        print(f"\n  [CHUNK {idx}] Buscando réplicas...")

        rows = q("""
            SELECT id_nodo
            FROM Bloque
            WHERE id_archivo=? AND id_bloque=?;
        """, (file_id, idx), fetch=True)

        if not rows:
            print(f"    [WARN] No hay registros del chunk {idx}.")
            continue

        part_name_remote = f"p{idx}_{filename}"

        for (n_id,) in rows:

            # verificar nodo activo
            if n_id not in active_nodes:
                print(f"    [WARN] Nodo {n_id} está inactivo, no se puede eliminar.")
                continue

            node_addr = active_nodes[n_id]
            print(f"    -> Solicitando eliminación en {node_addr}...")

            try:
                with grpc.insecure_channel(node_addr) as ch:
                    stub = pb2_grpc.DistribuirStub(ch)

                    req = pb2.FileRequest(filename=part_name_remote)
                    res = stub.DeleteChunk(req, timeout=10)

                    if res.ok:
                        print(f"       [OK] Eliminado chunk {idx} en {n_id}")
                    else:
                        print(f"       [WARN] Nodo {n_id}: {res.message}")

            except Exception as e:
                print(f"       [WARN] Error con nodo {n_id}: {e}")

    # 5) Borrar metadata
    print("\n[ELIMINADOR] Eliminando metadata en DB...")

    q("DELETE FROM Bloque WHERE id_archivo=?;", (file_id,))
    q("DELETE FROM Archivo WHERE id_archivo=?;", (file_id,))

    print("[BD] Metadata eliminada correctamente.")

    # 6) Borrar archivo ensamblado local
    assembled = os.path.join(BASE_DIR, filename)
    if os.path.exists(assembled):
        try:
            os.remove(assembled)
            print(f"[OK] Archivo ensamblado eliminado: {assembled}")
        except Exception as e:
            print(f"[WARN] No se pudo borrar el archivo ensamblado: {e}")

    # 7) Sincronizar con nodos
    sync_metadata_with_all()

    if METADATA_UPDATED_CALLBACK:
        METADATA_UPDATED_CALLBACK()

    print(f"\n[EXITO] Archivo '{filename}' eliminado completamente.")
    return True


# ------------------ Sincronización ------------------

# --- Reemplazar la función sync_metadata_with_all en node_server_sql.py ---

def sync_metadata_with_all():
    servicer_instance = MetadataSyncServicer(callback=lambda: None)
    # El nodo emisor prepara su paquete de metadata COMPLETO.
    pkg = servicer_instance.PullMetadata(pb2.Empty(), None)
    
    # Lista de nodos activos (incluyendo su propia dirección gRPC si es necesario,
    # aunque generalmente el nodo emisor no se sincroniza consigo mismo en esta fase).
    nodos_a_sincronizar = list(ACTIVE_PEERS_GOSSIP.values())
    my_grpc_addr = f"{get_local_ip()}:{GRPC_PORT}"

    print(f"[SYNC] Iniciando PUSH a {len(nodos_a_sincronizar)} pares.")
    
    # Push: El nodo emisor envía su paquete a todos los demás.
    for addr in nodos_a_sincronizar:
        if addr == my_grpc_addr: # Evita sincronizar consigo mismo, si está en la lista.
            continue
        try:
            with grpc.insecure_channel(addr) as ch:
                stub = pb2_grpc.MetadataSyncStub(ch)
                # Usamos SyncMetadata (sincronización completa)
                stub.SyncMetadata(pkg) 
                print(f"[SYNC] PUSH exitoso a {addr}")
        except Exception as e:
            print(f"[SYNC ERROR] Falló PUSH a {addr}: {e}")

    # NOTA: La lógica de la consistencia total (tablas iguales) se logra porque:
    # a) El nodo emisor inserta los metadatos localmente en distribuir_archivo_local.
    # b) Luego, empuja su estado completo (incluyendo los nuevos datos) a todos los demás.
    # c) La función SyncMetadata en metadata_sync.py usa INSERT OR REPLACE INTO, 
    #    lo que garantiza que los datos se actualicen o inserten correctamente.


# ------------------ Nodo discovery ------------------

def on_nodo_anadido(node_id, ip_address):
    grpc_address = f"{ip_address}:{GRPC_PORT}"
    ACTIVE_PEERS_GOSSIP[node_id] = grpc_address
    print(f"[PEER] Descubierto {node_id} @ {grpc_address}")
    peer_base_dir = f"remote_peer_dir_{ip_address}"
    insert_node(node_id, NODE_STORAGE_CAPACITY_KB, peer_base_dir)

    try:
        # Utilizamos un timeout de 30 segundos
        TIMEOUT_SECONDS = 10 
        
        # PULL: Pedir la metadata completa al nodo recién descubierto
        with grpc.insecure_channel(grpc_address) as ch:
            stub = pb2_grpc.MetadataSyncStub(ch)
            
            # Pull del metadata
            pkg_remoto = stub.PullMetadata(pb2.Empty(), timeout=TIMEOUT_SECONDS) 
            
            # Utilizamos MetadataSyncServicer() para aplicar los cambios.
            global METADATA_UPDATED_CALLBACK
            servicer_instance = MetadataSyncServicer(callback=METADATA_UPDATED_CALLBACK)
            servicer_instance.SyncMetadata(pkg_remoto, None)
            
            print(f"[SYNC] PULL inicial exitoso desde {node_id}. Metadata aplicada.")
            """
            # Utilizamos un callback para notificar los cambios
            if METADATA_UPDATED_CALLBACK:
                METADATA_UPDATED_CALLBACK()
            """
    except Exception as e:
        print(f"[SYNC ERROR] Falló PULL inicial desde {node_id}: {e}")


def on_nodo_removido(node_id):
    if node_id in ACTIVE_PEERS_GOSSIP:
        del ACTIVE_PEERS_GOSSIP[node_id]
        print(f"[PEER] Nodo perdido: {node_id}")
    update_node_status(node_id, False)
    