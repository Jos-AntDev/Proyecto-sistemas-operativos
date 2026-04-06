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
import math
import hashlib
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
import grpc
import threading
import shutil
import os
import shutil
import grpc

from proto import services_pb2 as pb2
from proto import services_pb2_grpc as pb2_grpc

from versiones.cliente import main , nodos

CHUNK_SIZE = 1024 * 1024  # 1 MB
LOCKS = {}
LOCKS_LOCK = threading.Lock()

BASE_DIR = os.path.abspath("espacioCompartido")
os.makedirs(BASE_DIR, exist_ok=True)

from collections import defaultdict
files = defaultdict(list)

def get_lock(fileid):
    with LOCKS_LOCK:
        if fileid not in LOCKS:
            LOCKS[fileid] = threading.Lock()
        return LOCKS[fileid]

def sha256_bytes(b):
    h = hashlib.sha256()
    h.update(b)
    return h.hexdigest()

def iter_chunks(path, chunk_size=CHUNK_SIZE):
    """Genera los chunks de un archivo con su SHA256"""
    size = os.path.getsize(path)
    total = math.ceil(size / chunk_size)
    with open(path, "rb") as f:
        idx = 0
        while True:
            data = f.read(chunk_size)
            if not data:
                break
            sha = sha256_bytes(data)
            yield idx, total, data, sha
            idx += 1

def send_chunk_to_node_with_metadata(node_addr, filename, idx, total, data, sha, metadata_item, timeout=10):
    """Envía un chunk a un nodo y devuelve si fue exitoso junto con metadata"""
    try:
        with grpc.insecure_channel(node_addr) as channel:
            stub = pb2_grpc.DistribuirStub(channel)
            chunk = pb2.Chunk(filename=filename, id=idx, total=total, data=data, sha256=sha)
            resp = stub.SendChunk(chunk, timeout=timeout)
            # Devuelve también la metadata para que el llamador pueda registrarla
            return resp.ok, resp.msg, metadata_item
    except Exception as e:
        # Si falla, devolvemos False y la metadata para saber qué falló
        return False, str(e), metadata_item

def distribuir_archivo(file_path, nodes, replicas=2, workers=4, chunk_size=CHUNK_SIZE):
    """
    Distribuye un archivo entre los nodos proporcionados, crea réplicas en paralelo.

    Retorna:
        Una lista de metadata por chunk enviado en formato de tupla para DB:
        [
            (idx, node_addr, sha, size_kb, _, _), 
            ...
        ]
    """
    if not os.path.isfile(file_path):
        # Es mejor usar la excepción original FileNotFoundError en lugar de elevar una nueva
        raise FileNotFoundError(f"Archivo no encontrado: {file_path}")

    filename = os.path.basename(file_path)

    # No hay nodos = no se puede distribuir
    if not nodes:
        print("[ERROR] No hay nodos disponibles para distribución.")
        return []

    node_count = len(nodes)
    print(f"[DFS] Iniciando distribución → Nodos disponibles: {node_count}")

    # Lista temporal de diccionarios que incluye toda la metadata (incluyendo réplicas)
    metadata_dicts = [] 

    # Usamos un conjunto para rastrear los índices de chunks que fallaron en la transmisión inicial (original + replicas)
    failed_chunk_indices = set() 

    with ThreadPoolExecutor(max_workers=workers) as executor:
        futures = []

        # 1. Generar chunks y enviar el original + réplicas en paralelo
        # 'iter_chunks' debería retornar (idx, total_chunks, data, sha)
        for idx, total, data, sha in iter_chunks(file_path, chunk_size):

            # Asignación de nodos: Hash simple (Round Robin)
            main_node = nodes[idx % node_count]

            # Elegir nodos para réplicas (Circular)
            replica_nodes = []
            if replicas > 0:
                # Asegurar que las réplicas no sean el nodo principal (si hay suficientes nodos)
                for k in range(1, replicas + 1):
                    # Usamos un desplazamiento 'k' para evitar el nodo principal y mantener la distribución circular
                    # La lógica original ya maneja esto: nodes[(idx + k) % node_count]
                    replica_nodes.append(nodes[(idx + k) % node_count])

            # Lista completa de destinos (1 original + replicas)
            destinos = [main_node] + replica_nodes

            size_kb = len(data) / 1024

            for i, target in enumerate(destinos):
                is_replica = (i > 0) # El primer destino (i=0) es el principal
                
                # Metadata en formato diccionario (más fácil de manejar aquí)
                metadata_item = {
                    "idx": idx,
                    "node": target,
                    "sha": sha,
                    "size_kb": size_kb,
                    "replica": is_replica,
                    "filename": filename # Añadir filename para una mejor traza
                }

                # La función send_chunk_to_node_with_metadata debe retornar (ok, msg, meta)
                fut = executor.submit(
                    send_chunk_to_node_with_metadata, 
                    target,
                    filename,
                    idx,
                    total, # Opcional: total de chunks
                    data,
                    sha,
                    metadata_item
                )
                futures.append(fut)

        # 2. Recibir resultados de la ejecución paralela
        for fut in as_completed(futures):
            try:
                ok, msg, meta = fut.result()
            except Exception as e:
                # Error en el thread, no en el nodo remoto (ej: error de serialización)
                print(f"[ERROR] Falló la ejecución del thread para chunk {meta.get('idx', '?')} :: {e}")
                continue
                
            if ok:
                metadata_dicts.append(meta)
            else:
                # Registrar el fallo (importante para detectar si un chunk *completo* falló)
                failed_chunk_indices.add(meta['idx'])
                print(f"[ERROR] Falló envío de chunk {meta['idx']} a {meta['node']} (Replica: {meta['replica']}) :: {msg}")
    
    # 3. Verificación de integridad: Asegurar que *al menos una* copia de cada chunk se haya subido
    all_indices = set(range(total)) # Asume que 'total' es la cantidad total de chunks
    
    # Índices que se registraron como exitosos
    successful_indices = {meta['idx'] for meta in metadata_dicts} 

    # Índices que no se subieron exitosamente ninguna vez.
    missing_indices = all_indices - successful_indices
    
    if missing_indices:
        print(f"[CRÍTICO] Fallo de distribución: Los chunks {list(missing_indices)} no se subieron a ningún nodo.")
        # Decide si lanzar una excepción o devolver un error. Aquí devolvemos [] para indicar fallo
        return []

    # 4. Convertir la metadata exitosa a formato de tupla para la DB
    metadata_tuples = []
    for meta in metadata_dicts:
        # Usamos 0 como placeholders para los campos no utilizados en este contexto, 
        # pero necesarios para desempaquetar la tupla de 6 elementos en node_server_sql.py
        # El formato esperado en node_server_sql.py es (idx, node_addr, sha, size_kb, _, _)
        metadata_tuples.append((
            meta["idx"], 
            meta["node"], 
            meta["sha"], 
            meta["size_kb"], 
            0, # Placeholder 1
            0  # Placeholder 2
        ))

    print(f"[DFS] Distribución terminada. Total de copias de chunks subidas: {len(metadata_tuples)}")
    return metadata_tuples

def unir_archivo(filename, execute_query, active_nodes):
    """
    Ensambla un archivo distribuido recuperando cada chunk desde cualquier nodo
    que lo tenga disponible (incluye réplicas).

    active_nodes (dict): Diccionario {id_nodo: "ip:puerto"} con TODOS los nodos (locales y remotos)
    """
    # BASE_DIR y CHUNK_SIZE deberían estar definidos en el ámbito del módulo o importados.
    from node_server_sql import BASE_DIR 

    print(f"\n[RECUPERADOR] Iniciando recuperación para: {filename}")

    # 1. Buscar metadata del archivo en la DB
    # Consulta: SELECT id_archivo, num_bloques FROM Archivo WHERE nombre_archivo=?
    row = execute_query(
        "SELECT id_archivo, num_bloques FROM Archivo WHERE nombre_archivo=?;",
        (filename,),
        fetch=True
    )

    if not row:
        raise FileNotFoundError(f"No existe metadata en la BD para el archivo '{filename}'.")

    file_id, total_chunks = row[0]
    print(f"[RECUPERADOR] El archivo tiene {total_chunks} bloques. ID: {file_id}")

    # Directorio temporal para los chunks descargados
    temp_dir = os.path.join(BASE_DIR, "temp_chunks")
    os.makedirs(temp_dir, exist_ok=True) # Asegurar que el directorio exista
    
    assembled_path = os.path.join(BASE_DIR, filename)
    
    # 2. Recuperar cada chunk del archivo secuencialmente
    for idx in range(total_chunks):
        # Consultar qué nodos tienen este bloque específico (estado=1 = OK)
        rows = execute_query("""
            SELECT id_nodo
            FROM Bloque
            WHERE id_archivo=? AND id_bloque=? AND estado=1;
        """, (file_id, idx), fetch=True)

        if not rows:
            # Fallo Crítico
            raise RuntimeError(f"No hay información *activa* en la BD para el chunk {idx}.")

        candidate_nodes = []
        for (n_id,) in rows:
            # Filtramos nodos candidatos: deben tener el bloque Y estar en la lista de nodos activos
            if n_id in active_nodes:
                candidate_nodes.append(active_nodes[n_id])
        
        if not candidate_nodes:
            # Fallo Crítico
            raise RuntimeError(f"El chunk {idx} existe en BD, pero ningún nodo ACTIVO lo tiene.")

        chunk_recovered = False
        # El nombre del archivo en el nodo remoto DEBE ser único para el chunk.
        # En el gRPC Server (DistribuirServicer) se espera un nombre para retornar el chunk.
        # Aquí solicitamos el nombre genérico 'pX_nombre' que el nodo debería tener internamente.
        part_name_remote = f"p{idx}_{filename}" 
        
        # Ruta temporal para guardar el chunk localmente
        part_path_local = os.path.join(temp_dir, part_name_remote + ".temp")

        # 3. Intentar obtener el chunk desde los candidatos (Tolerancia a fallos/Failover)
        for node_addr in candidate_nodes:
            print(f"  -> Solicitando Chunk {idx} a {node_addr}...")
            try:
                # Usar un contexto con el canal gRPC
                with grpc.insecure_channel(node_addr) as channel:
                    stub = pb2_grpc.DistribuirStub(channel)
                    
                    # Solicitamos el archivo parcial (el nombre que el nodo usa internamente)
                    req = pb2.FileRequest(filename=part_name_remote) 
                    
                    # Llamada al método gRPC (ReceiveChunks o similar)
                    # Se recomienda un timeout para evitar esperas infinitas si un nodo cuelga.
                    res = stub.ReceiveChunks(req, timeout=10) # Timeout prudente

                    if res.ok:
                        # Escribir los datos recibidos al archivo temporal
                        with open(part_path_local, "wb") as fw:
                            fw.write(res.data) # Asumiendo que res.data es el contenido binario del chunk
                        
                        print(f"      [OK] Chunk {idx} recuperado de {node_addr}.")
                        chunk_recovered = True
                        break # ¡Éxito! Salimos del bucle de candidatos (Failover successful)
                    else:
                        print(f"      [WARN] Nodo {node_addr} respondió OK=False: {res.message}")
                        
            except grpc.RpcError as e:
                # Esto captura fallos de conexión, timeout, o RPC fallidas.
                print(f"      [WARN] Falló RPC con {node_addr} (grpc.RpcError): {e.details()}")
            except Exception as e:
                # Otros fallos (disco, permisos, etc.)
                print(f"      [WARN] Falló intento con {node_addr}: {e}")

        if not chunk_recovered:
            # Fallo Crítico
            shutil.rmtree(temp_dir, ignore_errors=True) # Limpiar temporales
            raise RuntimeError(f"Fallo crítico: No se pudo recuperar el chunk {idx} de ninguna fuente activa.")

    # 4. Ensamblar archivo final
    print(f"\n[ENSAMBLAR] Uniendo partes en '{filename}'...")

    # Usamos un nombre temporal para el ensamblado final por seguridad
    tmp_assembled = assembled_path + ".assembling"
    
    with open(tmp_assembled, "wb") as out:
        for idx in range(total_chunks):
            part_name_remote = f"p{idx}_{filename}" 
            part_path_local = os.path.join(temp_dir, part_name_remote + ".temp")
            
            if os.path.exists(part_path_local):
                with open(part_path_local, "rb") as pf:
                    shutil.copyfileobj(pf, out)
                # Borramos la parte temporal una vez unida
                os.remove(part_path_local)
            else:
                shutil.rmtree(temp_dir, ignore_errors=True) # Limpiar temporales
                raise RuntimeError(f"Falta el archivo temporal del chunk {idx} al ensamblar.")

    # Limpiamos el directorio temporal de chunks una vez terminado
    shutil.rmtree(temp_dir, ignore_errors=True)
    
    # Renombrar al nombre final
    if os.path.exists(assembled_path):
        os.remove(assembled_path) # Eliminar versión antigua si existe
    os.rename(tmp_assembled, assembled_path)

    print(f"[EXITO] Archivo ensamblado correctamente en: {assembled_path}")
    return assembled_path

def DeleteChunk(self, request, context):
    filename = request.filename
    path = os.path.join(BASE_DIR, filename)

    if os.path.exists(path):
        try:
            os.remove(path)
            return pb2.GenericResponse(ok=True, message="Chunk eliminado")
        except Exception as e:
            return pb2.GenericResponse(ok=False, message=f"Error eliminando: {e}")
    else:
        return pb2.GenericResponse(ok=False, message="Chunk no encontrado")


    