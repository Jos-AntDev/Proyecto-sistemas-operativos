"""
    SISTEMAS OPERATIVOS II
    ----------------------
    28 / 11 / 2025
 
 Edgar           
 Mauricio
 Pablo   
 José Antonio
"""

import socket
import threading
import time
import json
import struct

def get_local_ip():
    """Determina la IP local real (no 127.0.0.1)"""
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        # Intenta conectarse a una dirección no local; no se envía tráfico real
        s.connect(('10.255.255.255', 1))
        IP = s.getsockname()[0]
    except Exception:
        IP = '127.0.0.1'
    finally:
        s.close()
    return IP

class NetworkNode:
    def __init__(self, multicast_group="239.255.255.250", port=5000,
                 node_id=None, on_node_added=None, on_node_removed=None):
        self.multicast_group = multicast_group
        self.port = port
        self.local_ip = get_local_ip()
        # Usamos la IP local en el ID para que los peers sepan dónde conectar su RPC.
        self.node_id = node_id or f"{socket.gethostname()}:{self.local_ip}"
        self.active_nodes = {}  # {node_id: (ip, last_seen_timestamp)}
        self.heartbeat_interval = 5
        self.timeout = 10
        self.running = False

        # Callbacks para eventos
        self.on_node_added = on_node_added
        self.on_node_removed = on_node_removed

        # Socket UDP multicast
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.bind(('', self.port))

        # Unirse al grupo multicast
        # Compatible Windows y Linux
        mreq = struct.pack('=4s4s', socket.inet_aton(self.multicast_group), socket.inet_aton('0.0.0.0'))
        self.sock.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, mreq)

        # Permite enviar datagramas a la dirección multicast
        self.sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_TTL, 2)

    def start(self):
        """Inicia el servicio de descubrimiento de nodos"""
        if self.running:
            return
            
        self.running = True
        self.recv_thread = threading.Thread(target=self._listen_multicast, name="Multicast-Listener")
        self.recv_thread.daemon = True
        self.recv_thread.start()
        
        self.heartbeat_thread = threading.Thread(target=self._send_heartbeats, name="Multicast-Heartbeat")
        self.heartbeat_thread.daemon = True
        self.heartbeat_thread.start()
        
        self.cleanup_thread = threading.Thread(target=self._cleanup_nodes, name="Multicast-Cleanup")
        self.cleanup_thread.daemon = True
        self.cleanup_thread.start()

    def stop(self):
        """Detiene el servicio de descubrimiento"""
        print(f"[{self.node_id}] Deteniendo NetworkNode...")
        self.running = False
        # Para desbloquear el socket de recvfrom()
        if hasattr(self, 'sock'):
            # El SO_LINGER con un timeout de 0 fuerza el cierre.
            self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack('ii', 1, 0)) 
            self.sock.close()

    def _listen_multicast(self):
        while self.running:
            try:
                data, addr = self.sock.recvfrom(1024)
                message = json.loads(data.decode())
                
                if message['node_id'] == self.node_id:
                    continue
                    
                node_id = message['node_id']
                peer_ip = addr[0]
                is_new_node = node_id not in self.active_nodes
                self.active_nodes[node_id] = (peer_ip, time.time())
                
                if is_new_node and self.on_node_added:
                    self.on_node_added(node_id, peer_ip)
                    
            except socket.error as e:
                if self.running:
                    print(f"Error de socket en multicast: {e}")
                break
            except Exception as e:
                if self.running:
                    print(f"Error procesando mensaje multicast: {e}")

    def _send_heartbeats(self):
        while self.running:
            try:
                message = json.dumps({
                    "node_id": self.node_id, 
                    "type": "heartbeat",
                    "ip": self.local_ip
                })
                self.sock.sendto(message.encode(), (self.multicast_group, self.port))
            except Exception as e:
                if self.running:
                    print(f"Error enviando heartbeat: {e}")
            time.sleep(self.heartbeat_interval)

    def _cleanup_nodes(self):
        while self.running:
            current_time = time.time()
            to_remove = []
            
            for node_id, (ip, last_seen) in list(self.active_nodes.items()):
                if current_time - last_seen > self.timeout:
                    to_remove.append(node_id)

            for node_id in to_remove:
                del self.active_nodes[node_id]
                if self.on_node_removed:
                    self.on_node_removed(node_id)
                    
            time.sleep(self.heartbeat_interval)

    def get_active_nodes(self):
        """Retorna una copia del diccionario de nodos activos {ID: (IP, last_seen)}"""
        return self.active_nodes.copy()
