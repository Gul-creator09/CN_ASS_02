import socket
import threading
import time
import sys
from message import DDBPMessage
from consistent_hash import ConsistentHash

class Coordinator:
    def __init__(self, host='127.0.0.1', port=9650):
        self.host = host
        self.port = port
        self.lock = threading.Lock()
        self.active_nodes = {}
        self.hash_ring = ConsistentHash(replica_count=3)
        self.replication_map = {}
        self.message_counter = 1
        self.consistency_level = "STRONG"
        
        # User permissions
        self.user_permissions = {
            "admin": ["READ", "WRITE", "DELETE", "SCAN", "BACKUP", "METADATA", "MANAGE_NODES"],
            "umar": ["READ", "WRITE", "DELETE", "SCAN", "BACKUP", "METADATA"],
            "guest": ["READ", "SCAN"],
            "viewer": ["READ"]
        }
        
        # Simple auth tracking - username -> is_authenticated
        self.authenticated_users = {}
        
        print(f"╔══════════════════════════════════════════════════════════╗")
        print(f"║                   DDBP COORDINATOR                       ║")
        print(f"╚══════════════════════════════════════════════════════════╝")
        print(f"[COORDINATOR] Starting on {host}:{port}")
        print(f"[COORDINATOR] Replication factor: 3")
        print(f"[COORDINATOR] Checksum: CRC32 Enabled")
        print(f"[COORDINATOR] Access Control: 4 user roles")
        print(f"[COORDINATOR] Ready for connections\n")
    
    def check_permission(self, username, operation):
        """Check if user has permission"""
        if username not in self.user_permissions:
            return False
        
        user_perms = self.user_permissions[username]
        
        # Map operation to permission
        perm_map = {
            "GET": "READ",
            "PUT": "WRITE",
            "DELETE": "DELETE", 
            "SCAN": "SCAN",
            "BACKUP": "BACKUP",
            "METADATA": "METADATA",
            "REGISTER": "MANAGE_NODES"
        }
        
        required = perm_map.get(operation)
        return required in user_perms if required else True
    
    def start(self):
        server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        
        try:
            server.bind((self.host, self.port))
            print(f"[COORDINATOR] ✓ Listening on port {self.port}")
        except:
            print(f"[COORDINATOR] Port {self.port} busy, trying {self.port+1}")
            self.port += 1
            server.bind((self.host, self.port))
            print(f"[COORDINATOR] ✓ Listening on port {self.port}")
        
        server.listen(5)
        print(f"[COORDINATOR] ✓ Press Ctrl+C to stop\n")
        
        # Start heartbeat checker
        threading.Thread(target=self.check_heartbeats, daemon=True).start()
        
        while True:
            try:
                conn, addr = server.accept()
                thread = threading.Thread(target=self.handle_client, args=(conn, addr))
                thread.daemon = True
                thread.start()
            except KeyboardInterrupt:
                print("\n[COORDINATOR] Shutting down...")
                break
            except Exception as e:
                print(f"[COORDINATOR] Error: {e}")
        
        server.close()
    
    def handle_client(self, conn, addr):
        try:
            data = conn.recv(1024)
            if not data:
                conn.close()
                return
            
            response = self.process_request(data, addr[0])
            
            if response:
                conn.send(response)
            
            conn.close()
            
        except Exception as e:
            try:
                conn.close()
            except:
                pass
    
    def process_request(self, data, client_ip):
        if len(data) < DDBPMessage.HEADER_SIZE:
            return None
        
        header = data[:DDBPMessage.HEADER_SIZE]
        version, msg_type, priority, msg_id, payload_len, checksum = DDBPMessage.parse_header(header)
        
        key, value = "", ""
        if payload_len > 0 and len(data) >= DDBPMessage.HEADER_SIZE + payload_len:
            payload = data[DDBPMessage.HEADER_SIZE:DDBPMessage.HEADER_SIZE + payload_len]
            
            # Verify checksum
            calculated_crc = DDBPMessage.calculate_checksum(payload)
            if calculated_crc != checksum:
                print(f"[COORDINATOR] ✗ Checksum mismatch for msg {msg_id}")
                return DDBPMessage.create_full_message(
                    DDBPMessage.ERROR_MSG,
                    DDBPMessage.HIGH,
                    msg_id,
                    "ERROR",
                    f"Checksum verification failed"
                )
            
            key, value = DDBPMessage.parse_kv_payload(payload)
        
        # Handle authentication first
        if msg_type == DDBPMessage.AUTH_REQ:
            return self.handle_auth(key, value, msg_id, client_ip)
        
        # For other operations, check if user is authenticated
        username = self.authenticated_users.get(client_ip)
        if not username and msg_type not in [DDBPMessage.PING, DDBPMessage.NODE_REG, DDBPMessage.HEARTBEAT]:
            return DDBPMessage.create_full_message(
                DDBPMessage.ERROR_MSG,
                DDBPMessage.HIGH,
                msg_id,
                "ERROR",
                "Authentication required. Use AUTH command first."
            )
        
        # Permission check
        op_map = {
            DDBPMessage.PUT_REQ: "PUT",
            DDBPMessage.GET_REQ: "GET", 
            DDBPMessage.DEL_REQ: "DELETE",
            DDBPMessage.SCAN_REQ: "SCAN",
            DDBPMessage.BACKUP_REQ: "BACKUP",
            DDBPMessage.METADATA_REQ: "METADATA"
        }
        
        operation = op_map.get(msg_type)
        if operation and username and not self.check_permission(username, operation):
            return DDBPMessage.create_full_message(
                DDBPMessage.ERROR_MSG,
                DDBPMessage.HIGH,
                msg_id,
                "ERROR",
                f"Permission denied. User '{username}' cannot perform {operation}"
            )
        
        if msg_type == DDBPMessage.PUT_REQ:
            return self.handle_put(key, value, msg_id, username)
        
        elif msg_type == DDBPMessage.GET_REQ:
            return self.handle_get(key, msg_id, username)
        
        elif msg_type == DDBPMessage.DEL_REQ:
            return self.handle_delete(key, msg_id, username)
        
        elif msg_type == DDBPMessage.SCAN_REQ:
            return self.handle_scan(key, msg_id, username)
        
        elif msg_type == DDBPMessage.BACKUP_REQ:
            return self.handle_backup(msg_id, username)
        
        elif msg_type == DDBPMessage.METADATA_REQ:
            return self.handle_metadata(msg_id, username)
        
        elif msg_type == DDBPMessage.NODE_REG:
            return self.handle_node_reg(key, value, msg_id)
        
        elif msg_type == DDBPMessage.HEARTBEAT:
            return self.handle_heartbeat(key, value, msg_id)
        
        elif msg_type == DDBPMessage.PING:
            return self.handle_ping(msg_id)
        
        else:
            return DDBPMessage.create_full_message(
                DDBPMessage.ERROR_MSG,
                DDBPMessage.HIGH,
                msg_id,
                "ERROR",
                "Unknown message type"
            )
    
    def handle_auth(self, username, password, msg_id, client_ip):
        valid_users = {"admin": "secret", "umar": "secret", "guest": "secret", "viewer": "secret"}
        
        if username in valid_users and valid_users[username] == password:
            self.authenticated_users[client_ip] = username
            
            print(f"[COORDINATOR] ✓ User '{username}' authenticated from {client_ip}")
            
            return DDBPMessage.create_full_message(
                DDBPMessage.AUTH_RES,
                DDBPMessage.HIGH,
                msg_id,
                "STATUS",
                f"Authenticated as {username} (Permissions: {', '.join(self.user_permissions[username])})"
            )
        else:
            return DDBPMessage.create_full_message(
                DDBPMessage.ERROR_MSG,
                DDBPMessage.HIGH,
                msg_id,
                "ERROR",
                "Invalid credentials"
            )
    
    def send_to_node(self, node_id, msg_type, key, value=None):
        try:
            if node_id not in self.active_nodes:
                return None
                
            node_info = self.active_nodes[node_id]
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(2.0)
            sock.connect((node_info['host'], node_info['port']))
            
            if value is not None:
                message = DDBPMessage.create_full_message(msg_type, DDBPMessage.MEDIUM, 
                                                         self.message_counter, key, value)
            else:
                message = DDBPMessage.create_full_message(msg_type, DDBPMessage.MEDIUM,
                                                         self.message_counter, key)
            
            sock.send(message)
            response = sock.recv(4096)
            sock.close()
            
            self.message_counter += 1
            return response
        except Exception as e:
            print(f"[COORDINATOR] Failed to send to {node_id}: {e}")
            return None
    
    def handle_put(self, key, value, msg_id, username):
        if not self.active_nodes:
            with self.lock:
                self.replication_map[key] = value
            
            return DDBPMessage.create_full_message(
                DDBPMessage.PUT_RES,
                DDBPMessage.MEDIUM,
                msg_id,
                key,
                f"Stored in coordinator (no active nodes)"
            )
        
        nodes = self.hash_ring.get_nodes(key, 3)
        
        if not nodes:
            return DDBPMessage.create_full_message(
                DDBPMessage.ERROR_MSG,
                DDBPMessage.HIGH,
                msg_id,
                "ERROR",
                "No nodes available"
            )
        
        primary_node = nodes[0]
        response = self.send_to_node(primary_node, DDBPMessage.PUT_REQ, key, value)
        
        success_count = 0
        if response:
            success_count += 1
            
            for replica_node in nodes[1:]:
                repl_response = self.send_to_node(replica_node, DDBPMessage.REPLICATE_REQ, key, value)
                if repl_response:
                    success_count += 1
        
        with self.lock:
            self.replication_map[key] = {
                'value': value,
                'nodes': nodes[:success_count],
                'owner': username
            }
        
        crc_value = DDBPMessage.calculate_checksum(value.encode() if value else b'')
        print(f"[COORDINATOR] ✓ PUT '{key}' by {username} → {success_count} nodes | CRC32: {crc_value:08X}")
        
        return DDBPMessage.create_full_message(
            DDBPMessage.PUT_RES,
            DDBPMessage.MEDIUM,
            msg_id,
            key,
            f"Stored on {success_count} nodes: {', '.join(nodes[:success_count])} | CRC32: {crc_value:08X}"
        )
    
    def handle_get(self, key, msg_id, username):
        with self.lock:
            entry = self.replication_map.get(key)
        
        if not entry:
            return DDBPMessage.create_full_message(
                DDBPMessage.GET_RES,
                DDBPMessage.MEDIUM,
                msg_id,
                key,
                "KEY_NOT_FOUND"
            )
        
        nodes = entry.get('nodes', [])
        for node_id in nodes:
            if node_id in self.active_nodes:
                response = self.send_to_node(node_id, DDBPMessage.GET_REQ, key)
                if response:
                    header = response[:DDBPMessage.HEADER_SIZE]
                    version, resp_type, priority, resp_msg_id, payload_len, checksum = DDBPMessage.parse_header(header)
                    
                    if payload_len > 0:
                        payload = response[DDBPMessage.HEADER_SIZE:DDBPMessage.HEADER_SIZE + payload_len]
                        resp_key, resp_value = DDBPMessage.parse_kv_payload(payload)
                        
                        if resp_value != "KEY_NOT_FOUND":
                            print(f"[COORDINATOR] ✓ GET '{key}' by {username}")
                            return DDBPMessage.create_full_message(
                                DDBPMessage.GET_RES,
                                DDBPMessage.MEDIUM,
                                msg_id,
                                key,
                                f"{resp_value} | Node: {node_id} | CRC32: {checksum:08X}"
                            )
        
        return DDBPMessage.create_full_message(
            DDBPMessage.GET_RES,
            DDBPMessage.MEDIUM,
            msg_id,
            key,
            f"{entry.get('value', 'NOT_FOUND')} | (cached)"
        )
    
    def handle_delete(self, key, msg_id, username):
        with self.lock:
            entry = self.replication_map.get(key)
        
        if not entry:
            return DDBPMessage.create_full_message(
                DDBPMessage.DEL_RES,
                DDBPMessage.MEDIUM,
                msg_id,
                key,
                "KEY_NOT_FOUND"
            )
        
        # Ownership check
        if username not in ["admin", "umar"] and entry.get('owner') != username:
            return DDBPMessage.create_full_message(
                DDBPMessage.ERROR_MSG,
                DDBPMessage.HIGH,
                msg_id,
                "ERROR",
                f"Permission denied: You don't own key '{key}'"
            )
        
        nodes = entry.get('nodes', [])
        deleted_count = 0
        
        for node_id in nodes:
            if node_id in self.active_nodes:
                response = self.send_to_node(node_id, DDBPMessage.DEL_REQ, key)
                if response:
                    deleted_count += 1
        
        with self.lock:
            if key in self.replication_map:
                del self.replication_map[key]
        
        print(f"[COORDINATOR] ✓ DELETE '{key}' by {username} → {deleted_count} nodes")
        return DDBPMessage.create_full_message(
            DDBPMessage.DEL_RES,
            DDBPMessage.MEDIUM,
            msg_id,
            key,
            f"Deleted from {deleted_count} nodes"
        )
    
    def handle_scan(self, pattern, msg_id, username):
        results = []
        with self.lock:
            for k, entry in self.replication_map.items():
                if pattern == "*" or pattern.lower() in k.lower():
                    value = entry.get('value', 'N/A')
                    nodes = entry.get('nodes', [])
                    owner = entry.get('owner', 'unknown')
                    results.append(f"{k}:{value} (nodes: {len(nodes)}, owner: {owner})")
        
        if results:
            result_str = ";".join(results[:10])
            print(f"[COORDINATOR] ✓ SCAN '{pattern}' by {username} → {len(results)} items")
            return DDBPMessage.create_full_message(
                DDBPMessage.SCAN_RES,
                DDBPMessage.MEDIUM,
                msg_id,
                "RESULTS",
                f"Found {len(results)} items: {result_str}"
            )
        else:
            return DDBPMessage.create_full_message(
                DDBPMessage.SCAN_RES,
                DDBPMessage.MEDIUM,
                msg_id,
                "RESULTS",
                "No matches found"
            )
    
    def handle_backup(self, msg_id, username):
        with self.lock:
            count = len(self.replication_map)
            keys = list(self.replication_map.keys())
        
        backup_info = f"Backup created by {username}. Total keys: {count}"
        if keys:
            backup_info += f" | Sample keys: {', '.join(keys[:5])}"
        
        print(f"[COORDINATOR] ✓ BACKUP by {username} → {count} keys")
        return DDBPMessage.create_full_message(
            DDBPMessage.BACKUP_RES,
            DDBPMessage.LOW,
            msg_id,
            "BACKUP",
            backup_info
        )
    
    def handle_metadata(self, msg_id, username):
        with self.lock:
            key_count = len(self.replication_map)
            node_count = len(self.active_nodes)
            nodes_list = list(self.active_nodes.keys())
        
        metadata = f"Keys: {key_count} | Active nodes: {node_count}"
        if nodes_list:
            metadata += f" | Nodes: {', '.join(nodes_list)}"
        
        metadata += f" | Hash ring size: {len(self.hash_ring.ring)}"
        metadata += f" | User: {username}"
        metadata += f" | CRC32: Enabled"
        
        print(f"[COORDINATOR] ✓ METADATA by {username}")
        return DDBPMessage.create_full_message(
            DDBPMessage.METADATA_RES,
            DDBPMessage.LOW,
            msg_id,
            "METADATA",
            metadata
        )
    
    def handle_node_reg(self, node_id, node_info, msg_id):
        try:
            if ":" in node_info:
                host, port_str = node_info.split(":", 1)
                port = int(port_str)
            else:
                host = "127.0.0.1"
                port = int(node_info) if node_info.isdigit() else 9651
        except:
            host = "127.0.0.1"
            port = 9651
        
        with self.lock:
            self.active_nodes[node_id] = {
                'host': host,
                'port': port,
                'last_seen': time.time(),
                'status': 'active'
            }
            self.hash_ring.add_node(node_id)
        
        print(f"[COORDINATOR] ✓ Node '{node_id}' registered at {host}:{port}")
        return DDBPMessage.create_full_message(
            DDBPMessage.NODE_ACK,
            DDBPMessage.HIGH,
            msg_id,
            "ACK",
            f"Node {node_id} registered"
        )
    
    def handle_heartbeat(self, node_id, status, msg_id):
        with self.lock:
            if node_id in self.active_nodes:
                self.active_nodes[node_id]['last_seen'] = time.time()
        
        return DDBPMessage.create_full_message(
            DDBPMessage.HB_ACK,
            DDBPMessage.HIGH,
            msg_id,
            "HB_ACK",
            f"Heartbeat received from {node_id}"
        )
    
    def handle_ping(self, msg_id):
        with self.lock:
            node_count = len(self.active_nodes)
            key_count = len(self.replication_map)
        
        return DDBPMessage.create_full_message(
            DDBPMessage.PONG,
            DDBPMessage.LOW,
            msg_id,
            "PONG",
            f"Coordinator active | Nodes: {node_count} | Keys: {key_count} | CRC32: Enabled"
        )
    
    def check_heartbeats(self):
        while True:
            time.sleep(10)
            current_time = time.time()
            
            with self.lock:
                to_remove = []
                for node_id, info in self.active_nodes.items():
                    if current_time - info['last_seen'] > 30:
                        to_remove.append(node_id)
                
                for node_id in to_remove:
                    del self.active_nodes[node_id]
                    self.hash_ring.remove_node(node_id)
                    print(f"[COORDINATOR] ⚠ Node '{node_id}' marked inactive")

if __name__ == "__main__":
    coordinator = Coordinator()
    coordinator.start()