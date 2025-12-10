import socket
import threading
import time
import sys
from message import DDBPMessage

class DataNode:
    def __init__(self, node_id, host='127.0.0.1', port=9651):
        self.node_id = node_id
        self.host = host
        self.port = port
        self.data_store = {}
        self.coordinator_host = '127.0.0.1'
        self.coordinator_port = 9650
        self.running = True
        self.lock = threading.Lock()
        
        print(f"╔════════════════════════════════════════════╗")
        print(f"║               DDBP DATA NODE               ║")
        print(f"╚════════════════════════════════════════════╝")
        print(f"[NODE {node_id}] Initializing at {host}:{port}")
        
        # Start server thread
        self.server_thread = threading.Thread(target=self.start_server, daemon=True)
        self.server_thread.start()
        
        # Register with coordinator
        time.sleep(1)  # Wait for server to start
        self.register_with_coordinator()
        
        # Start heartbeat thread
        self.heartbeat_thread = threading.Thread(target=self.send_heartbeats, daemon=True)
        self.heartbeat_thread.start()
    
    def start_server(self):
        """Start the data node server"""
        for p in range(self.port, self.port + 10):
            try:
                server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                server.bind((self.host, p))
                self.port = p
                server.listen(5)
                server.settimeout(1.0)
                print(f"[NODE {self.node_id}] ✓ Server started on {self.host}:{self.port}")
                break
            except:
                if p == self.port + 9:
                    print(f"[NODE {self.node_id}] ✗ Failed to bind any port")
                    return
        
        while self.running:
            try:
                conn, addr = server.accept()
                conn.settimeout(10.0)
                thread = threading.Thread(target=self.handle_client, args=(conn, addr))
                thread.daemon = True
                thread.start()
            except socket.timeout:
                continue
            except Exception as e:
                if self.running:
                    print(f"[NODE {self.node_id}] Accept error: {e}")
        
        server.close()
        print(f"[NODE {self.node_id}] Server stopped")
    
    def handle_client(self, conn, addr):
        """Handle client connection"""
        client_ip, client_port = addr
        try:
            data = conn.recv(4096)
            if not data:
                conn.close()
                return
            
            response = self.process_request(data)
            
            if response:
                conn.send(response)
            
            conn.close()
            
        except Exception as e:
            print(f"[NODE {self.node_id}] Error handling client: {e}")
        finally:
            try:
                conn.close()
            except:
                pass
    
    def process_request(self, data):
        """Process incoming request"""
        if len(data) < DDBPMessage.HEADER_SIZE:
            return None
        
        try:
            # Parse header
            header = data[:DDBPMessage.HEADER_SIZE]
            version, msg_type, priority, msg_id, payload_len, checksum = DDBPMessage.parse_header(header)
            
            # Parse payload
            key, value = "", ""
            if payload_len > 0 and len(data) >= DDBPMessage.HEADER_SIZE + payload_len:
                payload = data[DDBPMessage.HEADER_SIZE:DDBPMessage.HEADER_SIZE + payload_len]
                key, value = DDBPMessage.parse_kv_payload(payload)
            
            # Handle message types
            if msg_type == DDBPMessage.PUT_REQ:
                return self.handle_put(key, value, msg_id)
            
            elif msg_type == DDBPMessage.GET_REQ:
                return self.handle_get(key, msg_id)
            
            elif msg_type == DDBPMessage.DEL_REQ:
                return self.handle_delete(key, msg_id)
            
            elif msg_type == DDBPMessage.REPLICATE_REQ:
                return self.handle_replicate(key, value, msg_id)
            
            elif msg_type == DDBPMessage.PING:
                return self.handle_ping(msg_id)
            
            else:
                return DDBPMessage.create_full_message(
                    DDBPMessage.ERROR_MSG,
                    DDBPMessage.HIGH,
                    msg_id,
                    "ERROR",
                    f"Unsupported operation: {msg_type}"
                )
                
        except Exception as e:
            print(f"[NODE {self.node_id}] Error processing request: {e}")
            return DDBPMessage.create_full_message(
                DDBPMessage.ERROR_MSG,
                DDBPMessage.HIGH,
                0,
                "ERROR",
                f"Processing error: {str(e)}"
            )
    
    def handle_put(self, key, value, msg_id):
        """Handle PUT request"""
        with self.lock:
            self.data_store[key] = value
        
        print(f"[NODE {self.node_id}] ✓ PUT: '{key}' = '{value}'")
        return DDBPMessage.create_full_message(
            DDBPMessage.PUT_RES,
            DDBPMessage.MEDIUM,
            msg_id,
            key,
            f"Stored on node {self.node_id}"
        )
    
    def handle_get(self, key, msg_id):
        """Handle GET request"""
        with self.lock:
            value = self.data_store.get(key)
        
        if value is None:
            print(f"[NODE {self.node_id}] ✗ GET: Key '{key}' not found")
            return DDBPMessage.create_full_message(
                DDBPMessage.GET_RES,
                DDBPMessage.MEDIUM,
                msg_id,
                key,
                "KEY_NOT_FOUND"
            )
        
        print(f"[NODE {self.node_id}] ✓ GET: '{key}' = '{value}'")
        return DDBPMessage.create_full_message(
            DDBPMessage.GET_RES,
            DDBPMessage.MEDIUM,
            msg_id,
            key,
            value
        )
    
    def handle_delete(self, key, msg_id):
        """Handle DELETE request"""
        with self.lock:
            if key in self.data_store:
                del self.data_store[key]
                status = f"Deleted '{key}' from node {self.node_id}"
                print(f"[NODE {self.node_id}] ✓ DELETE: '{key}'")
            else:
                status = "KEY_NOT_FOUND"
                print(f"[NODE {self.node_id}] ✗ DELETE: Key '{key}' not found")
        
        return DDBPMessage.create_full_message(
            DDBPMessage.DEL_RES,
            DDBPMessage.MEDIUM,
            msg_id,
            key,
            status
        )
    
    def handle_replicate(self, key, value, msg_id):
        """Handle replication request"""
        with self.lock:
            self.data_store[key] = value
        
        print(f"[NODE {self.node_id}] ✓ REPLICATE: '{key}' = '{value}'")
        return DDBPMessage.create_full_message(
            DDBPMessage.REPLICATE_ACK,
            DDBPMessage.LOW,
            msg_id,
            key,
            f"Replicated on node {self.node_id}"
        )
    
    def handle_ping(self, msg_id):
        """Handle PING request"""
        return DDBPMessage.create_full_message(
            DDBPMessage.PONG,
            DDBPMessage.LOW,
            msg_id,
            "PONG",
            f"Node {self.node_id} alive at {self.host}:{self.port}"
        )
    
    def register_with_coordinator(self):
        """Register this node with coordinator"""
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(5.0)
            sock.connect((self.coordinator_host, self.coordinator_port))
            
            # Create registration message
            node_info = f"{self.host}:{self.port}"
            message = DDBPMessage.create_full_message(
                DDBPMessage.NODE_REG,
                DDBPMessage.HIGH,
                1,
                self.node_id,
                node_info
            )
            
            sock.send(message)
            
            # Get response
            response = sock.recv(4096)
            sock.close()
            
            if response and len(response) >= DDBPMessage.HEADER_SIZE:
                header = response[:DDBPMessage.HEADER_SIZE]
                version, resp_type, priority, resp_msg_id, payload_len, checksum = DDBPMessage.parse_header(header)
                
                if resp_type == DDBPMessage.NODE_ACK:
                    payload = response[DDBPMessage.HEADER_SIZE:DDBPMessage.HEADER_SIZE + payload_len]
                    key, value = DDBPMessage.parse_kv_payload(payload)
                    print(f"[NODE {self.node_id}] ✓ Registered with coordinator: {value}")
                    return True
            
            print(f"[NODE {self.node_id}] ✗ Registration failed")
            return False
            
        except Exception as e:
            print(f"[NODE {self.node_id}] ✗ Could not register with coordinator: {e}")
            return False
    
    def send_heartbeats(self):
        """Send periodic heartbeats to coordinator"""
        msg_id = 1000
        
        while self.running:
            time.sleep(5)  # Send heartbeat every 5 seconds
            
            try:
                sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                sock.settimeout(3.0)
                sock.connect((self.coordinator_host, self.coordinator_port))
                
                # Create heartbeat message
                key_count = len(self.data_store)
                status = f"active:{key_count}"
                message = DDBPMessage.create_full_message(
                    DDBPMessage.HEARTBEAT,
                    DDBPMessage.HIGH,
                    msg_id,
                    self.node_id,
                    status
                )
                
                sock.send(message)
                sock.close()
                msg_id += 1
                
            except Exception as e:
                print(f"[NODE {self.node_id}] ✗ Heartbeat failed: {e}")
    
    def stop(self):
        """Stop the data node"""
        self.running = False
        print(f"[NODE {self.node_id}] Shutting down...")

def print_usage():
    """Print usage instructions"""
    print("\nUsage: python data_node.py <node_id> [port]")
    print("Example: python data_node.py node1 9651")
    print("         python data_node.py node2 9652")
    print("         python data_node.py node3 9653")
    print("\nIMPORTANT: Start coordinator first:")
    print("           python coordinator.py")

if __name__ == "__main__":
    if len(sys.argv) < 2:
        print_usage()
        sys.exit(1)
    
    node_id = sys.argv[1]
    port = int(sys.argv[2]) if len(sys.argv) > 2 else 9651
    
    print("\n" + "="*60)
    print("IMPORTANT: Coordinator must be running first!")
    print("Start coordinator with: python coordinator.py")
    print("="*60)
    
    node = DataNode(node_id, port=port)
    
    try:
        # Keep main thread alive
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print(f"\n[NODE {node_id}] Shutting down...")
        node.stop()