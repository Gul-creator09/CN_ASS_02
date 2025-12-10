import socket
import time
from message import DDBPMessage

class DDBPClient:
    def __init__(self, host='127.0.0.1', port=9650):
        self.coordinator_host = host
        self.coordinator_port = port
        self.msg_id = 1
        self.authenticated = False
        self.username = None
    
    def send_message(self, msg_type, key, value=None):
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(5.0)
            sock.connect((self.coordinator_host, self.coordinator_port))
            
            if value is None:
                message = DDBPMessage.create_full_message(msg_type, DDBPMessage.MEDIUM, self.msg_id, key)
            else:
                message = DDBPMessage.create_full_message(msg_type, DDBPMessage.MEDIUM, self.msg_id, key, value)
            
            sock.send(message)
            
            sock.settimeout(3.0)
            response = sock.recv(4096)
            sock.close()
            
            if not response or len(response) < DDBPMessage.HEADER_SIZE:
                self.msg_id += 1
                return "ERROR: No response from coordinator"
            
            header = response[:DDBPMessage.HEADER_SIZE]
            version, resp_type, priority, resp_msg_id, payload_len, checksum = DDBPMessage.parse_header(header)
            
            payload = b''
            if payload_len > 0 and len(response) >= DDBPMessage.HEADER_SIZE + payload_len:
                payload = response[DDBPMessage.HEADER_SIZE:DDBPMessage.HEADER_SIZE + payload_len]
            
            resp_key, resp_value = DDBPMessage.parse_kv_payload(payload)
            
            self.msg_id += 1
            
            if resp_type == DDBPMessage.ERROR_MSG:
                return f"ERROR: {resp_value}"
            
            return resp_value
            
        except ConnectionRefusedError:
            return "ERROR: Coordinator not running. Please run 'python coordinator.py' first!"
        except socket.timeout:
            return "ERROR: Connection timeout"
        except Exception as e:
            return f"ERROR: {str(e)}"
    
    def ping(self):
        result = self.send_message(DDBPMessage.PING, "ping")
        if "ERROR" in result:
            return f"❌ {result}"
        else:
            return f"✅ {result}"
    
    def authenticate(self, username, password):
        print(f"Authenticating as '{username}'...")
        result = self.send_message(DDBPMessage.AUTH_REQ, username, password)
        
        if "Authenticated" in result or ("ERROR" not in result and "ERROR:" not in result):
            self.authenticated = True
            self.username = username
            return f"✅ {result}"
        else:
            self.authenticated = False
            return f"❌ {result}"
    
    def put(self, key, value):
        if not self.authenticated:
            return "❌ Please authenticate first (AUTH username password)"
        
        print(f"Storing: '{key}' = '{value}'")
        result = self.send_message(DDBPMessage.PUT_REQ, key, value)
        
        if "ERROR" in result:
            return f"❌ {result}"
        else:
            return f"✅ {result}"
    
    def get(self, key):
        if not self.authenticated:
            return "❌ Please authenticate first (AUTH username password)"
        
        print(f"Retrieving: '{key}'")
        result = self.send_message(DDBPMessage.GET_REQ, key)
        
        if result == "KEY_NOT_FOUND":
            return f"❌ Key '{key}' not found"
        elif "ERROR" in result:
            return f"❌ {result}"
        else:
            return f"✅ {result}"
    
    def delete(self, key):
        if not self.authenticated:
            return "❌ Please authenticate first (AUTH username password)"
        
        print(f"Deleting: '{key}'")
        result = self.send_message(DDBPMessage.DEL_REQ, key)
        
        if "ERROR" in result:
            return f"❌ {result}"
        else:
            return f"✅ {result}"
    
    def scan(self, pattern):
        if not self.authenticated:
            return "❌ Please authenticate first (AUTH username password)"
        
        print(f"Scanning for: '{pattern}'")
        result = self.send_message(DDBPMessage.SCAN_REQ, pattern)
        
        if "No matches" in result or "ERROR" in result:
            return result
        
        if "Found" in result and "items:" in result:
            try:
                parts = result.split("Found ")[1].split(" items: ")
                count = parts[0] if len(parts) > 0 else "0"
                items_str = parts[1] if len(parts) > 1 else ""
                
                output = f"\n🔍 Scan Results for '{pattern}':\n"
                output += "─" * 50 + "\n"
                output += f"📊 Found {count} items\n"
                output += "─" * 50 + "\n"
                
                if items_str:
                    items = items_str.split(";")
                    for i, item in enumerate(items[:15], 1):
                        if ":" in item:
                            k_v = item.split(":", 1)
                            if len(k_v) == 2:
                                k, v = k_v
                                output += f"{i:2}. {k:20} → {v}\n"
                
                if len(items) > 15:
                    output += f"... and {len(items)-15} more items\n"
                
                return output
            except:
                return result
        
        return result
    
    def backup(self):
        if not self.authenticated:
            return "❌ Please authenticate first (AUTH username password)"
        
        print("Creating backup...")
        result = self.send_message(DDBPMessage.BACKUP_REQ, "backup")
        
        if "ERROR" in result:
            return f"❌ {result}"
        else:
            return f"✅ {result}"
    
    def metadata(self):
        if not self.authenticated:
            return "❌ Please authenticate first (AUTH username password)"
        
        print("Fetching metadata...")
        result = self.send_message(DDBPMessage.METADATA_REQ, "metadata")
        
        if "ERROR" in result:
            return f"❌ {result}"
        else:
            return f"📊 {result}"

def print_banner():
    print("\n" + "="*60)
    print("        DDBP CLIENT - Distributed Database")
    print("="*60)
    print("CRC32 Checksum | Role-based Access Control")
    print("="*60)

def print_help():
    print("\n📋 AVAILABLE COMMANDS:")
    print("  PING                         - Check coordinator")
    print("  AUTH <username> <password>   - Authenticate")
    print("  PUT <key> <value>            - Store data")
    print("  GET <key>                    - Retrieve data")
    print("  DELETE <key>                 - Delete data")
    print("  SCAN <pattern>               - Pattern search")
    print("  BACKUP                       - Create backup")
    print("  METADATA                     - System info")
    print("  HELP                         - Show help")
    print("  EXIT                         - Exit client")
    print("\n🔐 USERS: admin/secret (full), guest/secret (read+scan), viewer/secret (read)")

def main():
    print_banner()
    print_help()
    
    client = DDBPClient()
    
    while True:
        try:
            cmd = input("\nDDBP> ").strip()
            
            if not cmd:
                continue
            
            parts = cmd.split()
            command = parts[0].upper()
            
            if command == "HELP":
                print_help()
            
            elif command == "PING":
                print(client.ping())
            
            elif command == "AUTH" and len(parts) == 3:
                print(client.authenticate(parts[1], parts[2]))
            
            elif command == "PUT" and len(parts) >= 3:
                key = parts[1]
                value = " ".join(parts[2:])
                print(client.put(key, value))
            
            elif command == "GET" and len(parts) == 2:
                print(client.get(parts[1]))
            
            elif command == "DELETE" and len(parts) == 2:
                print(client.delete(parts[1]))
            
            elif command == "SCAN" and len(parts) == 2:
                print(client.scan(parts[1]))
            
            elif command == "BACKUP":
                print(client.backup())
            
            elif command == "METADATA":
                print(client.metadata())
            
            elif command == "EXIT":
                print("\n👋 Goodbye!")
                break
            
            else:
                print("❌ Invalid command. Type HELP for commands.")
        
        except KeyboardInterrupt:
            print("\n👋 Goodbye!")
            break
        except Exception as e:
            print(f"💥 Error: {e}")

if __name__ == "__main__":
    main()