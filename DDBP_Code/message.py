import struct
import zlib

class DDBPMessage:
    VERSION = 1
    
    PUT_REQ = 0x01
    PUT_RES = 0x02
    GET_REQ = 0x03
    GET_RES = 0x04
    DEL_REQ = 0x05
    DEL_RES = 0x06
    AUTH_REQ = 0x07
    AUTH_RES = 0x08
    SCAN_REQ = 0x09
    SCAN_RES = 0x0A
    
    NODE_REG = 0x10
    NODE_ACK = 0x11
    HEARTBEAT = 0x12
    HB_ACK = 0x13
    METADATA_REQ = 0x14
    METADATA_RES = 0x15
    
    REPLICATE_REQ = 0x20
    REPLICATE_ACK = 0x21
    SYNC_REQ = 0x22
    SYNC_RES = 0x23
    
    ERROR_MSG = 0x30
    PING = 0x31
    PONG = 0x32
    SHUTDOWN = 0x33
    BACKUP_REQ = 0x34
    BACKUP_RES = 0x35
    
    LOW = 0x01
    MEDIUM = 0x02
    HIGH = 0x03
    
    # Changed: checksum is now 4 bytes for CRC32
    HEADER_FORMAT = '>BBBI I I'
    HEADER_SIZE = struct.calcsize(HEADER_FORMAT)

    @staticmethod
    def calculate_checksum(payload):
        """Calculate CRC32 checksum"""
        if payload:
            return zlib.crc32(payload) & 0xFFFFFFFF
        return 0

    @staticmethod
    def create_header(msg_type, priority, msg_id, payload_len=0, checksum=0):
        return struct.pack(DDBPMessage.HEADER_FORMAT,
                          DDBPMessage.VERSION,
                          msg_type,
                          priority,
                          msg_id,
                          payload_len,
                          checksum)
    
    @staticmethod
    def parse_header(header):
        return struct.unpack(DDBPMessage.HEADER_FORMAT, header)

    @staticmethod
    def create_kv_payload(key, value=None):
        key_bytes = key.encode('utf-8')
        key_len = len(key_bytes)
        
        if value is None:
            value_bytes = b''
            value_len = 0
        else:
            value_bytes = value.encode('utf-8')
            value_len = len(value_bytes)
        
        payload = struct.pack(f'>H{key_len}sI{value_len}s',
                             key_len, key_bytes,
                             value_len, value_bytes)
        return payload
    
    @staticmethod
    def parse_kv_payload(payload):
        if len(payload) < 6:
            return "", ""
        
        key_len = struct.unpack('>H', payload[:2])[0]
        if 2 + key_len > len(payload):
            return "", ""
        
        key = payload[2:2+key_len].decode('utf-8')
        
        if 2 + key_len + 4 > len(payload):
            return key, ""
        
        value_len = struct.unpack('>I', payload[2+key_len:6+key_len])[0]
        value_start = 6 + key_len
        
        if value_start + value_len > len(payload):
            return key, ""
        
        value = payload[value_start:value_start+value_len].decode('utf-8')
        return key, value

    @staticmethod
    def create_full_message(msg_type, priority, msg_id, key, value=None):
        payload = DDBPMessage.create_kv_payload(key, value)
        checksum = DDBPMessage.calculate_checksum(payload)
        header = DDBPMessage.create_header(msg_type, priority, msg_id, len(payload), checksum)
        return header + payload