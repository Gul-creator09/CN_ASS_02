import hashlib
from bisect import bisect

class ConsistentHash:
    def __init__(self, replica_count=3):
        self.replica_count = replica_count
        self.ring = {}
        self.sorted_keys = []
    
    def _hash(self, key):
        return int(hashlib.md5(key.encode()).hexdigest(), 16)
    
    def add_node(self, node_id):
        for i in range(self.replica_count):
            replica_key = f"{node_id}:{i}"
            hash_val = self._hash(replica_key)
            self.ring[hash_val] = node_id
            self.sorted_keys.append(hash_val)
        self.sorted_keys.sort()
        print(f"[HASH RING] Node {node_id} added")
    
    def remove_node(self, node_id):
        keys_to_remove = []
        for hash_val, nid in self.ring.items():
            if nid == node_id:
                keys_to_remove.append(hash_val)
        
        for hash_val in keys_to_remove:
            del self.ring[hash_val]
            self.sorted_keys.remove(hash_val)
    
    def get_node(self, key):
        if not self.ring:
            return None
            
        hash_val = self._hash(key)
        idx = bisect(self.sorted_keys, hash_val)
        
        if idx == len(self.sorted_keys):
            idx = 0
            
        return self.ring[self.sorted_keys[idx]]
    
    def get_nodes(self, key, count=1):
        if not self.ring:
            return []
        
        hash_val = self._hash(key)
        idx = bisect(self.sorted_keys, hash_val)
        
        if idx == len(self.sorted_keys):
            idx = 0
            
        nodes = []
        seen = set()
        
        while len(nodes) < count and len(seen) < len(self.ring):
            current_idx = idx % len(self.sorted_keys)
            node_id = self.ring[self.sorted_keys[current_idx]]
            
            if node_id not in seen:
                nodes.append(node_id)
                seen.add(node_id)
            
            idx += 1
        
        return nodes