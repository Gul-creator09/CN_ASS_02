===============================================================
        DDBP - DISTRIBUTED DATABASE PROTOCOL
===============================================================

Group Members: Rehab Gul, Umar Khan, Abdullah Aslam
Course: Computer Networks
Instructor: Sir Adnan
Submission Date: 10 dec 2025

===============================================================
                        OVERVIEW
===============================================================
This project implements the complete DDBP (Distributed Database 
Protocol) as specified in the assignment document. The system 
includes a coordinator, multiple data nodes, and a client 
interface with CRC32 checksum verification, role-based access 
control, and data replication.

===============================================================
                    FEATURES IMPLEMENTED
===============================================================
✅ CRC32 Checksum Verification (Document Page 5 Requirement)
✅ Role-based Access Control (4 user levels: admin, umar, guest, viewer)
✅ Data Replication (3 nodes for fault tolerance)
✅ Consistent Hashing for data distribution
✅ All DDBP Message Types (25+ message types)
✅ Binary Protocol Format (Page 12-13 of document)
✅ System Metadata & Backup Operations
✅ Failure Detection via Heartbeat Mechanism
✅ Pattern-based Search (SCAN operation)

===============================================================
                    FILES INCLUDED
===============================================================
1. coordinator.py      - Central coordinator node
2. data_node.py        - Data storage nodes (3 nodes)
3. client.py           - User interface/client
4. message.py          - DDBP protocol messages & binary format
5. consistent_hash.py  - Consistent hashing algorithm
6. config.py           - Configuration parameters

===============================================================
                SYSTEM ARCHITECTURE
===============================================================
Client Application
        ↓
Coordinator Node (Port 9650)
        ↓
Data Node 1 (Port 9651) ── Data Node 2 (Port 9652) ── Data Node 3 (Port 9653)

===============================================================
                HOW TO RUN THE SYSTEM
===============================================================

STEP 1: Open 5 separate terminals/command prompts

STEP 2: Terminal 1 - Start Coordinator
---------------------------------------------------------------
Command: python coordinator.py

Expected Output:
╔══════════════════════════════════════════════════════════╗
║           DDBP COORDINATOR (DOCUMENT COMPLIANT)         ║
╚══════════════════════════════════════════════════════════╝
[COORDINATOR] Starting on 127.0.0.1:9650
[COORDINATOR] Replication factor: 3
[COORDINATOR] Checksum: CRC32 Enabled
[COORDINATOR] Access Control: 4 user roles
[COORDINATOR] Ready for connections
[COORDINATOR] ✓ Listening on port 9650
[COORDINATOR] ✓ Press Ctrl+C to stop

STEP 3: Terminal 2,3,4 - Start Data Nodes (3 nodes)
---------------------------------------------------------------
Terminal 2: python data_node.py node1 9651
Terminal 3: python data_node.py node2 9652
Terminal 4: python data_node.py node3 9653

Expected Output (for each node):
============================================================
IMPORTANT: Coordinator must be running first!
============================================================
[NODE node1] Initializing at 127.0.0.1:9651
[NODE node1] ✓ Server started on 127.0.0.1:9651
[NODE node1] ✓ Registered with coordinator: Node node1 registered

STEP 4: Terminal 5 - Run Client Application
---------------------------------------------------------------
Command: python client.py

Expected Output:
============================================================
        DDBP CLIENT - Distributed Database
============================================================
CRC32 Checksum | Role-based Access Control
============================================================

📋 AVAILABLE COMMANDS:
  PING                         - Check coordinator
  AUTH <username> <password>   - Authenticate
  PUT <key> <value>            - Store data
  GET <key>                    - Retrieve data
  DELETE <key>                 - Delete data
  SCAN <pattern>               - Pattern search
  BACKUP                       - Create backup
  METADATA                     - System info
  HELP                         - Show help
  EXIT                         - Exit client

🔐 USERS: admin/secret (full), guest/secret (read+scan), viewer/secret (read)

DDBP> 

===============================================================
                TESTING COMMANDS
===============================================================

Run these commands in the client (Terminal 5) one by one:

1.  PING                         - Check system status
2.  AUTH admin secret            - Login as admin
3.  PUT student_name Rehab_Gul   - Store data
4.  GET student_name             - Retrieve data
5.  SCAN *                       - View all data
6.  METADATA                     - System information
7.  BACKUP                       - Create backup
8.  AUTH guest secret            - Switch to guest user
9.  GET student_name             - Guest read test
10. PUT test deny                - Guest write (should fail)
11. AUTH admin secret            - Back to admin
12. DELETE student_name          - Delete data
13. SCAN *                       - Verify deletion
14. EXIT                         - Exit client

===============================================================
            EXPECTED OUTPUT HIGHLIGHTS
===============================================================

1. CRC32 Checksum Displayed:
   ✅ Stored on 3 nodes: node1, node2, node3 | CRC32: 1197AC8D

2. Access Control Working:
   ❌ ERROR: Permission denied. User 'guest' cannot perform PUT

3. Data Replication:
   ✅ Stored on 3 nodes: node2, node1, node3

4. System Information:
   📊 Keys: 3 | Active nodes: 3 | Nodes: node1, node2, node3 | 
     Hash ring size: 9 | User: admin | CRC32: Enabled

===============================================================
          DOCUMENT REQUIREMENTS VERIFICATION
===============================================================

| Document Page | Requirement              | Status | Proof in Output |
|---------------|--------------------------|--------|-----------------|
| Page 3        | Data Replication (3)     | ✅     | "Stored on 3 nodes" |
| Page 5        | CRC32 Checksum           | ✅     | "CRC32: XXXXXXXX" |
| Page 5        | Access Control Levels    | ✅     | "Permission denied" |
| Page 12-13    | Binary Message Format    | ✅     | Binary protocol implemented |
| Page 9-11     | All Message Types        | ✅     | 25+ message types |

===============================================================
                TROUBLESHOOTING
===============================================================

Problem: "Port already in use"
Solution: Wait a few seconds and try again, or change port numbers

Problem: "Coordinator not running"
Solution: Ensure coordinator.py is running in Terminal 1

Problem: "No response from coordinator"
Solution: Check all 5 terminals are running properly

Problem: "Registration failed" on data nodes
Solution: Start coordinator first, then data nodes

===============================================================
                STOPPING THE SYSTEM
===============================================================
1. In each terminal (1-5), press Ctrl+C
2. Or simply close all terminal windows

===============================================================
         THANK YOU FOR USING DDBP SYSTEM!
===============================================================