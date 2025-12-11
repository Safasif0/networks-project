#!/usr/bin/env python3
import socket, struct, time, csv, threading

# ================================
# Protocol constants
# ================================
MAGIC = b"GCL1"; VERSION = 1
MT_INIT, MT_SNAPSHOT, MT_ACQUIRE, MT_ACK, MT_HEARTBEAT, MT_GAME_OVER = range(6)

HDR_FMT = ">4sBBIIQH"
HDR_LEN = struct.calcsize(HDR_FMT)

SERVER_ADDR = ("127.0.0.1", 7777)
TICK_HZ = 20
MAX_CLIENTS = 4

GRID_N = 20
TOTAL_CELLS = GRID_N * GRID_N

# Cell states
STATE_UNCLAIMED = 0
STATE_PENDING   = 1
STATE_ACQUIRED  = 2

# Delay before promoting PENDING → ACQUIRED
PENDING_HOLD_MS = 150

# ================================
# Server state
# ================================
cell_state = [[STATE_UNCLAIMED for _ in range(GRID_N)] for _ in range(GRID_N)]
cell_owner = [[0 for _ in range(GRID_N)] for _ in range(GRID_N)]
cell_pending_until = [[0 for _ in range(GRID_N)] for _ in range(GRID_N)]

clients = {}       # addr -> player_id
seq_nums = {}      # addr -> next seq number
next_client_id = 1
snapshot_id = 0
game_over = False

# ================================
# Helpers
# ================================
def monotonic_ms():
    return time.time_ns() // 1_000_000

def pack_header(msg_type, snapshot_id, seq_num, ts, payload: bytes):
    return struct.pack(
        HDR_FMT, MAGIC, VERSION, msg_type,
        snapshot_id, seq_num, ts, len(payload)
    ) + payload

# ================================
# CSV Logging
# ================================
log_file = open("server_grid_log.csv", "w", newline="")
log_writer = csv.writer(log_file)
log_writer.writerow(["timestamp_ms","snapshot_id","row","col","state","owner"])
log_file.flush()

# ================================
# Acquire request logic
# ================================
def handle_acquire(pid, row, col, req_ts):
    global cell_state, cell_owner, cell_pending_until

    if not (0 <= row < GRID_N and 0 <= col < GRID_N):
        return

    if cell_state[row][col] == STATE_UNCLAIMED:
        cell_state[row][col] = STATE_PENDING
        cell_owner[row][col] = pid
        cell_pending_until[row][col] = monotonic_ms() + PENDING_HOLD_MS

    elif cell_state[row][col] == STATE_PENDING:
        # we keep the first requester; ignore later conflicts
        return

    elif cell_state[row][col] == STATE_ACQUIRED:
        return

# ================================
# Compute scores
# ================================
def compute_scores():
    scores = {}
    for r in range(GRID_N):
        for c in range(GRID_N):
            if cell_state[r][c] == STATE_ACQUIRED:
                owner = cell_owner[r][c]
                scores[owner] = scores.get(owner, 0) + 1
    return scores

# ================================
# Broadcast GAME OVER
# ================================
def send_game_over(sock):
    global game_over

    scores = compute_scores()
    if not scores:
        winner = 0
    else:
        winner = max(scores, key=scores.get)

    payload = bytearray()
    payload.append(winner)
    payload.append(len(scores))

    for pid, score in sorted(scores.items()):
        payload.append(pid)
        payload.extend(struct.pack(">H", score))

    ts = monotonic_ms()
    for addr in clients:
        seq_nums[addr] += 1
        pkt = pack_header(MT_GAME_OVER, 0, seq_nums[addr], ts, payload)
        sock.sendto(pkt, addr)

    print("GAME OVER — Winner:", winner, "Scores:", scores)
    game_over = True

# ================================
# Receive Loop (INIT + ACQUIRE)
# ================================
def recv_loop(sock):
    global next_client_id

    while True:
        try:
            data, addr = sock.recvfrom(2048)
        except (socket.timeout, OSError):
            continue

        if len(data) < HDR_LEN:
            continue

        magic, ver, mtype, snap, seq, ts, plen = struct.unpack(
            HDR_FMT, data[:HDR_LEN]
        )
        if magic != MAGIC or ver != VERSION:
            continue

        payload = data[HDR_LEN:HDR_LEN+plen]

        # INIT
        if mtype == MT_INIT:
            # Duplicate INIT → resend ACK
            if addr in clients:
                pid = clients[addr]
                seq_nums[addr] += 1
                ack_payload = struct.pack(">B", pid)
                pkt = pack_header(MT_ACK, 0, seq_nums[addr], monotonic_ms(), ack_payload)
                sock.sendto(pkt, addr)
                continue

            if len(clients) >= MAX_CLIENTS:
                continue

            pid = next_client_id
            next_client_id += 1
            clients[addr] = pid
            seq_nums[addr] = 1

            ack_payload = struct.pack(">B", pid)
            pkt = pack_header(MT_ACK, 0, seq_nums[addr], monotonic_ms(), ack_payload)
            sock.sendto(pkt, addr)
            continue

        if addr not in clients:
            continue

        pid = clients[addr]

        # ACQUIRE
        if mtype == MT_ACQUIRE and not game_over:
            if plen >= 10:
                row, col, req_ts = struct.unpack(">BBQ", payload[:10])
                handle_acquire(pid, row, col, req_ts)

# ================================
# Snapshot loop (20Hz)
# ================================
def snapshot_loop(sock):
    global snapshot_id, game_over

    while True:
        time.sleep(1 / TICK_HZ)
        snapshot_id += 1
        now = monotonic_ms()

        # Promote PENDING → ACQUIRED
        for r in range(GRID_N):
            for c in range(GRID_N):
                if cell_state[r][c] == STATE_PENDING:
                    if now >= cell_pending_until[r][c]:
                        cell_state[r][c] = STATE_ACQUIRED
                        cell_pending_until[r][c] = 0

        # Log authoritative grid state
        for r in range(GRID_N):
            for c in range(GRID_N):
                log_writer.writerow([now, snapshot_id, r, c,
                                     cell_state[r][c], cell_owner[r][c]])
        log_file.flush()

        # Build snapshot payload
        payload = bytearray()
        payload.append(GRID_N)
        for r in range(GRID_N):
            for c in range(GRID_N):
                payload.append(cell_state[r][c])
                payload.append(cell_owner[r][c])

        # Send to clients
        for addr in list(clients.keys()):
            seq_nums[addr] += 1
            pkt = pack_header(MT_SNAPSHOT, snapshot_id, seq_nums[addr], now, payload)
            sock.sendto(pkt, addr)

        # Check game over
        if not game_over:
            acquired_count = sum(
                1 for r in range(GRID_N) for c in range(GRID_N)
                if cell_state[r][c] == STATE_ACQUIRED
            )
            if acquired_count == TOTAL_CELLS:
                send_game_over(sock)

# ================================
# Main
# ================================
def run_server():

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind(SERVER_ADDR)
    sock.settimeout(0.001)

    print("SERVER running on", SERVER_ADDR)

    threading.Thread(target=recv_loop, args=(sock,), daemon=True).start()
    threading.Thread(target=snapshot_loop, args=(sock,), daemon=True).start()

    while True:
        time.sleep(1)

if __name__ == "__main__":
    run_server()