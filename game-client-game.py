#!/usr/bin/env python3
import socket, struct, time, pygame, random, csv

MAGIC = b"GCL1"; VERSION = 1
MT_INIT, MT_SNAPSHOT, MT_ACQUIRE, MT_ACK, MT_HEARTBEAT, MT_GAME_OVER = range(6)

HDR_FMT = ">4sBBIIQH"
HDR_LEN = struct.calcsize(HDR_FMT)

SERVER_ADDR = ("127.0.0.1", 7777)

GRID_N = 20
CELL = 30
MARGIN = 40
WINDOW = GRID_N * CELL + MARGIN * 2
FPS = 60

STATE_UNCLAIMED = 0
STATE_PENDING   = 1
STATE_ACQUIRED  = 2

BG = (25,25,25)
GRID = (70,70,70)
PENDING_COL = (230,210,60)

# ======================================================
# metrics / smoothing constants (from old client)
# ======================================================
RUN_SECONDS = None   # None = run until window closed
SMOOTH = 0.35        # used if you want to smooth any visualization later

def monotonic_ms():
    return time.time_ns() // 1_000_000

def pack_header(msg_type,snap,seq,ts,payload):
    return struct.pack(HDR_FMT,MAGIC,VERSION,msg_type,
                       snap,seq,ts,len(payload))+payload

def id_color(pid):
    random.seed(pid)
    return random.randint(70,255),random.randint(70,255),random.randint(70,255)


class GridClient:
    def _init_(self,name="player"):
        self.name=name
        self.sock=socket.socket(socket.AF_INET,socket.SOCK_DGRAM)
        self.sock.setblocking(False)

        self.seq=1
        self.id=None

        self.cell_state=[[0]*GRID_N for _ in range(GRID_N)]
        self.cell_owner=[[0]*GRID_N for _ in range(GRID_N)]

        self.game_over=False
        self.winner=0
        self.scores={}

        # -------- metrics state --------
        self.expected_snapshot = 1
        self.lost_snapshots = 0
        self.last_recv_ts = None

        # CSV for metrics
        self.metrics_f = open("client_metrics.csv", "w", newline="")
        self.metrics_w = csv.writer(self.metrics_f)
        self.metrics_w.writerow([
            "client_id","snapshot_id","seq_num",
            "server_timestamp_ms","recv_timestamp_ms",
            "latency_ms","jitter_ms","lost_snapshots"
        ])
        self.metrics_f.flush()

        pygame.init()
        self.screen=pygame.display.set_mode((WINDOW,WINDOW))
        pygame.display.set_caption("Capture Grid")
        self.font=pygame.font.SysFont(None,24)
        self.clock=pygame.time.Clock()

        self.handshake()

        self.start_time = time.time()

    def handshake(self):
        self.sock.settimeout(1)
        payload=bytes([len(self.name)])+self.name.encode()
        pkt=pack_header(MT_INIT,0,self.seq,monotonic_ms(),payload)
        self.sock.sendto(pkt,SERVER_ADDR)
        self.seq+=1
        print("INIT sent")

        while True:
            try:
                data,_=self.sock.recvfrom(2048)
            except socket.timeout:
                pkt=pack_header(MT_INIT,0,self.seq,monotonic_ms(),payload)
                self.sock.sendto(pkt,SERVER_ADDR)
                self.seq+=1
                continue

            if len(data)<HDR_LEN: 
                continue
            magic,ver,mtype,snap,seq,ts,plen=struct.unpack(HDR_FMT,data[:HDR_LEN])
            if magic!=MAGIC or mtype!=MT_ACK: 
                continue
            (pid,)=struct.unpack(">B",data[HDR_LEN:HDR_LEN+1])
            self.id=pid
            print("Connected as player",pid)
            break

        self.sock.settimeout(0)

    def send_acquire(self,r,c):
        if self.game_over: 
            return
        ts=monotonic_ms()
        payload=struct.pack(">BBQ",r,c,ts)
        pkt=pack_header(MT_ACQUIRE,0,self.seq,ts,payload)
        self.sock.sendto(pkt,SERVER_ADDR)
        self.seq+=1

    def poll(self):
        while True:
            try:
                data,_=self.sock.recvfrom(4096)
                recv_ms = monotonic_ms()
            except BlockingIOError:
                break
            except OSError:
                break

            if len(data)<HDR_LEN: 
                continue

            magic,ver,mtype,snap,seq,ser_ms,plen=struct.unpack(HDR_FMT,data[:HDR_LEN])
            if magic!=MAGIC: 
                continue
            payload=data[HDR_LEN:HDR_LEN+plen]

            # SNAPSHOT
            if mtype==MT_SNAPSHOT:
                if plen < 1:
                    continue

                # ---- packet loss tracking ----
                if snap > self.expected_snapshot:
                    self.lost_snapshots += (snap - self.expected_snapshot)
                self.expected_snapshot = snap + 1

                n = payload[0]
                if n != GRID_N:
                    continue

                idx=1
                for r in range(n):
                    for c in range(n):
                        if idx+1 >= len(payload):
                            break
                        self.cell_state[r][c]=payload[idx]
                        self.cell_owner[r][c]=payload[idx+1]
                        idx+=2

                # ---- latency / jitter ----
                latency = recv_ms - ser_ms
                jitter = 0 if self.last_recv_ts is None else abs(recv_ms - self.last_recv_ts)
                self.last_recv_ts = recv_ms

                # ---- log metrics ----
                self.metrics_w.writerow([
                    self.id, snap, seq,
                    ser_ms, recv_ms,
                    latency, jitter, self.lost_snapshots
                ])
                self.metrics_f.flush()

            # GAME OVER
            elif mtype==MT_GAME_OVER:
                self.game_over=True
                self.winner=payload[0]
                cnt=payload[1]
                off=2
                for _ in range(cnt):
                    if off+3>len(payload):
                        break
                    pid=payload[off]
                    score=struct.unpack_from(">H",payload,off+1)[0]
                    self.scores[pid]=score
                    off+=3
                print("GAME OVER! winner=",self.winner)

    def draw(self):
        self.screen.fill(BG)
        for r in range(GRID_N):
            for c in range(GRID_N):
                x=MARGIN+c*CELL
                y=MARGIN+r*CELL
                rect=pygame.Rect(x,y,CELL,CELL)

                st=self.cell_state[r][c]
                owner=self.cell_owner[r][c]

                if st==STATE_UNCLAIMED:
                    pygame.draw.rect(self.screen,GRID,rect,1)
                elif st==STATE_PENDING:
                    pygame.draw.rect(self.screen,PENDING_COL,rect)
                    pygame.draw.rect(self.screen,GRID,rect,1)
                else:
                    pygame.draw.rect(self.screen,id_color(owner),rect)
                    pygame.draw.rect(self.screen,GRID,rect,1)

        msg=f"Player {self.id} – Click cells to acquire"
        surf=self.font.render(msg,True,(230,230,230))
        self.screen.blit(surf,(MARGIN,10))

        # Show simple metrics on screen (optional)
        y = 30
        elapsed = time.time() - self.start_time
        m1 = f"Time: {elapsed:5.1f}s  Lost snapshots: {self.lost_snapshots}"
        surf = self.font.render(m1, True, (200,200,200))
        self.screen.blit(surf, (MARGIN, y)); y += 20

        if self.game_over:
            msg=f"GAME OVER – Winner: Player {self.winner}"
            surf=self.font.render(msg,True,(255,215,0))
            self.screen.blit(surf,(MARGIN, y)); y+=22
            for pid,sc in sorted(self.scores.items()):
                line=f"P{pid}: {sc}"
                surf=self.font.render(line,True,id_color(pid))
                self.screen.blit(surf,(MARGIN,y))
                y+=20

        pygame.display.flip()

    def run(self):
        running=True
        while running:
            self.clock.tick(FPS)

            if RUN_SECONDS is not None and (time.time()-self.start_time) > RUN_SECONDS:
                running = False

            for e in pygame.event.get():
                if e.type==pygame.QUIT: 
                    running=False
                if e.type==pygame.KEYDOWN and e.key==pygame.K_ESCAPE: 
                    running=False
                if e.type==pygame.MOUSEBUTTONDOWN and e.button==1 and not self.game_over:
                    mx,my=e.pos
                    c=(mx-MARGIN)//CELL
                    r=(my-MARGIN)//CELL
                    if 0<=r<GRID_N and 0<=c<GRID_N:
                        self.send_acquire(r,c)

            self.poll()
            self.draw()

        pygame.quit()
        self.sock.close()
        self.metrics_f.close()

if __name__=="__main__":
    GridClient().run()