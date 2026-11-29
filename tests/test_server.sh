#!/bin/bash
set -euo pipefail
cd "$(dirname "$0")/.."

PORT=5055
LOG_FILE="/tmp/test_server_$$.log"

cleanup() {
    if [[ -n "${SRV_PID:-}" ]] && kill -0 "$SRV_PID" 2>/dev/null; then
        kill -TERM "$SRV_PID" 2>/dev/null || true
        wait "$SRV_PID" 2>/dev/null || true
    fi
    rm -f "$LOG_FILE"
}
trap cleanup EXIT

echo "=== 1. Building server ==="
make clean && make

echo "=== 2. Starting ./server $PORT (FIFO policy) ==="
./server "$PORT" fifo > "$LOG_FILE" 2>&1 &
SRV_PID=$!
sleep 0.4

grep -q "server: listening on port $PORT" "$LOG_FILE"
echo "[PASS] Startup line printed"

echo "=== 3. Testing idle client non-blocking + 8 simultaneous clients ==="
python3 - "$PORT" << 'PYEOF'
import socket, sys, threading, time

port = int(sys.argv[1])
idle = socket.create_connection(("127.0.0.1", port), timeout=5)

results = [None] * 8
errors = []

def submit_client(idx):
    try:
        s = socket.create_connection(("127.0.0.1", port), timeout=5)
        s.sendall(f"SUBMIT 10 {idx % 10} echo client-{idx}\n".encode())
        resp = s.makefile("r").readline().strip()
        s.close()
        results[idx] = resp
    except Exception as e:
        errors.append(str(e))

t0 = time.time()
threads = [threading.Thread(target=submit_client, args=(i,)) for i in range(8)]
for t in threads: t.start()
for t in threads: t.join()
elapsed = time.time() - t0
idle.close()

assert not errors, f"Client errors: {errors}"
assert len(set(results)) == 8, f"Expected 8 unique IDs, got {results}"
assert elapsed < 2.0, f"Too slow ({elapsed:.2f}s)"
print(f"[PASS] 8 simultaneous clients got 8 unique IDs in {elapsed:.3f}s")
PYEOF

echo "=== 4. Testing multiple workers, capacity K limits, and slot tracking ==="
python3 - "$PORT" << 'PYEOF'
import socket, sys, select

port = int(sys.argv[1])

# Connect Worker 1 (K=1) and Worker 2 (K=2) while 8 jobs are queued
w1 = socket.create_connection(("127.0.0.1", port), timeout=5)
w1f = w1.makefile("r")
w1.sendall(b"WORKER 1\n")
assert w1f.readline().strip() == "OK"

# Worker 1 must receive exactly 1 job and no more while busy
j1 = w1f.readline().strip().split()[1]
r, _, _ = select.select([w1], [], [], 0.25)
assert not r, "Worker 1 (K=1) received more than 1 job!"

w2 = socket.create_connection(("127.0.0.1", port), timeout=5)
w2f = w2.makefile("r")
w2.sendall(b"WORKER 2\n")
assert w2f.readline().strip() == "OK"

# Worker 2 must receive exactly 2 jobs and no more while busy
j2 = w2f.readline().strip().split()[1]
j3 = w2f.readline().strip().split()[1]
r, _, _ = select.select([w2], [], [], 0.25)
assert not r, "Worker 2 (K=2) received more than 2 jobs!"

dispatched = [j1, j2, j3]
# Finish jobs one by one and confirm remaining 5 queued jobs dispatch as slots free
w1.sendall(f"REPORT {j1} DONE 0 2\nok".encode())
dispatched.append(w1f.readline().strip().split()[1])

w2.sendall(f"REPORT {j2} DONE 0 2\nok".encode())
dispatched.append(w2f.readline().strip().split()[1])

w2.sendall(f"REPORT {j3} DONE 0 2\nok".encode())
dispatched.append(w2f.readline().strip().split()[1])

# Drain the last 2 queued jobs via worker 2
for idx in range(4, 6):
    w2.sendall(f"REPORT {dispatched[idx]} DONE 0 0\n".encode())
    dispatched.append(w2f.readline().strip().split()[1])

# Finish remaining active jobs
w1.sendall(f"REPORT {dispatched[3]} DONE 0 0\n".encode())
w2.sendall(f"REPORT {dispatched[6]} DONE 0 0\n".encode())
w2.sendall(f"REPORT {dispatched[7]} DONE 0 0\n".encode())

w1f.close(); w1.close()
w2f.close(); w2.close()

seqs = [int(x.split("-")[1]) for x in dispatched]
assert seqs == sorted(seqs), f"FIFO order violated: {dispatched}"
print(f"[PASS] 2 workers (K=1, K=2) respected capacity limits and drained all 8 jobs in FIFO order: {dispatched}")
PYEOF

echo "=== 5. Testing SIGTERM graceful shutdown (<2s) and immediate restart ==="
T_START=$(date +%s%3N)
kill -TERM "$SRV_PID"
wait "$SRV_PID"
T_END=$(date +%s%3N)
SHUTDOWN_MS=$((T_END - T_START))
SRV_PID=""
test "$SHUTDOWN_MS" -lt 2000
echo "[PASS] Graceful SIGTERM shutdown completed in ${SHUTDOWN_MS}ms (< 2000ms)"

./server "$PORT" priority > "$LOG_FILE" 2>&1 &
SRV_PID=$!
sleep 0.4
grep -q "server: listening on port $PORT" "$LOG_FILE"
echo "[PASS] Immediate restart on port $PORT succeeded (SO_REUSEADDR)"

echo "=== 6. Testing Priority-with-Aging dispatch order ==="
python3 - "$PORT" << 'PYEOF'
import socket, sys

port = int(sys.argv[1])

def send_cmd(cmd):
    s = socket.create_connection(("127.0.0.1", port), timeout=5)
    s.sendall((cmd + "\n").encode())
    resp = s.makefile("r").readline().strip()
    s.close()
    return resp

id_low  = send_cmd("SUBMIT 10 0 echo low")
id_med  = send_cmd("SUBMIT 10 5 echo med")
id_high = send_cmd("SUBMIT 10 9 echo high")

w = socket.create_connection(("127.0.0.1", port), timeout=5)
wf = w.makefile("r")
w.sendall(b"WORKER 1\n")
assert wf.readline().strip() == "OK"

order = []
for _ in range(3):
    parts = wf.readline().strip().split()
    order.append(parts[1])
    w.sendall(f"REPORT {parts[1]} DONE 0 0\n".encode())
wf.close(); w.close()

assert order == [id_high, id_med, id_low], f"Expected {[id_high, id_med, id_low]}, got {order}"
print(f"[PASS] Priority-with-Aging dispatched highest priority first: {order}")
PYEOF

echo "=== 7. Checking FD leak across 100 requests ==="
FD_BEFORE=$(ls /proc/"$SRV_PID"/fd | wc -l)
python3 - "$PORT" << 'PYEOF'
import socket, sys
port = int(sys.argv[1])
for _ in range(100):
    s = socket.create_connection(("127.0.0.1", port), timeout=5)
    s.sendall(b"STATUS T1-99999\n")
    resp = s.makefile("r").readline().strip()
    assert resp == "T1-99999 UNKNOWN", f"Unexpected: {resp}"
    s.close()
PYEOF
sleep 0.3
FD_AFTER=$(ls /proc/"$SRV_PID"/fd | wc -l)
echo "Open FDs before=$FD_BEFORE after=$FD_AFTER"
test "$FD_BEFORE" -eq "$FD_AFTER"
echo "[PASS] Zero leaked file descriptors across 100 requests!"

echo "=== ALL TESTS PASSED ==="
