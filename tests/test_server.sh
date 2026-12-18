#!/bin/bash
set -euo pipefail
cd "$(dirname "$0")/.."

PORT=5055
TEST_DIR=$(mktemp -d)
LOG_FILE="$TEST_DIR/server.log"
cp -R src Makefile "$TEST_DIR/"
cd "$TEST_DIR"

cleanup() {
    if [[ -n "${SRV_PID:-}" ]] && kill -0 "$SRV_PID" 2>/dev/null; then
        kill -TERM "$SRV_PID" 2>/dev/null || true
        wait "$SRV_PID" 2>/dev/null || true
    fi
    rm -rf -- "$TEST_DIR"
}
trap cleanup EXIT

echo "=== 1. Building server ==="
rm -f jobs.log
rm -rf out
make clean && make server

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

w1 = socket.create_connection(("127.0.0.1", port), timeout=5)
w1f = w1.makefile("r")
w1.sendall(b"WORKER 1\n")
assert w1f.readline().strip() == "OK"

j1 = w1f.readline().strip().split()[1]
r, _, _ = select.select([w1], [], [], 0.25)
assert not r, "Worker 1 (K=1) received more than 1 job!"

w2 = socket.create_connection(("127.0.0.1", port), timeout=5)
w2f = w2.makefile("r")
w2.sendall(b"WORKER 2\n")
assert w2f.readline().strip() == "OK"

j2 = w2f.readline().strip().split()[1]
j3 = w2f.readline().strip().split()[1]
r, _, _ = select.select([w2], [], [], 0.25)
assert not r, "Worker 2 (K=2) received more than 2 jobs!"

dispatched = [j1, j2, j3]
w1.sendall(f"REPORT {j1} DONE 0 2\nok".encode())
dispatched.append(w1f.readline().strip().split()[1])

w2.sendall(f"REPORT {j2} DONE 0 2\nok".encode())
dispatched.append(w2f.readline().strip().split()[1])

w2.sendall(f"REPORT {j3} DONE 0 2\nok".encode())
dispatched.append(w2f.readline().strip().split()[1])

for idx in range(4, 6):
    w2.sendall(f"REPORT {dispatched[idx]} DONE 0 0\n".encode())
    dispatched.append(w2f.readline().strip().split()[1])

w1.sendall(f"REPORT {dispatched[3]} DONE 0 0\n".encode())
w2.sendall(f"REPORT {dispatched[6]} DONE 0 0\n".encode())
w2.sendall(f"REPORT {dispatched[7]} DONE 0 0\n".encode())

w1f.close(); w1.close()
w2f.close(); w2.close()

seqs = [int(x.split("-")[1]) for x in dispatched]
assert seqs == sorted(seqs), f"FIFO order violated: {dispatched}"
print(f"[PASS] 2 workers (K=1, K=2) respected capacity limits and drained 8 jobs in FIFO order")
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

rm -f jobs.log
rm -rf out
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
sleep 0.4
FD_BEFORE=$(ls /proc/"$SRV_PID"/fd | wc -l)
python3 - "$PORT" << 'PYEOF'
import socket, sys
port = int(sys.argv[1])
for _ in range(100):
    s = socket.create_connection(("127.0.0.1", port), timeout=5)
    s.sendall(b"STATUS T03-99999\n")
    resp = s.makefile("r").readline().strip()
    assert resp == "T03-99999 UNKNOWN", f"Unexpected: {resp}"
    s.close()
PYEOF
sleep 0.4
FD_AFTER=$(ls /proc/"$SRV_PID"/fd | wc -l)
echo "Open FDs before=$FD_BEFORE after=$FD_AFTER"
test "$FD_BEFORE" -eq "$FD_AFTER"
echo "[PASS] Zero leaked file descriptors across 100 requests!"

kill -TERM "$SRV_PID"
wait "$SRV_PID"
SRV_PID=""

echo "=== 8. Testing Journal Replay & Crash Recovery (kill -9 + same port restart) ==="
rm -f jobs.log
rm -rf out
./server "$PORT" fifo > "$LOG_FILE" 2>&1 &
SRV_PID=$!
sleep 0.4

# Submit A (finish it), B (leave RUNNING), C (leave QUEUED)
IDS=$(python3 - "$PORT" << 'PYEOF'
import socket, sys, time

port = int(sys.argv[1])
def send_cmd(cmd):
    s = socket.create_connection(("127.0.0.1", port), timeout=5)
    s.sendall((cmd + "\n").encode())
    resp = s.makefile("r").readline().strip()
    s.close()
    return resp

def wait_status(job_id, expected, timeout=5.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        st = send_cmd(f"STATUS {job_id}")
        if st == f"{job_id} {expected}":
            return
        time.sleep(0.05)
    raise AssertionError(f"Expected '{job_id} {expected}', got '{send_cmd(f'STATUS {job_id}')}'")

w = socket.create_connection(("127.0.0.1", port), timeout=5)
wf = w.makefile("r")
w.sendall(b"WORKER 1\n")
assert wf.readline().strip() == "OK"

id_a = send_cmd("SUBMIT 10 0 echo a")
run_a = wf.readline().strip().split()
assert run_a[0] == "RUN" and run_a[1] == id_a
w.sendall(f"REPORT {id_a} DONE 0 2\na\n".encode())
wait_status(id_a, "DONE 0")

id_b = send_cmd("SUBMIT 20 0 sleep 4")
run_b = wf.readline().strip().split()
assert run_b[0] == "RUN" and run_b[1] == id_b
wait_status(id_b, "RUNNING")

id_c = send_cmd("SUBMIT 10 0 echo c")
wait_status(id_c, "QUEUED")

print(f"{id_a} {id_b} {id_c}")
PYEOF
)
read -r ID_A ID_B ID_C <<< "$IDS"

# Hard crash the server with kill -9
kill -9 "$SRV_PID"
wait "$SRV_PID" 2>/dev/null || true
SRV_PID=""

# Restart immediately on the SAME port
./server "$PORT" fifo > "$LOG_FILE" 2>&1 &
SRV_PID=$!
sleep 0.4
grep -q "server: listening on port $PORT" "$LOG_FILE"
echo "[PASS] Server restarted immediately on port $PORT after kill -9 crash"

python3 - "$PORT" "$ID_A" "$ID_B" "$ID_C" << 'PYEOF'
import socket, sys, select, time

port = int(sys.argv[1])
id_a, id_b, id_c = sys.argv[2], sys.argv[3], sys.argv[4]

def send_cmd(cmd):
    s = socket.create_connection(("127.0.0.1", port), timeout=5)
    s.sendall((cmd + "\n").encode())
    resp = s.makefile("r").readline().strip()
    s.close()
    return resp

def wait_status(job_id, expected, timeout=5.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        st = send_cmd(f"STATUS {job_id}")
        if st == f"{job_id} {expected}":
            return
        time.sleep(0.05)
    raise AssertionError(f"Expected '{job_id} {expected}', got '{send_cmd(f'STATUS {job_id}')}'")

def fetch_output(job_id):
    s = socket.create_connection(("127.0.0.1", port), timeout=5)
    sf = s.makefile("rb")
    s.sendall(f"FETCH {job_id}\n".encode())
    hdr = sf.readline().decode().strip()
    assert hdr.startswith("OK "), f"Unexpected FETCH header: {hdr}"
    nbytes = int(hdr.split()[1])
    data = sf.read(nbytes).decode()
    sf.close(); s.close()
    return data

# 1. Verify recovered states BEFORE worker connects
assert send_cmd(f"STATUS {id_a}") == f"{id_a} DONE 0"
assert fetch_output(id_a) == "a\n"
assert send_cmd(f"STATUS {id_b}") == f"{id_b} QUEUED", "Previously RUNNING job B must be requeued"
assert send_cmd(f"STATUS {id_c}") == f"{id_c} QUEUED", "Previously QUEUED job C must stay QUEUED"

# 2. Verify new job ID D continues after C (no ID reuse)
id_d = send_cmd("SUBMIT 10 0 echo d")
assert id_d not in (id_a, id_b, id_c), f"Duplicate ID issued: {id_d}"

# 3. Connect worker and confirm ONLY B, C, D are dispatched (finished job A is NOT dispatched)
w = socket.create_connection(("127.0.0.1", port), timeout=5)
wf = w.makefile("r")
w.sendall(b"WORKER 1\n")
assert wf.readline().strip() == "OK"

dispatched = []
for _ in range(3):
    parts = wf.readline().strip().split()
    assert parts[0] == "RUN"
    dispatched.append(parts[1])
    w.sendall(f"REPORT {parts[1]} DONE 0 0\n".encode())

# Wait for server to finish fsyncing the final REPORT before closing worker socket
wait_status(dispatched[-1], "DONE 0")

r, _, _ = select.select([w], [], [], 0.25)
assert not r, "Finished job A was unexpectedly re-dispatched!"
wf.close(); w.close()

assert dispatched == [id_b, id_c, id_d], f"Expected {[id_b, id_c, id_d]}, got {dispatched}"
assert send_cmd(f"STATUS {id_a}") == f"{id_a} DONE 0"
assert send_cmd(f"STATUS {id_b}") == f"{id_b} DONE 0"
assert send_cmd(f"STATUS {id_c}") == f"{id_c} DONE 0"
assert send_cmd(f"STATUS {id_d}") == f"{id_d} DONE 0"
print(f"[PASS] Crash recovery verified: A stayed DONE (not re-dispatched), B/C/D ran in order {dispatched}")
PYEOF

echo "=== ALL TESTS PASSED ==="
