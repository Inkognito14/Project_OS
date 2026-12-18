import concurrent.futures
import os
from pathlib import Path
import shutil
import socket
import subprocess as sp
import tempfile
from time import sleep, monotonic

root = Path(__file__).resolve().parents[1]
host, port = '127.0.0.1', '5000'
processes = []

def start(*args):
    log = open(f"process{len(processes)}.log","w")
    p = sp.Popen(args, stdout=log, stderr=sp.STDOUT, text=True)
    processes.append(p)
    for _ in range(200):
        log.flush()
        lines = Path(log.name).read_text().splitlines()
        if lines: break
        sleep(.01)
    line = lines[0]
    log.close()
    print(line)
    assert line == ('server: listening on port 5000' if args[0] == './server'
                    else 'worker: connected to 127.0.0.1:5000, K=1')
    return p

def stop(p, crash=False):
    p.kill() if crash else p.terminate()
    assert p.wait(timeout=2) == (-9 if crash else 0)

def client(*args, rc=0, err=b''):
    r = sp.run(['./client',host,port,*map(str,args)], capture_output=True, timeout=3)
    assert (r.returncode,r.stderr)==(rc,err), (args,r)
    return r.stdout

def submit(cmd, timeout=10, priority=None):
    args = [] if priority is None else [priority]
    jid = client('submit',cmd,timeout,*args).decode().strip()
    assert jid.startswith('T03-') and jid[4:].isdigit()
    return jid

def status(j):
    line = client('status',j).decode()
    assert line.startswith(j+' ')
    return line[len(j)+1:].strip()

def done(ids,limit=5):
    end = monotonic()+limit
    for j in ids:
        while status(j)!='DONE 0':
            assert monotonic()<end, (j,status(j))
            sleep(.05)

def count(cmd):
    return int(sp.run(['pgrep','-xfc',cmd],capture_output=True).stdout)

def check():
    s = start('./server',port)
    w = start('./worker',host,port,'1')
    print('01 PASS')
    j = submit('echo hello')
    sleep(2)
    assert status(j)=='DONE 0' and client('fetch',j)==b'hello\n'
    print('02 PASS')
    a,b = submit('exit 3'),submit('ls /nonexistent')
    sleep(1)
    assert status(a)=='DONE 3' and status(b)=='DONE 2'
    assert client('fetch',a)==b'' and b'No such file' in client('fetch',b)
    print('03 PASS')
    j = submit('sleep 100',2)
    sleep(4)
    assert status(j)=='KILLED TIMEOUT' and not count('sleep 100')
    print('04 PASS')
    j = submit('sleep 30',60)
    sleep(1)
    assert status(j)=='RUNNING'
    assert client('fetch',j,rc=1,err=f'{j} NOT FINISHED\n'.encode())==b''
    assert client('cancel',j)==f'{j} CANCELLED\n'.encode()
    assert status(j)=='CANCELLED' and not count('sleep 30')
    assert client('cancel',j,rc=1)==f'{j} ALREADY FINISHED\n'.encode()
    print('05 PASS')
    t=monotonic()
    ids=[submit('sleep 3') for _ in range(3)]
    peak=0
    while not all(status(j)=='DONE 0' for j in ids):
        peak=max(peak,count('sleep 3'))
        assert peak<=1 and monotonic()-t<12
        sleep(.5)
    print('06 PASS peak',peak)
    t=monotonic()
    with concurrent.futures.ThreadPoolExecutor(8) as pool:
        ids=list(pool.map(submit,['sleep 2']*8))
    elapsed=monotonic()-t
    assert len(set(ids))==8 and elapsed<2
    done(ids,25-elapsed)
    print('07 PASS ids %.3fs total %.3fs'%(elapsed,monotonic()-t))
    with socket.create_connection((host,int(port))):
        t=monotonic()
        j=submit('echo x')
        assert monotonic()-t<2
        done([j])
    print('08 PASS')
    for verb in ('status','cancel','fetch'):
        for unknown in ('T12-99999','T03-99999'):
            assert client(verb,unknown,rc=2)==f'{unknown} UNKNOWN\n'.encode()
    print('09 PASS')
    def no_zombies():
        ps=sp.run(['ps','-o','pid,ppid,stat,comm','--ppid',str(w.pid)],capture_output=True,text=True)
        assert ps.returncode in (0,1) and ps.stdout
        assert all('Z' not in line.split()[2] for line in ps.stdout.splitlines()[1:])
    no_zombies()
    print('10 PASS')
    def fds():
        sleep(.25)
        return [len(os.listdir(f'/proc/{p.pid}/fd')) for p in (s,w)]
    before=fds()
    ids=[submit('echo hi') for _ in range(100)]
    done(ids,30)
    after=fds()
    assert before==after,(before,after)
    no_zombies()
    print('11 PASS',before,after)
    j=submit('sleep 30',60)
    sleep(1)
    stop(w)
    sleep(2)
    assert status(j)=='KILLED SIGNAL 9' and not count('sleep 30')
    stop(s)
    stop(start('./server',port))
    print('12 PASS')
    Path('jobs.log').unlink()
    s=start('./server',port)
    w=start('./worker',host,port,'1')
    a=submit('echo a')
    sleep(2)
    b,c=submit('sleep 4',20),submit('echo c')
    sleep(1)
    assert [status(x) for x in (a,b,c)]==['DONE 0','RUNNING','QUEUED']
    stop(s,True)
    stop(w)
    s=start('./server',port)
    w=start('./worker',host,port,'1')
    sleep(12)
    assert all(status(x)=='DONE 0' for x in (a,b,c))
    assert client('fetch',a)==b'a\n' and client('fetch',c)==b'c\n'
    d=submit('echo d')
    assert d not in (a,b,c)
    print('13 PASS',a,b,c,d)
    j=submit('head -c 300000 /dev/zero')
    k=submit("printf 'abc'")
    done([d,j,k])
    assert client('fetch',j)==bytes(300000) and client('fetch',k)==b'abc'
    print('PASS 300000 bytes and no final newline')
    stop(w)
    stop(s)
    Path('jobs.log').unlink()
    s=start('./server',port)
    old=submit('echo aged',10,0)
    sleep(6)
    fresh=submit('echo fresh',10,1)
    high=submit('echo high',10,7)
    w=start('./worker',host,port,'1')
    done([old,fresh,high])
    order=[line.split()[1] for line in Path('jobs.log').read_text().splitlines()
           if line.endswith(' RUNNING')]
    assert order==[high,old,fresh], order
    print('PASS aging',order)
    j=submit('printf partial && sleep 20',30)
    sleep(.4)
    assert client('cancel',j)==f'{j} CANCELLED\n'.encode()
    assert client('fetch',j)==b'partial'
    stop(w)
    stop(s)
    s=start('./server',port)
    assert status(j)=='CANCELLED' and client('fetch',j)==b'partial'
    print('PASS cancelled output after restart')
    stop(s)

if __name__=='__main__':
    assert __debug__
    os.environ['LC_ALL']='C'
    os.environ.pop('TEAM_ID',None)
    os.environ.pop('SCHED_POLICY',None)
    with tempfile.TemporaryDirectory() as temp:
        os.chdir(temp)
        shutil.copytree(root/'src','src')
        shutil.copy(root/'Makefile','.')
        sp.run(['make'],check=True)
        try:
            check()
        finally:
            for p in reversed(processes):
                if p.poll() is None:
                    p.terminate()
                    p.wait(timeout=3)
