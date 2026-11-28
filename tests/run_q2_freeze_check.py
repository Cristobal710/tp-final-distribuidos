"""Opt-in Docker smoke: the production monitor restarts a SIGSTOP cache leader.

All containers, the broker, shared volume and network use a unique test prefix.
No existing deployment/state is used. The monitor alone receives Docker access.
"""
import argparse
import json
from pathlib import Path
import subprocess
import time
import uuid

ROOT = Path(__file__).resolve().parent.parent


def command(*arguments, check=True, timeout=90):
    result = subprocess.run(arguments, cwd=ROOT, capture_output=True, text=True, timeout=timeout)
    if check and result.returncode:
        raise RuntimeError(f'{arguments}:\n{result.stdout}\n{result.stderr}')
    return result.stdout.strip()


def wait_for(predicate, timeout=60):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.25)
    raise TimeoutError('Docker cache freeze recovery did not finish')


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--no-build', action='store_true')
    parser.add_argument('--cache-image', default='tp-final-distribuidos-image_cache_0')
    parser.add_argument('--monitor-image', default='tp-final-distribuidos-monitor_0')
    args = parser.parse_args()
    if not args.no_build:
        command('docker', 'compose', 'build', 'image_cache_0', 'monitor_0', 'rabbitmq', timeout=600)
    prefix = 'tpq2freeze' + uuid.uuid4().hex[:12]
    broker, monitor = prefix + '-broker', prefix + '-monitor'
    caches = [prefix + '-cache0', prefix + '-cache1']
    volume = prefix + '-state'
    owned = [monitor, *caches, broker]
    command('docker', 'network', 'create', prefix)
    command('docker', 'volume', 'create', volume)

    def run_python(container, code):
        return command('docker', 'exec', container, 'python3', '-c', code, timeout=30)

    def broker_ready():
        result = subprocess.run(['docker', 'exec', '--user', 'rabbitmq', broker,
                                 'rabbitmq-diagnostics', '-q', 'check_port_connectivity'],
                                capture_output=True, timeout=15)
        return result.returncode == 0

    def leader_ready():
        code = (
            "import socket; s=socket.socket(socket.AF_INET,socket.SOCK_DGRAM); s.settimeout(.2); "
            f"s.sendto(b'PING {caches[1]}:freeze',('image_cache_1',9000)); "
            "print(s.recvfrom(1024)[0].decode())"
        )
        try:
            return run_python(caches[0], code) == f'PONG {caches[1]}:freeze ok'
        except RuntimeError:
            return False

    def process_state():
        return json.loads(command('docker', 'inspect', '-f', '{{json .State}}', caches[1]))

    def lock_owner(container):
        code = (
            "import os; inode=str(os.stat('/data/cache/leader.lock').st_ino); "
            "lines=open('/proc/locks').readlines(); "
            "print(any(len(p:=line.split())>5 and p[1]=='FLOCK' and p[4]=='1' "
            "and p[5].endswith(':'+inode) for line in lines))"
        )
        return run_python(container, code) == 'True'

    def one_consumer():
        code = (
            "import pika; c=pika.BlockingConnection(pika.ConnectionParameters(host='rabbitmq')); "
            "print(c.channel().queue_declare(queue='q2_cache_requests',passive=True).method.consumer_count); c.close()"
        )
        return run_python(caches[0], code) == '1'

    def job_rpc(method):
        code = f"""
import json,time,pika
from common.protocol import cache_protocol as rpc
c=pika.BlockingConnection(pika.ConnectionParameters(host='rabbitmq'))
ch=c.channel(); ch.confirm_delivery()
extra={{'action':'REGISTER','job':{{'name':'freeze','article_url':'article','image_url':'image'}}}} if {method!r}=='SET' else {{}}
request=rpc.request({method!r},'JOB','freeze-client','b0:b:i0',0,**extra)
ch.basic_publish('', 'q2_cache_requests',rpc.encode(request),pika.BasicProperties(delivery_mode=2),mandatory=True)
deadline=time.monotonic()+15
while time.monotonic()<deadline:
    delivery,properties,body=ch.basic_get('control_image_downloader.0',auto_ack=True)
    if delivery:
        reply=rpc.decode(body)
        if reply['request_id']==request['request_id']:
            assert reply['status']=='JOB' and reply['owner_id']==0,reply
            print(json.dumps(reply)); break
    c.sleep(.05)
else: raise TimeoutError('cache RPC after Docker restart')
c.close()
"""
        return json.loads(run_python(caches[0], code))

    try:
        command('docker', 'run', '-d', '--name', broker, '--network', prefix,
                '--network-alias', 'rabbitmq', 'tp-rabbitmq')
        wait_for(broker_ready, timeout=90)
        for index, name in enumerate(caches):
            command('docker', 'run', '-d', '--name', name, '--network', prefix,
                    '--network-alias', f'image_cache_{index}', '-v', volume + ':/data/cache',
                    '-e', f'HEARTBEAT_NAME={name}',
                    '-e', f'IMAGE_CACHE_ID={index}', '-e', 'IMAGE_CACHE_AMOUNT=2',
                    '-e', 'IMAGE_DOWNLOADER_AMOUNT=1', args.cache_image)
        wait_for(leader_ready)
        assert lock_owner(caches[1]) and not lock_owner(caches[0]), 'Highest cache must hold the sole flock'
        assert one_consumer(), 'Expected exactly one cache consumer before failure'
        job_rpc('SET')
        before = process_state()
        print(f'Before SIGSTOP: leader PID={before["Pid"]}, sole flock and consumer verified', flush=True)
        command('docker', 'kill', '--signal', 'STOP', caches[1])
        assert lock_owner(caches[1]), 'SIGSTOP unexpectedly released the flock'
        command('docker', 'run', '-d', '--name', monitor, '--network', prefix,
                '--network-alias', 'monitor_0', '-v', '/var/run/docker.sock:/var/run/docker.sock',
                '-e', 'MONITOR_ID=0', '-e', 'MONITOR_AMOUNT=1',
                '-e', 'WATCHED_NODES=' + ','.join(caches), '-e', 'PING_INTERVAL_SECONDS=0.2',
                '-e', 'MISSED_PINGS=3', '-e', 'RESTART_GRACE_SECONDS=3', args.monitor_image)
        wait_for(lambda: process_state()['StartedAt'] != before['StartedAt'] and leader_ready())
        after = process_state()
        assert after['Pid'] != before['Pid'], 'Production DockerRestarter did not replace the stopped process'
        assert lock_owner(caches[1]) and not lock_owner(caches[0]), 'Recovered leader must own the sole flock'
        assert one_consumer(), 'Expected exactly one cache consumer after recovery'
        recovered = job_rpc('GET')
        print(f'PASS production SIGSTOP /restart?t=0: new PID={after["Pid"]}, '
              f'owner={recovered["owner_id"]}, sole flock and consumer, durable job intact', flush=True)
    except Exception:
        for name in (monitor, *caches):
            print(name + '\n' + command('docker', 'logs', name, check=False), flush=True)
        raise
    finally:
        # Disable supervision before intentionally removing its watched workers.
        command('docker', 'stop', '-t', '35', monitor, check=False, timeout=45)
        command('docker', 'rm', '-f', *owned, check=False, timeout=60)
        command('docker', 'volume', 'rm', volume, check=False)
        command('docker', 'network', 'rm', prefix, check=False)


if __name__ == '__main__':
    main()
