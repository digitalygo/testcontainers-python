import json
import os
import subprocess
import sys
import time
from urllib.parse import quote
import redis,psycopg
kind,port=sys.argv[1:]; port=int(port); secret=os.environ['TC_DB_SECRET']
assert 1023 < port < 65536
socket_url = os.environ["CONTAINER_HOST"]
if not socket_url.startswith("unix:///"):
    raise RuntimeError("The test requires its private rootless Libpod socket")
name = quote(os.environ["TC_DB_NAME"], safe="")
response = subprocess.check_output(
    [
        "curl", "--fail", "--silent", "--show-error", "--max-time", "5",
        "--unix-socket", socket_url.removeprefix("unix://"),
        f"http://localhost/v5.4.2/libpod/containers/{name}/json",
    ],
)
state = json.loads(response)["State"]
if state["Running"] is not True:
    raise RuntimeError("The SDK did not start the database in the private Libpod store")
deadline=time.monotonic()+70
while True:
    try:
        if kind=='redis':
            with redis.Redis(host='127.0.0.1',port=port,password=secret,socket_timeout=2,socket_connect_timeout=2) as c:
                assert c.ping()
                assert c.set('tc-smoke','actual-value',ex=60)
                assert c.get('tc-smoke')==b'actual-value'
        elif kind=='postgres':
            with psycopg.connect(host='127.0.0.1',port=port,dbname='smokedb',user='smokeuser',password=secret,connect_timeout=2,options='-c statement_timeout=3000') as c:
                c.execute('CREATE TEMP TABLE smoke (val text not null)')
                c.execute('INSERT INTO smoke VALUES (%s)',('actual-value',))
                assert c.execute('SELECT val FROM smoke').fetchone()==('actual-value',)
        else:
            raise ValueError(kind)
        print(f'PASS {kind}: private Libpod container; authenticated read/write via mapped localhost port',flush=True)
        break
    except (redis.ConnectionError,redis.TimeoutError,psycopg.OperationalError) as e:
        if time.monotonic()>=deadline:
            raise
        time.sleep(0.5)
