import os,subprocess
from testcontainers.core.container import DockerContainer
k,p=os.environ['TC_DB_KIND'],int(os.environ['TC_DB_PORT'])
c=DockerContainer(os.environ['TC_DB_IMAGE']).with_name(os.environ['TC_DB_NAME']).with_exposed_ports(p)
if k=='redis': c.with_command(['redis-server','--requirepass',os.environ['TC_DB_SECRET']])
else: c.with_envs(POSTGRES_USER='smokeuser',POSTGRES_PASSWORD=os.environ['TC_DB_SECRET'],POSTGRES_DB='smokedb')
with c:
    subprocess.run([os.environ['TC_DB_PY'],os.environ['TC_DB_PROBE'],k,str(c.get_exposed_port(p))],check=True)
