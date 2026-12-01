import json, os, signal, threading, logging
from urllib.request import Request, urlopen
import paho.mqtt.client as mqtt
logging.basicConfig(level=logging.INFO)
ROOT='hughesnet_sandbox/v1'
FIELDS={'wan':{'signal_strength':['sat_rx_ss']},'system':{'satellite_receive':['srs','value'],'satellite_transmit':['sts','value'],'tcp_acceleration':['tcp_a','value'],'service_status':['sus_s','value']},'summary':{'state_code':['state_code','value'],'overall_state':['summary','value'],'allowance_mb':['allowance','value']},'lan':{'ethernet_link':['interface_link'],'ethernet_speed':['interface_speed'],'ethernet_duplex':['interface_duplex'],'bytes_rx':['bytes_rx'],'bytes_tx':['bytes_tx']}}
NAMES=[n for f in FIELDS.values() for n in f]+['communications_healthy','modem_operational']
BINARY={'communications_healthy','modem_operational'}
stop=threading.Event(); ready=threading.Event()
for sig in (signal.SIGTERM,signal.SIGINT): signal.signal(sig,lambda *_:stop.set())
with open('/data/options.json') as f: opts=json.load(f)
req=Request('http://supervisor/services/mqtt',headers={'Authorization':'Bearer '+os.environ['SUPERVISOR_TOKEN']})
with urlopen(req,timeout=10) as r: broker=json.load(r)['data']
c=mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,client_id='hughesnet_sandbox_v1')
c.username_pw_set(broker['username'],broker['password'])
c.will_set(ROOT+'/availability','offline',qos=1,retain=True)
def connected(client,userdata,flags,reason_code,properties):
    if not reason_code.is_failure: ready.set()
def disconnected(*args): ready.clear()
c.on_connect=connected; c.on_disconnect=disconnected
def send(topic,value,retain=True):
    info=c.publish(topic,value,qos=1,retain=retain)
    info.wait_for_publish(timeout=5)
def config_topic(n):
    return 'homeassistant/'+('binary_sensor' if n in BINARY else 'sensor')+'/hughesnet_sandbox_'+n+'/config'
def discover():
    for n in NAMES:
        cfg={'name':n.replace('_',' ').title(),'unique_id':'hughesnet_sandbox_'+n,'state_topic':ROOT+'/'+n+'/state','availability':[{'topic':ROOT+'/availability'},{'topic':ROOT+'/'+n+'/availability'}],'availability_mode':'all','expire_after':180,'device':{'identifiers':['hughesnet_sandbox_v1'],'name':'HughesNet Sandbox'}}
        if n in BINARY: cfg.update(payload_on='ON',payload_off='OFF')
        if n=='allowance_mb': cfg['unit_of_measurement']='MB'
        if n in ('bytes_rx','bytes_tx'): cfg['unit_of_measurement']='B'
        send(config_topic(n),json.dumps(cfg))
def collect():
    values={}; health={}
    for endpoint,fields in FIELDS.items():
        try:
            with urlopen('http://'+opts['modem_host']+'/api/home/status/'+endpoint+'?src=lui',timeout=5) as r: raw=json.load(r)
            extracted={}
            for n,path in fields.items():
                v=raw
                for k in path: v=v[k]
                if type(v) not in (str,int,float): raise ValueError(n)
                extracted[n]=v
            values.update(extracted); health[endpoint]=True
        except (OSError,ValueError,KeyError,TypeError):
            values.update(dict.fromkeys(fields)); health[endpoint]=False
    values['communications_healthy']=all(health.values())
    values['modem_operational']=None if not health['summary'] else values['overall_state']=='up' and values['state_code']=='0.0.0'
    logging.info('Endpoint health: %s',health)
    return values
c.connect_async(broker['host'],broker['port'],60); c.loop_start()
try:
    while not stop.is_set():
        if not ready.wait(2): continue
        try:
            if opts.get('cleanup_only'):
                for n in NAMES:
                    send(config_topic(n),'')
                    for suffix in ('state','availability'): send(ROOT+'/'+n+'/'+suffix,'')
                break
            discover()
            for n,v in collect().items():
                if v is None: send(ROOT+'/'+n+'/availability','offline')
                else:
                    send(ROOT+'/'+n+'/state',('ON' if v else 'OFF') if n in BINARY else str(v),False)
                    send(ROOT+'/'+n+'/availability','online')
            send(ROOT+'/availability','online')
        except (RuntimeError,ValueError) as e: logging.warning('Publish failed: %s',e)
        stop.wait(60)
finally:
    if ready.is_set(): send(ROOT+'/availability','offline')
    c.disconnect(); c.loop_stop()
