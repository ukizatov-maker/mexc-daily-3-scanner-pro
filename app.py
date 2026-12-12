import os,time,json,threading,statistics as st,math,datetime
from urllib.request import urlopen,Request
from urllib.parse import urlsplit
from http.server import ThreadingHTTPServer,BaseHTTPRequestHandler
from concurrent.futures import ThreadPoolExecutor, as_completed
L=threading.RLock()
S={'status':'Запуск','total':0,'checked':0,'errors':0,'quotes':{},'quote_time':0,'signals':{},'journal':[],'day':'','pnl':0,'capital':1000}
FEE=.002
def get(p):
 with urlopen(Request('https://contract.mexc.com/api/v1/contract/'+p,headers={'User-Agent':'Mozilla/5.0'}),timeout=10) as r:j=json.load(r)
 if not j.get('success'):raise ValueError(str(j)[:120])
 return j['data']
def day():return datetime.datetime.now(datetime.timezone.utc).date().isoformat()
def roll():
 if S['day']!=day():S['day']=day();S['pnl']=0
def reserved():return sum(j['risk'] for j in S['journal'] if j['result']=='OPEN')
def allowed():return S['pnl']<30 and S['pnl']-reserved()-5>=-20 and sum(j['result']=='OPEN' for j in S['journal'])<4
def quotes():
 while True:
  try:
   t=get('ticker');now=time.time()
   with L:
    roll();S['quotes']={x['symbol']:{'p':float(x['lastPrice']),'bid':float(x.get('bid1') or 0),'ask':float(x.get('ask1') or 0),'volume':float(x.get('amount24') or 0)} for x in t if x.get('lastPrice')}
    S['quote_time']=now
    for j in S['journal']:
     if j['result']!='OPEN':continue
     q=S['quotes'].get(j['symbol'])
     if not q:continue
     p=q['bid'] if j['side']=='LONG' else q['ask']
     if p<=0:continue
     sign=1 if j['side']=='LONG' else -1
     stop=sign*(p-j['sl'])<=0;target=sign*(p-j['tp'])>=0
     if stop or target or now>=j['expires']:
      pnl=j['qty']*(sign*(p-j['entry'])-FEE*j['entry'])
      j.update(result='SL' if stop else 'TP' if target else 'TIME',exit=p,pnl=round(pnl,2),closed=now)
      S['pnl']+=pnl
   print('QUOTES',len(t),flush=True) if int(now)%60<3 else None
  except Exception as e:S['error']=str(e)[:160]
  time.sleep(3)
def analyze(s,tf):
 step={'Min1':60,'Min5':300,'Min15':900}[tf]
 k=get('kline/'+s+'?interval='+tf)
 a=sorted((int(t),float(o),float(h),float(l),float(c),float(v)) for t,o,h,l,c,v in zip(k['time'],k['open'],k['high'],k['low'],k['close'],k['vol']) if int(t)+step<=time.time())[-40:]
 if len(a)<30 or any(y[0]-x[0]!=step for x,y in zip(a,a[1:])):return
 t,o,h,l,c,v=a[-1]
 if time.time()-t-step>min(step,90) or c<=0:return
 prev=a[-21:-1];hi=max(x[2] for x in prev);lo=min(x[3] for x in prev)
 atr=st.mean(max(x[2]-x[3],abs(x[2]-y[4]),abs(x[3]-y[4])) for y,x in zip(a[-15:-1],a[-14:]))
 vr=v/max(st.median(x[5] for x in prev),1e-12);move=a[-2][4]/a[-12][4]-1
 sign=0;pattern=''
 if vr>=1.3:
  if l<lo and c>lo and c>o:sign=1;pattern='Liquidity Sweep'
  elif h>hi and c<hi and c<o:sign=-1;pattern='Liquidity Sweep'
  elif move>=.025 and c<o and c<a[-2][3]:sign=-1;pattern='Pump Reversal'
  elif move<=-.025 and c>o and c>a[-2][2]:sign=1;pattern='Dump Recovery'
  elif c>hi and c>o:sign=1;pattern='Breakout'
  elif c<lo and c<o:sign=-1;pattern='Breakout'
 if not sign:return
 with L:
  q=S['quotes'].get(s);now=time.time()
  if not q or now-S['quote_time']>12 or q['volume']<100000 or not 0<q['bid']<=q['ask']:return
  if (q['ask']-q['bid'])/q['p']>.0015:return
  p=q['ask'] if sign==1 else q['bid']
  if abs(p-c)>max(atr*.5,c*.001):return
  risk=max(atr*1.3,p*.003, p-l if sign==1 else h-p)
  reward=3*(risk+FEE*p)+FEE*p
  if risk/p>.02 or reward/p>.08:return
  key=s+' '+tf
  if S['signals'].get(key,{}).get('anchor')==t:return
  roll()
  S['signals'][key]={'symbol':s,'tf':tf,'pattern':pattern,'side':'LONG' if sign==1 else 'SHORT','entry':p,'sl':p-sign*risk,'tp':p+sign*reward,'rr':3,'risk':0,'anchor':t,'time':now,'expires':now+min(step,120),'result':'WATCH'}
  if not allowed() or any(j['symbol']==s and j['result']=='OPEN' for j in S['journal']):return
  qty=min(5/(risk+FEE*p),max(0,1000-sum(j['qty']*j['entry'] for j in S['journal'] if j['result']=='OPEN'))/p)
  if qty*p<10:return
  j={'symbol':s,'tf':tf,'pattern':pattern,'side':'LONG' if sign==1 else 'SHORT','entry':p,'sl':p-sign*risk,'tp':p+sign*reward,'rr':3,'risk':qty*(risk+FEE*p),'qty':qty,'anchor':t,'time':now,'expires':now+step*12,'result':'OPEN','volume_ratio':round(vr,2)}
  S['signals'][key]=j.copy();S['journal'].append(j)
  print('SIGNAL',s,tf,pattern,p,flush=True)
def task(s,tf):
 try:analyze(s,tf)
 except Exception as e:
  with L:S['errors']+=1;S['error']=str(e)[:160]
 finally:
  with L:
   S['progress'][tf]['checked']+=1
   S['checked']=sum(x['checked'] for x in S['progress'].values())
S['progress']={tf:{'checked':0,'total':0} for tf in ('Min1','Min5','Min15')}
gate=threading.Lock()
next_request=0
def paced_task(s,tf):
 global next_request
 with gate:
  wait=max(0,next_request-time.monotonic())
  if wait:time.sleep(wait)
  next_request=time.monotonic()+.12
 task(s,tf)
def scan_tf(tf):
 with ThreadPoolExecutor(max_workers=3) as pool:
  while True:
   try:
    d=get('detail');active={x['symbol'] for x in d if x.get('quoteCoin')=='USDT' and x.get('state')==0}
    with L:
     symbols=sorted(active,key=lambda s:S['quotes'].get(s,{}).get('volume',0),reverse=True)
     S['progress'][tf]={'checked':0,'total':len(symbols)}
     S['total']=sum(x['total'] for x in S['progress'].values())
     S['status']='Параллельно 1m / 5m / 15m'
    for i in range(0,len(symbols),12):
     futures=[pool.submit(paced_task,s,tf) for s in symbols[i:i+12]]
     for f in as_completed(futures):f.result()
    print('SCAN COMPLETE',tf,len(symbols),flush=True)
   except Exception as e:
    with L:S['error']=str(e)[:160];S['errors']+=1
    time.sleep(10)
def scan():
 for tf in ('Min1','Min5','Min15'):
  threading.Thread(target=scan_tf,args=(tf,),daemon=True).start()
HTML="""<!doctype html><html lang="ru"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>MEXC DAILY 3% PRO</title><style>*{box-sizing:border-box}body{background:#101827;color:#eee;font:15px system-ui;padding:12px;max-width:700px;margin:auto;overflow-wrap:anywhere}article,section,details{background:#202d40;padding:12px;border-radius:12px;margin:9px 0}b{font-size:19px}small{color:#b9c5d6}.long{color:#62df99}.short{color:#ff8888}</style><h2>MEXC DAILY 3% PRO</h2><section id="stats"></section><p id="status"></p><h3>Активные сигналы</h3><div id="rows"></div><details><summary>Журнал виртуальных сделок</summary><div id="journal"></div></details><small>Депозит 1000 USDT, цель 30, лимит 20, риск до 5 на сделку. UTC. Расходы 0,2% номинала. Журнал в памяти. Проверка по снимкам котировок, не реальные исполнения. Лимит не гарантирует защиту от гэпов.</small><script>
const $=x=>document.getElementById(x),f=x=>Number(x).toLocaleString('ru-RU',{maximumSignificantDigits:10});async function load(){try{let d=await(await fetch('/api')).json();$('stats').textContent='Депозит 1000 USDT | Цель +30 | Лимит −20 | Сегодня '+f(d.pnl)+' USDT | '+(d.allowed?'Поиск разрешён':'Пауза по Risk Guard');$('status').textContent=d.status+' '+Object.entries(d.progress).map(([k,v])=>k+': '+v.checked+'/'+v.total).join(' | ')+' | Котировки '+Object.keys(d.quotes).length+' | Возраст '+Math.round(Date.now()/1000-d.quote_time)+'с | Ошибок '+d.errors;$('rows').replaceChildren();let rows=[...d.journal.filter(j=>j.result==='OPEN'),...Object.values(d.signals).filter(j=>j.result==='WATCH'&&j.expires>Date.now()/1000)].sort((a,b)=>b.time-a.time);for(let j of rows){let e=document.createElement('article'),b=document.createElement('b');b.className=j.side==='LONG'?'long':'short';b.textContent=j.symbol+' '+j.side;e.append(b);let p=document.createElement('p');p.textContent=(j.result==='WATCH'?'Наблюдение, не виртуальный вход | ':'Виртуальная позиция | ')+j.pattern+' | '+j.tf+' | '+new Date(j.time*1000).toLocaleTimeString();e.append(p);for(let [k,v] of [['Вход',j.entry],['Сейчас',d.quotes[j.symbol]?.p],['Stop Loss',j.sl],['Take Profit',j.tp],['RR',j.rr],['Риск USDT',j.risk]]){let a=document.createElement('div');a.textContent=k+': '+(v==null?'—':f(v));e.append(a)}$('rows').append(e)}if(!rows.length)$('rows').textContent='Нет подтверждённых сигналов';$('journal').replaceChildren();for(let j of d.journal.slice(-100).reverse()){let p=document.createElement('p');p.textContent=j.symbol+' '+j.side+' '+j.pattern+' '+j.result+' '+(j.pnl==null?'':f(j.pnl)+' USDT');$('journal').append(p)}}catch(e){$('status').textContent='Ошибка связи'}}load();setInterval(load,3000)
</script></html>"""
class H(BaseHTTPRequestHandler):
 def do_HEAD(self):self.reply(False)
 def do_GET(self):self.reply(True)
 def reply(self,body):
  p=urlsplit(self.path).path
  if p=='/':d=HTML.encode();m='text/html; charset=utf-8'
  elif p=='/api':
   with L:roll();d=json.dumps({**S,'allowed':allowed()},allow_nan=False).encode()
   m='application/json'
  elif p=='/health':d=b'ok';m='text/plain'
  else:self.send_error(404);return
  self.send_response(200);self.send_header('Content-Type',m);self.send_header('Content-Length',str(len(d)));self.send_header('Cache-Control','no-store');self.end_headers()
  if body:self.wfile.write(d)
if __name__=='__main__':
 threading.Thread(target=quotes,daemon=True).start()
 threading.Thread(target=scan,daemon=True).start()
 ThreadingHTTPServer(('0.0.0.0',int(os.environ.get('PORT','10000'))),H).serve_forever()
