import os,time,json,math,threading,statistics as st
from urllib.request import urlopen,Request
from http.server import ThreadingHTTPServer,BaseHTTPRequestHandler
from urllib.parse import urlsplit
HORIZONS=(1,3,5,60,300)
SYMBOL='FIGHT_USDT'
L=threading.RLock()
S={'status':'Запуск','price':None,'quote_time':0,'updated':0,'rows':[],'error':'','history':0,'updates':0}
J=[]
models={h:{'w':[0.0]*11,'n':0,'correct':0,'live_n':0,'live_correct':0,'live_learned':0,'ties':0,'pending':[]} for h in HORIZONS}
def get(path):
 with urlopen(Request('https://contract.mexc.com/api/v1/contract/'+path,headers={'User-Agent':'Mozilla/5.0'}),timeout=12) as r:j=json.load(r)
 if not j.get('success'):raise ValueError(str(j)[:180])
 return j['data']
def whales():
 size=0;previous_oi=None;previous_time=0
 while True:
  try:
   if not size:
    d=get('detail?symbol='+SYMBOL)
    if isinstance(d,list):d=next(x for x in d if x['symbol']==SYMBOL)
    size=float(d['contractSize'])
    if size<=0:raise ValueError('contractSize')
   trades=get('deals/'+SYMBOL+'?limit=100')
   now=time.time()
   recent=[]
   for t in trades:
    ts=float(t['t']);ts=ts/1000 if ts>1e11 else ts
    if 0<=now-ts<=60 and int(t['T']) in (1,2):recent.append((int(t['T']),float(t['p'])*float(t['v'])*size))
   threshold=max(1000,5*st.median(v for _,v in recent)) if recent else 1000
   buy=sum(v for side,v in recent if side==1 and v>=threshold)
   sell=sum(v for side,v in recent if side==2 and v>=threshold)
   book=get('depth/'+SYMBOL+'?limit=20')
   bid=sum(float(x[0])*float(x[1])*size for x in book['bids'][:20])
   ask=sum(float(x[0])*float(x[1])*size for x in book['asks'][:20])
   q=get('ticker?symbol='+SYMBOL)
   if isinstance(q,list):q=next(x for x in q if x['symbol']==SYMBOL)
   oi=float(q['holdVol'])
   change=(oi/previous_oi-1) if previous_oi and now-previous_time<=90 else 0
   previous_oi=oi;previous_time=now
   flow=(buy-sell)/max(buy+sell,1);imb=(bid-ask)/max(bid+ask,1)
   with L:S['whale']={'time':now,'buy':buy,'sell':sell,'threshold':threshold,'count':len(recent),'flow':flow,'book':imb,'oi':oi,'oi_change':change,'features':[flow,imb,max(-1,min(1,change*100)),min(1,math.log1p((buy+sell)/1000)/5)]}
  except Exception as e:
   with L:S['whale_error']=str(e)[:150]
  time.sleep(10)
def quote():
 while True:
  try:
   q=get('ticker?symbol='+SYMBOL)
   if isinstance(q,list):q=next(x for x in q if x['symbol']==SYMBOL)
   if q.get('symbol')!=SYMBOL:raise ValueError('Неверный инструмент')
   p=float(q['lastPrice'])
   if p<=0:raise ValueError('Неверная цена')
   with L:S.update(price=p,quote_time=time.time(),bid=float(q.get('bid1') or 0),ask=float(q.get('ask1') or 0))
  except Exception as e:
   with L:S['error']='Котировки: '+str(e)[:150]
  time.sleep(3)
def candles(interval,step):
 k=get('kline/'+SYMBOL+'?interval='+interval)
 a=sorted((int(t),float(o),float(h),float(l),float(c),float(v)) for t,o,h,l,c,v in zip(k['time'],k['open'],k['high'],k['low'],k['close'],k['vol']) if int(t)+step<=time.time())
 a=list({x[0]:x for x in a}.values())
 if not a or time.time()-a[-1][0]-step>step*2:raise ValueError('Устаревшие свечи '+interval)
 i=len(a)-1
 while i>0 and a[i][0]-a[i-1][0]==step:i-=1
 return a[i:]
def features(a,i):
 c=a[i][4];p=[x[4] for x in a[i-20:i+1]]
 vol=max(st.stdev([math.log(y/x) for x,y in zip(p,p[1:])]),.0003)
 clip=lambda x:max(-4,min(4,x))
 return [1,clip(math.log(c/p[-2])/vol),clip(math.log(c/p[-4])/vol),clip(math.log(c/p[-6])/vol),clip(math.log(c/st.mean(p))/vol),clip(math.log((a[i][5]+1)/(st.mean(x[5] for x in a[i-20:i])+1))),clip((c-a[i][1])/max(a[i][2]-a[i][3],c*.0001)),0,0,0,0]
def predict(m,x):
 z=max(-20,min(20,sum(w*v for w,v in zip(m['w'],x))))
 return 1/(1+math.exp(-z))
def learn(m,x,y,live=False):
 p=predict(m,x);m['correct']+=int((p>=.5)==bool(y));m['n']+=1
 if live:m['live_n']+=1;m['live_correct']+=int((p>=.5)==bool(y))
 lr=.025
 m['w']=[w+lr*((y-p)*v-.001*w) for w,v in zip(m['w'],x)]
def worker():
 last=0;trained={h:0 for h in HORIZONS};seen={h:set() for h in HORIZONS}
 while True:
  try:
   a=candles('Min1',60);b=candles('Min5',300)
   if len(a)<50 or len(b)<100:raise ValueError('Недостаточно непрерывной истории')
   stamp=a[-1][0]
   if stamp==last:time.sleep(4);continue
   with L:q={k:S.get(k) for k in ('price','bid','ask','quote_time')}
   if not q['price'] or time.time()-q['quote_time']>12:raise ValueError('Нет свежей котировки')
   rows=[]
   for h in HORIZONS:
    data=a if h<=5 else b;step=60 if h<=5 else 300;n=h if h<=5 else h//5;m=models[h]
    for i in range(20,len(data)-n):
     t=data[i][0]
     if t<=trained[h]:continue
     x=features(data,i);y=int(data[i+n][4]>data[i][4]);learn(m,x,y);trained[h]=t
    for item in list(m['pending']):
     target=item['target']
     actual=next((z[4] for z in a if z[0]+60==target),None)
     if actual is None and target%300==0:actual=next((z[4] for z in b if z[0]+300==target),None)
     if actual is not None:
      y=int(actual>item['base'])
      if actual==item['base']:
       m['ties']+=1;result='FLAT'
      else:
       ok=(item['prob']>=.5)==bool(y)
       m['live_n']+=1;m['live_correct']+=int(ok);result='WIN' if ok else 'LOSS'
       learn(m,item['x'],y);m['live_learned']+=1
      item.update(actual=actual,result=result,checked=time.time())
      m['pending'].remove(item)
     elif time.time()-target>86400:item['result']='NO_DATA';m['pending'].remove(item)
    x=features(data,len(data)-1)
    with L:w=S.get('whale',{}).copy()
    if time.time()-w.get('time',0)<30:x[-4:]=w['features']
    prob=predict(m,x);p=q['price'];base=a[-1][4]
    returns=[data[i+n][4]/data[i][4]-1 for i in range(max(20,len(data)-n-250),len(data)-n)]
    if len(returns)<30:continue
    direction=1 if prob>=.5 else -1;confidence=max(prob,1-prob)
    favorable=[direction*r for r in returns if direction*r>0]
    move=st.median(favorable) if favorable else 0
    adverse=[-direction*r for r in returns if direction*r<0]
    risk=max(.002,st.median(adverse)*.5 if adverse else .002)
    entry=q['ask'] if direction==1 else q['bid']
    valid=entry and entry>0 and q['ask']>=q['bid']>0
    spread=(q['ask']-q['bid'])/p if valid else 1
    rr=(move-.002)/(risk+.002)
    strong=confidence>=.60 and m['n']>=50 and rr>=3 and valid and spread<=.002 and abs(entry-base)/base<=risk
    ready=bool(valid and move>0)
    rows.append({'h':h,'direction':'LONG' if direction==1 else 'SHORT','signal':bool(ready),'strong':bool(strong),'prob':round(confidence*100,1),'forecast':base*(1+direction*move),'entry':entry if ready else None,'sl':entry*(1-direction*risk) if ready else None,'tp':entry*(1+direction*move) if ready else None,'rr':round(rr,2),'n':m['n'],'live_n':m['live_n'],'accuracy':round(100*m['live_correct']/m['live_n'],1) if m['live_n'] else None})
    item={'h':h,'created':time.time(),'target':stamp+60+h*60,'base':base,'prob':prob,'x':x,'result':'PENDING','direction':'LONG' if direction==1 else 'SHORT','forecast':base*(1+direction*move),'entry':entry if ready else None,'sl':entry*(1-direction*risk) if ready else None,'tp':entry*(1+direction*move) if ready else None,'whale':w if time.time()-w.get('time',0)<30 else None}
    m['pending'].append(item);J.append(item)
   with L:
    S['journal']=[{k:v for k,v in j.items() if k!='x'} for j in J[-2000:]]
    S['stats']=[{'h':h,'win':m['live_correct'],'loss':m['live_n']-m['live_correct'],'flat':m['ties'],'pending':len(m['pending']),'learned':m['live_learned']} for h,m in models.items()]
    S.update(rows=rows,updated=time.time(),history=len(a),status='Анализ FIGHT/USDT',error='',updates=S['updates']+1)
   J[:]=J[-3000:]
   last=stamp
   print('FIGHT UPDATE',q['price'],[(r['h'],r['n'],r['live_n']) for r in rows],flush=True)
  except Exception as e:
   with L:S.update(status='Ожидание данных',error=str(e)[:180])
  time.sleep(4)
HTML="""<!doctype html><html lang="ru"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>FIGHT AI PREDICTOR</title><style>body{background:#101827;color:#eee;font:16px system-ui;max-width:650px;margin:auto;padding:14px}article,section{background:#202d40;padding:14px;border-radius:12px;margin:10px 0}h2{margin:8px 0}small{color:#bac6d5}.long{color:#62df99}.short{color:#ff8888}b{font-size:19px}</style><h2>FIGHT AI PREDICTOR</h2><section id="top">Загрузка</section><section id="whale">Крупные сделки: ожидание данных</section><div id="rows"></div><section><h3>Статистика прогнозов</h3><div id="stats"></div></section><details><summary>Журнал прогнозов</summary><div id="journal"></div></details><small>Модель онлайн-логистической регрессии. Оценка направления не калибрована. Цель цены — медиана исторических движений, не гарантия. Слабые прогнозы отображаются даже при RR ниже 3 после условных расходов 0,2%; это не подтверждённые входы. Обучение на закрытых свечах, статистика прогнозов отдельно. Память сбрасывается при перезапуске. Только аналитика.</small><script>
const f=x=>x==null?'—':Number(x).toLocaleString('ru-RU',{maximumSignificantDigits:10});async function load(){try{let d=await(await fetch('/api')).json(),age=Math.round(Date.now()/1000-d.quote_time),fresh=age<=12&&Date.now()/1000-d.updated<90;document.getElementById('top').textContent='FIGHT/USDT · MEXC Futures | Цена '+f(d.price)+' | Котировка '+(d.quote_time?age+'с':'—')+' | Обновлений '+d.updates+' | '+d.status+' '+d.error;let w=d.whale;document.getElementById('whale').textContent=w&&Date.now()/1000-w.time<30?'Крупные сделки (выборка до 60 сек): покупки '+f(w.buy)+' USDT | продажи '+f(w.sell)+' USDT | порог '+f(w.threshold)+' | стакан '+f(w.book*100)+'% | изменение OI за последний опрос '+f(w.oi_change*100)+'%':'Крупные сделки: нет свежих данных '+(d.whale_error||'');let stats=document.getElementById('stats');stats.replaceChildren();for(let s of d.stats||[]){let e=document.createElement('p');e.textContent=s.h+' мин: верно '+s.win+' | ошибочно '+s.loss+' | без изменения '+s.flat+' | ожидание '+s.pending+' | обучение '+s.learned+' | точность '+(s.win+s.loss?f(100*s.win/(s.win+s.loss))+'%':'—');stats.append(e)}let journal=document.getElementById('journal');journal.replaceChildren();for(let j of (d.journal||[]).slice(-100).reverse()){let e=document.createElement('article');e.textContent=new Date(j.created*1000).toLocaleString()+' | '+j.h+' мин | '+j.direction+' | '+({WIN:'Верно',LOSS:'Ошибка',FLAT:'Без изменения',PENDING:'Ожидание',NO_DATA:'Нет данных'})[j.result]+' | Начало '+f(j.base)+' | Прогноз '+f(j.forecast)+' | Факт '+f(j.actual);journal.append(e)}let box=document.getElementById('rows');box.replaceChildren();for(let r of d.rows){let a=document.createElement('article'),b=document.createElement('b');b.className=r.direction==='LONG'?'long':'short';b.textContent=({1:'1 минута',3:'3 минуты',5:'5 минут',60:'1 час',300:'5 часов'})[r.h]+' · '+(fresh?r.direction:'ДАННЫЕ УСТАРЕЛИ');a.append(b);for(let [k,v] of [['Качество сигнала',r.strong?'Сильный':'Слабый / повышенный риск'],['Уклон',r.direction],['Оценка модели',f(r.prob)+'%'],['Прогноз цены',f(r.forecast)],['Вход',fresh?f(r.entry):'—'],['Take Profit',fresh?f(r.tp):'—'],['Stop Loss',fresh?f(r.sl):'—'],['RR после расходов',f(r.rr)],['Обучающих примеров',r.n],['Проверенных прогнозов',r.live_n],['Точность направления',r.accuracy==null?'Нет данных':f(r.accuracy)+'%']]){let p=document.createElement('div');p.textContent=k+': '+v;a.append(p)}box.append(a)}}catch(e){document.getElementById('top').textContent='Ошибка связи'}}load();setInterval(load,3000)
</script></html>"""
class Handler(BaseHTTPRequestHandler):
 def do_HEAD(self):self.reply(False)
 def do_GET(self):self.reply(True)
 def reply(self,body):
  p=urlsplit(self.path).path
  if p=='/':d=HTML.encode();m='text/html; charset=utf-8'
  elif p=='/api':
   with L:d=json.dumps(S,allow_nan=False).encode()
   m='application/json'
  elif p=='/health':d=b'ok';m='text/plain'
  else:self.send_error(404);return
  self.send_response(200);self.send_header('Content-Type',m);self.send_header('Content-Length',str(len(d)));self.send_header('Cache-Control','no-store');self.end_headers()
  if body:self.wfile.write(d)
if __name__=='__main__':
 threading.Thread(target=quote,daemon=True).start()
 threading.Thread(target=whales,daemon=True).start()
 threading.Thread(target=worker,daemon=True).start()
 ThreadingHTTPServer(('0.0.0.0',int(os.environ.get('PORT','10000'))),Handler).serve_forever()
