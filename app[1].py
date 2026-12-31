import os, json, math, random, time, uuid, threading
from datetime import datetime, timezone, date, timedelta
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import urlencode
from werkzeug.exceptions import HTTPException
from urllib.request import Request, urlopen
from urllib.error import URLError, HTTPError
from flask import Flask, request, jsonify, send_from_directory
from sqlalchemy import create_engine, text
from sqlalchemy.exc import SQLAlchemyError

BASE = os.path.dirname(os.path.abspath(__file__))
app = Flask(__name__, static_folder=os.path.join(BASE, 'static'))
app.config['MAX_CONTENT_LENGTH'] = 256 * 1024
ESPN = 'https://site.api.espn.com/apis/site/v2/sports/soccer'
LEAGUES = {
'eng.1':'Англия · Премьер-лига','eng.2':'Англия · Чемпионшип','eng.3':'Англия · League One','eng.4':'Англия · League Two',
'esp.1':'Испания · Ла Лига','esp.2':'Испания · Сегунда','ger.1':'Германия · Бундеслига','ger.2':'Германия · 2. Бундеслига',
'ita.1':'Италия · Серия A','ita.2':'Италия · Серия B','fra.1':'Франция · Лига 1','fra.2':'Франция · Лига 2',
'ned.1':'Нидерланды · Эредивизи','por.1':'Португалия · Примейра','usa.1':'США · MLS','mex.1':'Мексика · Liga MX',
'bra.1':'Бразилия · Серия A','arg.1':'Аргентина · Примера','uefa.champions':'UEFA · Лига чемпионов',
'uefa.europa':'UEFA · Лига Европы','uefa.europa.conf':'UEFA · Лига конференций','fifa.world':'FIFA · Чемпионат мира',
'sau.1':'Саудовская Аравия · Pro League','tur.1':'Турция · Süper Lig','sco.1':'Шотландия · Premiership','bel.1':'Бельгия · Pro League',
'jpn.1':'Япония · J1 League','aus.1':'Австралия · A-League'}
VERSION = '0.6'
HISTORY_LIMIT = 30
CACHE_LIMIT = 1500
CACHE_BYTES = 48 * 1024 * 1024
_cache_bytes = 0
RETENTION_DAYS = 730
_cache = OrderedDict()
_cache_lock = threading.Lock()

def database_url():
    u = os.getenv('DATABASE_URL', '').strip()
    if u.startswith('postgres://'): u = 'postgresql+psycopg://' + u[len('postgres://'):]
    elif u.startswith('postgresql://'): u = 'postgresql+psycopg://' + u[len('postgresql://'):]
    return u or 'sqlite:///' + os.path.join(BASE, 'fi_analytics.db')

DB_URL = database_url()
engine = create_engine(DB_URL, pool_pre_ping=True, pool_recycle=300,
    connect_args={'check_same_thread': False, 'timeout': 20} if DB_URL.startswith('sqlite') else {})

def init_db():
    with engine.begin() as conn:
        conn.execute(text("""CREATE TABLE IF NOT EXISTS forecasts6(
          league VARCHAR(40),eid VARCHAR(80),kick VARCHAR(50),created VARCHAR(50),payload TEXT,
          hg INTEGER,ag INTEGER,PRIMARY KEY(league,eid))"""))
        conn.execute(text('''CREATE TABLE IF NOT EXISTS predictions (
          id VARCHAR(64) PRIMARY KEY, league VARCHAR(40) NOT NULL, event_id VARCHAR(80) NOT NULL,
          kickoff VARCHAR(50), home VARCHAR(200), away VARCHAR(200), probs TEXT NOT NULL,
          model_details TEXT, created_at VARCHAR(50), actual VARCHAR(20), actual_home INTEGER,
          actual_away INTEGER, validated_at VARCHAR(50))'''))
        conn.execute(text('CREATE INDEX IF NOT EXISTS ix_predictions_created ON predictions(created_at)'))
        conn.execute(text('CREATE INDEX IF NOT EXISTS ix_predictions_pending ON predictions(validated_at)'))

        # Durable normalized match cache; no credentials or raw API responses stored.
        conn.execute(text("""CREATE TABLE IF NOT EXISTS match_cache (
          league VARCHAR(40) NOT NULL, event_id VARCHAR(80) NOT NULL,
          kickoff VARCHAR(40) NOT NULL, home_id VARCHAR(80) NOT NULL, away_id VARCHAR(80) NOT NULL,
          home VARCHAR(200) NOT NULL, away VARCHAR(200) NOT NULL, hg INTEGER NOT NULL, ag INTEGER NOT NULL,
          PRIMARY KEY (league,event_id))"""))
        conn.execute(text("CREATE INDEX IF NOT EXISTS ix_match_home ON match_cache(league,home_id,kickoff)"))
        conn.execute(text("CREATE INDEX IF NOT EXISTS ix_match_away ON match_cache(league,away_id,kickoff)"))
        conn.execute(text("""CREATE TABLE IF NOT EXISTS team_cache_refresh (
          league VARCHAR(40) NOT NULL, team_id VARCHAR(80) NOT NULL, fetched_at DOUBLE PRECISION NOT NULL,
          PRIMARY KEY(league,team_id))"""))
        conn.execute(text("DELETE FROM match_cache WHERE kickoff < :cutoff"),
                     {'cutoff':(datetime.now(timezone.utc)-timedelta(days=RETENTION_DAYS)).isoformat()})
        conn.execute(text("DELETE FROM team_cache_refresh WHERE fetched_at < :cutoff"),
                     {'cutoff':time.time()-RETENTION_DAYS*86400})


init_db()

def fetch_json(url, ttl=120):
    global _cache_bytes
    now = time.time()
    with _cache_lock:
        cached = _cache.get(url)
        if cached and now-cached[0] < ttl:
            _cache.move_to_end(url)
            return cached[1]
    req = Request(url, headers={'User-Agent':'FI-Analytics/0.5','Accept':'application/json'})
    with urlopen(req, timeout=8) as response:
        raw=response.read(6*1024*1024+1)
    if len(raw)>6*1024*1024: raise ValueError('Ответ источника слишком большой')
    payload = json.loads(raw.decode('utf-8'))
    if not isinstance(payload, dict): raise ValueError('Источник вернул неожиданный формат данных')
    with _cache_lock:
        old=_cache.pop(url,None)
        if old: _cache_bytes-=old[2]
        # Approximate parsed JSON cardinality with a conservative multiplier.
        size=len(raw)*4
        _cache[url] = (now, payload, size)
        _cache_bytes+=size
        while len(_cache)>CACHE_LIMIT or _cache_bytes>CACHE_BYTES:
            _,removed=_cache.popitem(last=False)
            _cache_bytes-=removed[2]
    return payload

def api_url(league, path): return f'{ESPN}/{league}/{path}'

def as_datetime(value):
    if not isinstance(value,str) or not value: return None
    try:
        dt=datetime.fromisoformat(value.replace('Z','+00:00'))
        return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)
    except ValueError: return None

def event_teams(event):
    comp = (event.get('competitions') or [{}])[0]
    teams = comp.get('competitors') or []
    home = next((x for x in teams if x.get('homeAway') == 'home'), teams[0] if teams else {})
    away = next((x for x in teams if x.get('homeAway') == 'away'), teams[1] if len(teams) > 1 else {})
    return home or {}, away or {}

def score_value(value):
    # ESPN schedule often represents a score as an object, unlike scoreboard.
    if isinstance(value,dict):
        value=next((value[k] for k in ('value','displayValue','score') if value.get(k) is not None),None)
    try:
        if isinstance(value,bool): return None
        n=float(value)
        return int(n) if math.isfinite(n) and n>=0 and n.is_integer() else None
    except (TypeError,ValueError,OverflowError): return None

def parse_match(event, team_id=None):
    comp=(event.get('competitions') or [{}])[0]
    h,a=event_teams(event)
    statuses=[(x.get('status') or {}).get('type') or {} for x in (comp,event)]
    status=next((st for st in statuses if st.get('state') or st.get('completed') is not None),{})
    # Only final played matches; exclude postponed / cancelled / live matches.
    status_name=str(status.get('name','')).upper()
    if any(word in status_name for word in ('POSTPON','CANCEL','ABANDON','SUSPEND','FORFEIT')): return None
    if status.get('state') in ('pre','in') or not (status.get('completed',False) or status.get('state') in ('post','final')): return None
    hg,ag=score_value(h.get('score')),score_value(a.get('score'))
    ht,at=h.get('team') or {},a.get('team') or {}
    hid,aid=str(ht.get('id') or h.get('id') or ''),str(at.get('id') or a.get('id') or '')
    kickoff=as_datetime(event.get('date') or comp.get('date'))
    eid=str(event.get('id') or comp.get('id') or '')
    if None in (hg,ag,kickoff) or not (hid and aid and eid) or hid==aid: return None
    if team_id is not None and str(team_id) not in (hid,aid): return None
    return {'id':eid,'date':kickoff.isoformat(),'home_id':hid,'away_id':aid,
      'home':str(ht.get('displayName') or ht.get('name') or 'Хозяева')[:200],
      'away':str(at.get('displayName') or at.get('name') or 'Гости')[:200],'hg':hg,'ag':ag}

def persist_matches(league, matches):
    now=datetime.now(timezone.utc)
    floor=now-timedelta(days=RETENTION_DAYS)
    matches={m['id']:m for m in matches if m and floor <= as_datetime(m['date']) <= now}
    if not matches: return
    rows=[dict(m,league=league) for m in matches.values()]
    try:
        with engine.begin() as conn:
            conn.execute(text("""INSERT INTO match_cache(league,event_id,kickoff,home_id,away_id,home,away,hg,ag)
              VALUES(:league,:id,:date,:home_id,:away_id,:home,:away,:hg,:ag)
              ON CONFLICT(league,event_id) DO UPDATE SET kickoff=excluded.kickoff,
              home_id=excluded.home_id,away_id=excluded.away_id,home=excluded.home,away=excluded.away,
              hg=excluded.hg,ag=excluded.ag"""),rows)
    except SQLAlchemyError:
        app.logger.exception('Match-cache write failed')

def cached_matches(league, team_id, cutoff, limit=HISTORY_LIMIT):
    try:
        with engine.connect() as conn:
            rows=conn.execute(text("""SELECT event_id AS id,kickoff AS date,home_id,away_id,home,away,hg,ag
               FROM match_cache WHERE league=:league AND (home_id=:team OR away_id=:team)
               AND kickoff < :cutoff AND kickoff >= :floor ORDER BY kickoff DESC LIMIT :lim"""),
                {'league':league,'team':str(team_id),'cutoff':cutoff.isoformat(),
                 'floor':(datetime.now(timezone.utc)-timedelta(days=RETENTION_DAYS)).isoformat(),'lim':limit}).mappings().all()
        return [dict(row) for row in rows]
    except SQLAlchemyError:
        app.logger.exception('Match-cache read failed')
        return []

def events_from(data):
    return data.get('events') or (data.get('team') or {}).get('events') or []

def day_scoreboards(league,days,ttl=90):
    """Fetch individual dates; ESPN does not accept all date range formats."""
    def get_day(day):
        try:
            return events_from(fetch_json(api_url(league,'scoreboard')+'?dates='+day.strftime('%Y%m%d'),ttl=ttl))
        except (URLError,TimeoutError,ValueError,OSError): return None
    with ThreadPoolExecutor(max_workers=min(6,len(days))) as pool:
        batches=list(pool.map(get_day,days))
    successes=[b for b in batches if b is not None]
    if not successes: raise URLError('ESPN не вернул расписание ни за один день')
    return list({str(e.get('id')):e for b in successes for e in b if e.get('id')}.values()),len(successes)<len(days)

def aggregate(matches):
    if not matches: return {'n':0,'gf_avg':None,'ga_avg':None,'points_avg':None,'wins':0,'draws':0,'losses':0}
    n=len(matches); gf=sum(x['gf'] for x in matches); ga=sum(x['ga'] for x in matches)
    wins=sum(x['result']=='W' for x in matches); draws=sum(x['result']=='D' for x in matches); losses=n-wins-draws
    return {'n':n,'gf_avg':round(gf/n,2),'ga_avg':round(ga/n,2),'points_avg':round((3*wins+draws)/n,2),'wins':wins,'draws':draws,'losses':losses}

def team_form(matches, team_id, limit=20):
    recent = matches[:limit]; played=[]; home=[]; away=[]
    for m in recent:
        is_home=m['home_id']==str(team_id)
        gf,ga=(m['hg'],m['ag']) if is_home else (m['ag'],m['hg'])
        result='W' if gf>ga else 'D' if gf==ga else 'L'
        row={'date':m['date'],'opponent':m['away'] if is_home else m['home'],'venue':'Дома' if is_home else 'В гостях','gf':gf,'ga':ga,'result':result,'points':3 if result=='W' else 1 if result=='D' else 0}
        played.append(row); (home if is_home else away).append(row)
    stats=aggregate(played); stats.update({'matches':played,'home':aggregate(home),'away':aggregate(away),'last5':played[:5],'form':' '.join(x['result'] for x in played[:5]) if played else '—'})
    return stats

def poisson_p(lam, k): return math.exp(-lam) * lam**k / math.factorial(k)
def poisson_matrix(lh, la, max_goals=10):
    matrix=[[poisson_p(lh,i)*poisson_p(la,j) for j in range(max_goals+1)] for i in range(max_goals+1)]
    total=sum(map(sum,matrix))
    return [[p/total for p in row] for row in matrix]
def probabilities_from_matrix(matrix):
    home=draw=away=over=btts=0.0; scores=[]
    for i,row in enumerate(matrix):
        for j,p in enumerate(row):
            if i>j: home+=p
            elif i==j: draw+=p
            else: away+=p
            if i+j>=3: over+=p
            if i and j: btts+=p
            scores.append({'score':f'{i}:{j}','p':p})
    scores.sort(key=lambda x:x['p'], reverse=True)
    return {'home':home,'draw':draw,'away':away,'over25':over,'btts':btts,'top_scores':scores[:5]}
def normalize(values):
    values=[max(1e-8,float(x)) for x in values]; total=sum(values)
    return [x/total for x in values]
def softmax(values):
    peak=max(values); return normalize([math.exp(max(-30,min(30,x-peak))) for x in values])

def elo_ratings(matches, home_id, away_id):
    ratings={}; k_factor=24
    for m in sorted(matches, key=lambda x:(x.get('date',''),x.get('id',''))):
        h,a=m['home_id'],m['away_id']
        if not h or not a: continue
        rh,ra=ratings.get(h,1500.0),ratings.get(a,1500.0)
        expected_h=1/(1+10**(-((rh-ra)+55)/400))
        actual_h=1 if m['hg']>m['ag'] else .5 if m['hg']==m['ag'] else 0
        margin=math.log(abs(m['hg']-m['ag'])+1)*1.6 if m['hg']!=m['ag'] else 1.0
        delta=k_factor*margin*(actual_h-expected_h)
        ratings[h]=rh+delta; ratings[a]=ra-delta
    return ratings.get(str(home_id),1500.0), ratings.get(str(away_id),1500.0)

def elo_probabilities(rh, ra, draw_rate):
    expected=1/(1+10**(-((rh-ra)+55)/400))
    draw_rate=max(.18,min(.32,draw_rate))
    home=max(.001,min(1-draw_rate-.001,expected-.5*draw_rate))
    away=1-draw_rate-home
    return normalize([home,draw_rate,away])

def weighted_form_score(form):
    rows=form['matches'][:10]
    if not rows: return .5, 0.0
    weights=[math.exp(-i/5.0) for i in range(len(rows))]
    total=sum(weights)
    points=sum(w*x['points']/3 for w,x in zip(weights,rows))/total
    gd=sum(w*(x['gf']-x['ga']) for w,x in zip(weights,rows))/total
    return points,gd

@app.errorhandler(413)
def too_large(_): return jsonify(error='Запрос слишком большой'),413
@app.errorhandler(Exception)
def unhandled_error(exc):
    if isinstance(exc,HTTPException):
        return jsonify(error=exc.description),exc.code
    app.logger.exception('Unhandled request error')
    return jsonify(error='Внутренняя ошибка сервера. Проверь подключение и повтори попытку.'),500

@app.get('/')
def index(): return send_from_directory(app.static_folder,'index.html')
@app.get('/api/health')
def health():
    with engine.connect() as conn: conn.execute(text('SELECT 1'))
    return jsonify(ok=True,version=VERSION,database='postgres' if engine.dialect.name=='postgresql' else 'sqlite',leagues=len(LEAGUES),source='ESPN public endpoint')
@app.get('/api/leagues')
def leagues(): return jsonify([{'id':k,'name':v} for k,v in LEAGUES.items()])
@app.get('/api/cache')
def cache_status():
    with engine.connect() as conn:
        count=conn.execute(text('SELECT COUNT(*) FROM match_cache')).scalar()
        teams=conn.execute(text('SELECT COUNT(*) FROM team_cache_refresh')).scalar()
    with _cache_lock: memory=len(_cache); memory_bytes=_cache_bytes
    return jsonify(matches=count,teams=teams,memory=memory,memory_limit=CACHE_LIMIT,memory_bytes_estimate=memory_bytes,memory_budget=CACHE_BYTES,history_limit=HISTORY_LIMIT,retention_days=RETENTION_DAYS)

@app.get('/api/scoreboard')
def scoreboard():
    league=request.args.get('league','eng.1'); raw_date=request.args.get('date','')
    if league not in LEAGUES: return jsonify(error='Выбрано неизвестное соревнование'),400
    try:
        parsed=date.fromisoformat(raw_date) if raw_date else date.today()
        offset=int(request.args.get('offset','0'))
        if not -840<=offset<=840 or abs((parsed-date.today()).days)>365: raise ValueError
    except ValueError: return jsonify(error='Неверная дата или часовой пояс'),400
    # ESPN dates may use US time. Fetch neighboring days and filter in browser time.
    start=parsed-timedelta(days=1); end=parsed+timedelta(days=1)
    try:
        rows,partial=day_scoreboards(league,[start,parsed,end],ttl=90)
        persist_matches(league,[m for e in rows if (m:=parse_match(e)) is not None])
        events=[e for e in rows if (dt:=as_datetime(e.get('date') or (e.get('competitions') or [{}])[0].get('date')))
                and (dt+timedelta(minutes=offset)).date()==parsed]
        events.sort(key=lambda x:x.get('date',''))
        return jsonify(league=league,league_name=LEAGUES[league],source='ESPN (неофициальный API)',events=events,partial=partial)
    except (URLError,TimeoutError,ValueError,OSError) as exc:
        app.logger.warning('Scoreboard source failure: %s',exc)
        # Explicit fallback: only cached completed games, never synthetic schedule.
        start_utc=datetime.combine(parsed,datetime.min.time(),tzinfo=timezone.utc)-timedelta(minutes=offset)
        end_utc=start_utc+timedelta(days=1)
        with engine.connect() as conn:
            rows=conn.execute(text("""SELECT * FROM match_cache WHERE league=:league AND kickoff>=:start AND kickoff<:end ORDER BY kickoff"""),
              {'league':league,'start':start_utc.isoformat(),'end':end_utc.isoformat()}).mappings().all()
        events=[{'id':m['event_id'],'date':m['kickoff'],'status':{'type':{'completed':True,'state':'post','description':'Final'}},
          'competitions':[{'competitors':[{'homeAway':'home','score':m['hg'],'team':{'id':m['home_id'],'displayName':m['home']}},
                                        {'homeAway':'away','score':m['ag'],'team':{'id':m['away_id'],'displayName':m['away']}}]}]} for m in rows]
        if events: return jsonify(league=league,events=events,source='Локальный кэш · только завершённые матчи',cached=True)
        return jsonify(error='ESPN временно недоступен. В кэше нет матчей на эту дату.'),502

@app.get('/api/analyze')
def analyze_route():
    league=request.args.get('league','eng.1'); event_id=request.args.get('event',''); raw_date=request.args.get('date','')
    if league not in LEAGUES or not event_id.isdigit(): return jsonify(error='Некорректная лига или ID матча'),400
    try:
        if raw_date:
            parsed=date.fromisoformat(raw_date)
            if abs((parsed-date.today()).days)>365: raise ValueError('Дата матча вне допустимого диапазона')
        else: raw_date=datetime.now(timezone.utc).strftime('%Y-%m-%d')
        event=None
        prefix=api_url(league,'scoreboard')
        with _cache_lock:
            candidates=[entry[1] for url,entry in reversed(_cache.items()) if url.startswith(prefix+'?')]
        for board in candidates:
            event=next((e for e in events_from(board) if str(e.get('id'))==event_id),None)
            if event: break
        if not event:
            try:
                summary=fetch_json(api_url(league,f'summary?event={event_id}'),ttl=90)
                comp=(summary.get('header',{}).get('competitions') or [{}])[0]
                if comp.get('competitors') and comp.get('date'):
                    event={'id':event_id,'date':comp['date'],'competitions':[comp]}
            except (URLError,TimeoutError,ValueError,OSError): pass
        if not event:
            try:
                parsed=date.fromisoformat(raw_date)
                events,_=day_scoreboards(league,[parsed-timedelta(days=1),parsed,parsed+timedelta(days=1)],ttl=90)
                event=next((x for x in events if str(x.get('id'))==event_id),None)
            except (URLError,TimeoutError,ValueError,OSError): pass
        if not event:
            with engine.connect() as conn:
                m=conn.execute(text("SELECT * FROM match_cache WHERE league=:league AND event_id=:event"),
                      {'league':league,'event':event_id}).mappings().first()
            if m:
                event={'id':event_id,'date':m['kickoff'],'competitions':[{'competitors':[
                    {'homeAway':'home','team':{'id':m['home_id'],'displayName':m['home']}},
                    {'homeAway':'away','team':{'id':m['away_id'],'displayName':m['away']}}]}]}
        if not event: raise ValueError('Не удалось найти матч в источнике.')
        return jsonify(report(league,event))
    except ValueError as exc: return jsonify(error=str(exc)),400
    except (URLError,HTTPError,TimeoutError,SQLAlchemyError) as exc:
        app.logger.warning('Analysis dependency failure: %s',exc)
        return jsonify(error='Источник истории команд временно недоступен. Попробуй позже.'),502
    except Exception:
        app.logger.exception('Analysis failed')
        return jsonify(error='Не удалось выполнить анализ. Повтори попытку или проверь журналы сервера.'),502

from model import calculate,features
from concurrent.futures import as_completed
from functools import lru_cache
def now(): return datetime.now(timezone.utc)
def safe(url,ttl=900):
    try: return fetch_json(url,ttl)
    except (OSError,ValueError): return {}
locks={l:threading.Lock() for l in LEAGUES}
synced={}
def league_data(l):
    with locks[l]:
        if l in synced and time.time()-synced[l][0]<3600: return synced[l][1]
        data=safe(api_url(l,'teams?limit=100'),21600)
        if not data.get('sports'): return None
        league=data['sports'][0]['leagues'][0]
        clubs={str(x['team']['id']):x['team']['displayName'] for x in league.get('teams',[])}
        if len(clubs)<4: return None
        year=int((league.get('season') or {}).get('year') or now().year)
        def collect(t):
            games={}
            for suffix in ('','?season='+str(year-1)):
                d=safe(api_url(l,'teams/'+t+'/schedule'+suffix),3600)
                for e in events_from(d):
                    m=parse_match(e,t)
                    if m: games[m['id']]=m
            return t,games
        games={}; covered=set()
        with ThreadPoolExecutor(6) as pool:
            for tid,rows in pool.map(collect,clubs):
                if rows: covered.add(tid)
                games.update(rows)
        persist_matches(l,games.values())
        info=(clubs,len(covered))
        if len(covered)==len(clubs): synced[l]=(time.time(),info)
        return info

def history_rows(l,at):
    with engine.connect() as c:
        return [dict(x) for x in c.execute(text("""SELECT event_id AS id,kickoff AS date,home_id,away_id,home,away,hg,ag
          FROM match_cache WHERE league=:l AND kickoff<:at AND kickoff>=:start ORDER BY kickoff,event_id"""),
          dict(l=l,at=at.isoformat(),start=(at-timedelta(days=365)).isoformat())).mappings()]

def context(l,eid,ids,at,teams,rows):
    summary=safe(api_url(l,'summary?event='+eid),300)
    def lineup(t,source=summary):
        roster=next((x for x in source.get('rosters') or [] if str(x.get('team',{}).get('id'))==t),{})
        return [x.get('athlete',{}).get('displayName') for x in roster.get('roster',[]) if x.get('starter') and x.get('athlete',{}).get('displayName')]
    def unavailable(t):
        group=next((x for x in summary.get('injuries') or [] if str(x.get('team',{}).get('id'))==t),None)
        if not group: return None
        return [x.get('athlete',{}).get('displayName','—') for x in group.get('injuries',[]) if str(x.get('status')).lower() in ('out','inactive','suspended')]
    def recent(pair):
        t,comp=pair
        return [as_datetime(m['date']) for e in events_from(safe(api_url(comp,'teams/'+t+'/schedule'),3600))
                if (m:=parse_match(e,t)) and as_datetime(m['date'])<at]
    cups=[k for k in LEAGUES if k.startswith('uefa.') and k!=l] if l.split('.')[0] in 'eng esp ita fra ger ned por sco tur bel uefa'.split() else []
    with ThreadPoolExecutor(4) as pool:
        jobs={t:[pool.submit(recent,(t,k)) for k in cups] for t in ids}
    out=[]
    for t,team in zip(ids,teams):
        extra=[dt for job in jobs[t] for dt in job.result()]
        dates=extra+[as_datetime(x['date']) for x in team['form']['matches']]
        xi=lineup(t)
        rotation=None
        if len(xi)==11:
            last=next((x for x in reversed(rows) if t in (x['home_id'],x['away_id'])),None)
            if last:
                old=lineup(t,safe(api_url(l,'summary?event='+last['id']),86400))
                if len(old)==11: rotation=len(set(xi)-set(old))
        out.append(dict(rotation=rotation,rest=(at-max(dates)).days if dates else None,euro=any((at-dt).days<5 for dt in extra),lineup=xi,out=unavailable(t)))
    return out

def report(l,e):
    kickoff=as_datetime(e['date'])
    at=min(kickoff,now())
    ids=[str((v.get('team') or {}).get('id') or v.get('id') or '') for v in event_teams(e)]
    if not all(t.isdigit() for t in ids): raise ValueError('Нет идентификаторов команд')
    info=league_data(l)
    rows=history_rows(l,at)
    teams=[dict(id=t,name=(v.get('team') or {}).get('displayName','—'),form=team_form([m for m in reversed(rows) if t in (m['home_id'],m['away_id'])],t,30)) for t,v in zip(ids,event_teams(e))]
    eid=str(e['id'])
    r=dict(league=l,event_id=eid,kickoff=kickoff.isoformat(),home=teams[0]['name'],away=teams[1]['name'],teams=dict(zip(('home','away'),teams)),
        as_of=at.isoformat(),n=len(rows),coverage=[info[1],len(info[0])] if info else None,
        h2h=[m for m in reversed(rows) if {m['home_id'],m['away_id']}==set(ids)][:6],table=[])
    if kickoff<=now(): r['reason']='Матч начался. Доступна история до стартового свистка.'
    elif not info or info[1]!=len(info[0]) or not set(ids)<=set(info[0]): r['reason']='История лиги загружена частично. Расчёт отложен.'
    elif min(t['form']['n'] for t in teams)<5: r['reason']='У одной из команд меньше пяти завершённых встреч.'
    standings=safe('https://site.api.espn.com/apis/v2/sports/soccer/'+l+'/standings',1800)
    for block in standings.get('children') or [standings]:
        for x in (block.get('standings') or {}).get('entries',[]):
            stats={v.get('name'):v.get('displayValue',v.get('value')) for v in x.get('stats',[])}
            r['table'].append([block.get('name',''),stats.get('rank'),x.get('team',{}).get('displayName'),stats.get('gamesPlayed'),stats.get('points')])
    if r.get('reason'): return r
    ctx=context(l,eid,ids,kickoff,teams,rows)
    missing=[None if c['out'] is None else len(c['out']) for c in ctx]
    r.update(calculate(rows,*ids,at.isoformat(),[c['rest'] for c in ctx],[c['euro'] for c in ctx],missing,[c["rotation"] for c in ctx]))
    r['ctx']=ctx
    for t,val in zip(teams,r['elo']): t['elo']=round(val)
    r['risk']='Нет подтверждения обоих составов' if any(len(c['lineup'])!=11 for c in ctx) else 'Влияние замен и индивидуальная сила игроков не оценены'
    return r

@app.get('/api/history')
def history():
    with engine.connect() as c:
        data=c.execute(text('SELECT * FROM forecasts6 ORDER BY kick DESC')).mappings().all()
    stats={}; items=[]
    for x in data:
        p=json.loads(x['payload'])
        if len(items)<250: items.append(dict(p,hg=x['hg'],ag=x['ag'],created=x['created']))
        if x['hg'] is None: continue
        for label,actual in features(x['hg'],x['ag']).items():
            probs=p['out'] if label=='Исход' else [1-p['extra'][label],p['extra'][label]]
            rec=stats.setdefault((x['league'],label),[0,0,0.])
            rec[0]+=1
            rec[1]+=int(probs.index(max(probs))==actual)
            rec[2]+=sum((v-(i==actual))**2 for i,v in enumerate(probs))
    return jsonify(items=items,stats=[[l,k,n,h/n,b/n] for (l,k),(n,h,b) in sorted(stats.items())])

@app.get('/api/metrics')
def metrics():
    with engine.connect() as c: return jsonify(n=c.execute(text('SELECT COUNT(*) FROM forecasts6 WHERE hg IS NOT NULL')).scalar())

def record(l,e):
    kick=as_datetime(e.get('date'))
    if not kick or not now()<kick<=now()+timedelta(hours=24): return
    eid=str(e['id'])
    st=((e.get('status') or {}).get('type') or {})
    if st.get('state')!='pre' or st.get('name') in ('STATUS_POSTPONED','STATUS_CANCELED'): return
    with engine.connect() as c:
        if c.execute(text('SELECT 1 FROM forecasts6 WHERE league=:l AND eid=:e'),dict(l=l,e=eid)).first(): return
    r=report(l,e)
    if 'out' not in r or now()>=kick: return
    payload={k:r[k] for k in ['league','event_id','kickoff','home','away','out','extra','models','n','ctx','base','elo','goals','coverage']}
    with engine.begin() as c:
        if now()>=kick: return
        c.execute(text("""INSERT INTO forecasts6(league,eid,kick,created,payload)
          VALUES(:l,:e,:k,:t,:p) ON CONFLICT(league,eid) DO NOTHING"""),dict(l=l,e=eid,k=kick.isoformat(),t=now().isoformat(),p=json.dumps(payload)))

def verify():
    with engine.connect() as c:
        pending=c.execute(text('SELECT league,eid,kick FROM forecasts6 WHERE hg IS NULL AND kick<:t ORDER BY kick DESC'),dict(t=now().isoformat())).all()
    for l,eid,kick in pending:
        try:
            d=safe(api_url(l,'summary?event='+eid),300)
            comp=d['header']['competitions'][0]
            if str(comp['id'])!=eid or as_datetime(comp['date'])!=as_datetime(kick): continue
            m=parse_match(dict(id=eid,date=kick,competitions=[comp]))
            if m:
                with engine.begin() as c:
                    c.execute(text('UPDATE forecasts6 SET hg=:h,ag=:a WHERE league=:l AND eid=:e AND hg IS NULL'),dict(h=m['hg'],a=m['ag'],l=l,e=eid))
        except (KeyError,TypeError,IndexError): continue

def cycle():
    verify()
    today=now().date()
    for l in LEAGUES:
        try:
            games,_=day_scoreboards(l,[today+timedelta(days=i) for i in (-1,0,1)],300)
            for e in games:
                try: record(l,e)
                except Exception: app.logger.exception('Skip fixture %s',e.get('id'))
        except Exception: app.logger.warning('Skip competition %s',l)
def loop():
    while True:
        try: cycle()
        except Exception: app.logger.exception('Sync failed')
        time.sleep(1800)
if __name__=='__main__':
    import sys
    if '--sync' in sys.argv: cycle()
    else: app.run(host='0.0.0.0',port=int(os.getenv('PORT','8000')))
elif os.getenv('FI_AUTO','1')=='1' and 'gunicorn' in __import__('sys').modules:
    threading.Thread(target=loop,daemon=True).start()
