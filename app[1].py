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
VERSION = '0.5'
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

def refresh_team(league,team_id,cutoff):
    # ESPN schedule is the fast path; explicitly request adjacent season if sparse.
    existing=cached_matches(league,team_id,cutoff)
    try:
        with engine.connect() as conn:
            last=conn.execute(text("SELECT fetched_at FROM team_cache_refresh WHERE league=:league AND team_id=:team"),
                {'league':league,'team':team_id}).scalar()
        if last and time.time()-last<3600 and len(existing)>=HISTORY_LIMIT and cutoff>datetime.now(timezone.utc)-timedelta(days=2):
            return existing
    except SQLAlchemyError: pass
    root=api_url(league,f'teams/{team_id}/schedule')
    collected={m['id']:m for m in existing}
    for url in (root,root+'?season='+str(cutoff.year-1),root+'?season='+str(cutoff.year)):
        try:
            data=fetch_json(url,ttl=3600)
            rows=[m for e in events_from(data) if (m:=parse_match(e,team_id)) is not None]
            persist_matches(league,rows)
            collected.update({m['id']:m for m in rows if as_datetime(m['date'])<cutoff})
            if len(collected)>=HISTORY_LIMIT: break
        except (URLError,TimeoutError,ValueError,OSError):
            app.logger.warning('Team schedule unavailable for %s/%s',league,team_id)
    try:
        with engine.begin() as conn:
            conn.execute(text("""INSERT INTO team_cache_refresh(league,team_id,fetched_at) VALUES(:league,:team,:now)
              ON CONFLICT(league,team_id) DO UPDATE SET fetched_at=excluded.fetched_at"""),
              {'league':league,'team':team_id,'now':time.time()})
    except SQLAlchemyError: pass
    return sorted(collected.values(),key=lambda m:m['date'],reverse=True)[:HISTORY_LIMIT]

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

def team_histories(league,ids,cutoff):
    # Parallel team schedule requests; shared scoreboard fallback covers both teams.
    with ThreadPoolExecutor(max_workers=min(2,len(ids))) as pool:
        initial=list(pool.map(lambda tid:refresh_team(league,tid,cutoff),ids))
    collected=[{m['id']:m for m in rows} for rows in initial]
    # Range fallback handles incomplete schedules or different ESPN formats.
    end=cutoff.date()
    for _ in range(6):
        if all(len(c)>=HISTORY_LIMIT for c in collected): break
        start=end-timedelta(days=29)
        url=api_url(league,'scoreboard')+'?'+urlencode({'dates':start.strftime('%Y%m%d')+'-'+end.strftime('%Y%m%d'),'limit':1000})
        try:
            data=fetch_json(url,ttl=3600)
            rows=[m for e in events_from(data) if (m:=parse_match(e)) is not None]
            persist_matches(league,rows)
            for tid,group in zip(ids,collected):
                group.update({m['id']:m for m in rows if tid in (m['home_id'],m['away_id']) and as_datetime(m['date'])<cutoff})
        except HTTPError as exc:
            # Some ESPN competitions reject range queries: fall back to recent daily boards.
            if exc.code in (400,404,422):
                try:
                    events,_=day_scoreboards(league,[end-timedelta(days=i) for i in range(21)],ttl=3600)
                    rows=[m for e in events if (m:=parse_match(e)) is not None]
                    persist_matches(league,rows)
                    for tid,group in zip(ids,collected):
                        group.update({m['id']:m for m in rows if tid in (m['home_id'],m['away_id']) and as_datetime(m['date'])<cutoff})
                except (URLError,TimeoutError,ValueError,OSError): pass
            break
        except (URLError,TimeoutError,ValueError,OSError):
            app.logger.warning('Scoreboard history unavailable for %s',league)
            break
        end=start-timedelta(days=1)
    for tid,group in zip(ids,collected):
        group.update({m['id']:m for m in cached_matches(league,tid,cutoff)})
    return [sorted(g.values(),key=lambda m:m['date'],reverse=True)[:HISTORY_LIMIT] for g in collected]

def team_schedule(league,team_id):
    return team_histories(league,[str(team_id)],datetime.now(timezone.utc))[0]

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

def monte_carlo(lh, la, n=20000, seed=731):
    rng=random.Random(seed)
    def sample(lam):
        limit=math.exp(-lam); k=0; p=1.0
        while p>limit: k+=1; p*=rng.random()
        return k-1
    h=d=a=over=btts=0; counts={}
    for _ in range(n):
        x,y=sample(lh),sample(la); counts[(x,y)]=counts.get((x,y),0)+1
        if x>y: h+=1
        elif x==y: d+=1
        else: a+=1
        over+=x+y>=3; btts+=x>0 and y>0
    top=sorted(counts.items(),key=lambda z:z[1],reverse=True)[:5]
    return {'home':h/n,'draw':d/n,'away':a/n,'over25':over/n,'btts':btts/n,'top_scores':[{'score':f'{x}:{y}','p':c/n} for (x,y),c in top]}

def analyze_match(league, event, history_limit=HISTORY_LIMIT):
    h,a=event_teams(event); ht=h.get('team') or {}; at=a.get('team') or {}
    hid,aid=str(ht.get('id') or h.get('id') or ''),str(at.get('id') or a.get('id') or '')
    if not hid or not aid: raise ValueError('В данных матча отсутствуют ID команд')
    kickoff=as_datetime(event.get('date') or (event.get('competitions') or [{}])[0].get('date'))
    if kickoff is None: raise ValueError('Время начала матча неизвестно.')
    now=datetime.now(timezone.utc)
    cutoff=min(kickoff,now)
    hm,am=team_histories(league,[hid,aid],cutoff)
    hf,af=team_form(hm,hid,history_limit),team_form(am,aid,history_limit)
    common={'version':VERSION,'league':league,'event_id':str(event.get('id')),'kickoff':kickoff.isoformat(),
      'home':ht.get('displayName') or ht.get('name') or 'Хозяева','away':at.get('displayName') or at.get('name') or 'Гости',
      'teams':{'home':{'id':hid,'name':ht.get('displayName') or ht.get('name') or 'Хозяева','form':hf},
               'away':{'id':aid,'name':at.get('displayName') or at.get('name') or 'Гости','form':af}},
      'history_limit':history_limit,'as_of':cutoff.isoformat()}
    sample_n=min(hf['n'],af['n'])
    if sample_n<5 or kickoff<=now:
        reason=('Матч уже начался или завершился. Показана история до его начала.' if kickoff<=now else
                f'Недостаточно данных для расчёта: {hf["n"]} / {af["n"]} матчей, требуется минимум 5 у каждой команды.')
        return dict(common, status='limited',ensemble=None,models=None,expected_goals=None,
            quality={'score':None,'level':'Недостаточно данных' if sample_n<5 else 'Исторические данные',
                     'home_matches':hf['n'],'away_matches':af['n'],'note':reason})
    home_split=hf['home'] if hf['home']['n']>=3 else hf
    away_split=af['away'] if af['away']['n']>=3 else af
    # League/team baseline from the two available schedules, deduplicated by event ID.
    union={m['id']:m for m in hm+am if m.get('id')}
    all_matches=list(union.values())
    home_goals=[m['hg'] for m in all_matches]; away_goals=[m['ag'] for m in all_matches]
    base_h=max(.55,sum(home_goals)/len(home_goals)) if home_goals else 1.45
    base_a=max(.45,sum(away_goals)/len(away_goals)) if away_goals else 1.15
    h_attack=home_split['gf_avg']/base_h
    a_defence=away_split['ga_avg']/base_h
    a_attack=away_split['gf_avg']/base_a
    h_defence=home_split['ga_avg']/base_a
    lh=max(.20,min(3.8,base_h*h_attack*a_defence))
    la=max(.20,min(3.5,base_a*a_attack*h_defence))
    poisson=probabilities_from_matrix(poisson_matrix(lh,la))
    rh,ra=elo_ratings(all_matches,hid,aid)
    draw_rate=(hf['draws']+af['draws'])/max(1,hf['n']+af['n'])
    elo=elo_probabilities(rh,ra,draw_rate)
    hp,hgd=weighted_form_score(hf); ap,agd=weighted_form_score(af)
    home_strength=1.35*(hp-ap)+.16*(hgd-agd)+.18
    away_strength=1.35*(ap-hp)+.16*(agd-hgd)
    draw_strength=.45+.35*(1-abs(hp-ap))
    form=softmax([home_strength,draw_strength,away_strength])
    mc=monte_carlo(lh,la,20000,seed=(sum(ord(c) for c in str(event.get('id','0')))+731))
    # Monte Carlo is deliberately excluded from the ensemble: it re-samples the Poisson model.
    ensemble=normalize([.55*poisson['home']+.25*elo[0]+.20*form[0],
                        .55*poisson['draw']+.25*elo[1]+.20*form[1],
                        .55*poisson['away']+.25*elo[2]+.20*form[2]])
    sample_n=min(hf['n'],af['n']); split_n=min(hf['home']['n'],af['away']['n'])
    quality=min(95,35+2*min(hf['n']+af['n'],40)+min(split_n,6)*2)
    if sample_n<10: quality=min(quality,65)
    if split_n<3: quality=min(quality,60)
    return {**common,'status':'complete',
      'home':ht.get('displayName','Хозяева'),'away':at.get('displayName','Гости'),
      'teams':{'home':{'id':hid,'name':ht.get('displayName','Хозяева'),'form':hf,'elo':round(rh,1),'attack_avg':hf['gf_avg'],'conceded_avg':hf['ga_avg']},
               'away':{'id':aid,'name':at.get('displayName','Гости'),'form':af,'elo':round(ra,1),'attack_avg':af['gf_avg'],'conceded_avg':af['ga_avg']}},
      'expected_goals':{'home':round(lh,2),'away':round(la,2)},
      'models':{'poisson':poisson,'elo':{'home':elo[0],'draw':elo[1],'away':elo[2]},'form':{'home':form[0],'draw':form[1],'away':form[2]},'monte_carlo':mc},
      'ensemble':{'home':ensemble[0],'draw':ensemble[1],'away':ensemble[2],'over25':poisson['over25'],'btts':poisson['btts'],'top_scores':poisson['top_scores']},
      'quality':{'score':quality,'level':'Хорошее' if quality>=80 else 'Среднее' if quality>=60 else 'Ограниченное','home_matches':hf['n'],'away_matches':af['n'],'note':'Оценка отражает полноту выборки, а не вероятность правильного прогноза.'},
      'methodology':{'weights':{'Poisson':.55,'Elo':.25,'Форма':.20},'monte_carlo_simulations':20000,'monte_carlo_role':'Проверка численной устойчивости Poisson; не включается в ансамбль','history_limit':history_limit}}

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
        return jsonify(analyze_match(league,event))
    except ValueError as exc: return jsonify(error=str(exc)),400
    except (URLError,HTTPError,TimeoutError,SQLAlchemyError) as exc:
        app.logger.warning('Analysis dependency failure: %s',exc)
        return jsonify(error='Источник истории команд временно недоступен. Попробуй позже.'),502
    except Exception:
        app.logger.exception('Analysis failed')
        return jsonify(error='Не удалось выполнить анализ. Повтори попытку или проверь журналы сервера.'),502

@app.post('/api/predictions')
def save_prediction():
    data=request.get_json(silent=True) or {}
    if not isinstance(data,dict): return jsonify(error='Некорректное тело запроса'),400
    required=('league','event_id','home','away','kickoff','ensemble')
    if any(k not in data for k in required): return jsonify(error='В прогнозе отсутствуют обязательные поля'),400
    if data['league'] not in LEAGUES or not str(data['event_id']).isdigit(): return jsonify(error='Некорректный идентификатор матча'),400
    probs=data['ensemble']
    try:
        values=[float(probs[k]) for k in ('home','draw','away')]
        if any(not math.isfinite(x) or x<0 or x>1 for x in values) or abs(sum(values)-1)>0.015: raise ValueError
        kickoff_dt=datetime.fromisoformat(str(data['kickoff']).replace('Z','+00:00'))
        if kickoff_dt.tzinfo is None: kickoff_dt=kickoff_dt.replace(tzinfo=timezone.utc)
        if kickoff_dt<=datetime.now(timezone.utc): return jsonify(error='Сохранять можно только прогноз до начала матча.'),400
    except (ValueError,TypeError,KeyError): return jsonify(error='Некорректные вероятности или дата матча'),400
    try:
        with engine.begin() as conn:
            existing=conn.execute(text('SELECT id FROM predictions WHERE league=:league AND event_id=:event_id LIMIT 1'),{'league':data['league'],'event_id':str(data['event_id'])}).first()
            if existing: return jsonify(ok=True,id=existing[0],duplicate=True,message='Этот матч уже есть в истории.'),200
            pid=str(uuid.uuid4())
            conn.execute(text('''INSERT INTO predictions(id,league,event_id,kickoff,home,away,probs,model_details,created_at)
              VALUES(:id,:league,:event_id,:kickoff,:home,:away,:probs,:details,:created)'''),
              {'id':pid,'league':data['league'],'event_id':str(data['event_id']),'kickoff':data['kickoff'],
               'home':str(data['home'])[:200],'away':str(data['away'])[:200],'probs':json.dumps(probs),
               'details':json.dumps(data.get('methodology',{})),'created':datetime.now(timezone.utc).isoformat()})
        return jsonify(ok=True,id=pid)
    except SQLAlchemyError:
        app.logger.exception('Could not save prediction')
        return jsonify(error='Не удалось сохранить прогноз в базе данных.'),500

@app.get('/api/history')
def history():
    try:
        with engine.connect() as conn:
            rows=conn.execute(text('SELECT * FROM predictions ORDER BY created_at DESC LIMIT 250')).mappings().all()
        output=[]
        for row in rows:
            item=dict(row)
            try: item['probs']=json.loads(item['probs'])
            except (TypeError,ValueError): item['probs']={}
            try: item['model_details']=json.loads(item.get('model_details') or '{}')
            except (TypeError,ValueError): item['model_details']={}
            output.append(item)
        return jsonify(output)
    except SQLAlchemyError:
        app.logger.exception('History read failed')
        return jsonify(error='Не удалось загрузить историю прогнозов.'),500

def actual_from_summary(data):
    header=data.get('header') or {}; comps=header.get('competitions') or []
    if not comps: return None
    status=(comps[0].get('status') or {}).get('type') or {}
    if any(word in str(status.get('name','')).upper() for word in ('POSTPON','CANCEL','ABANDON','SUSPEND','FORFEIT')): return None
    if status.get('state') in ('pre','in') or not (status.get('completed',False) or status.get('state') in ('post','final')): return None
    competitors=comps[0].get('competitors') or []
    home=next((x for x in competitors if x.get('homeAway')=='home'),competitors[0] if competitors else None)
    away=next((x for x in competitors if x.get('homeAway')=='away'),competitors[1] if len(competitors)>1 else None)
    if not home or not away: return None
    hg,ag=score_value(home.get('score')),score_value(away.get('score'))
    return (hg,ag) if hg is not None and ag is not None else None

@app.post('/api/validate')
def validate_predictions():
    with engine.connect() as conn:
        rows=conn.execute(text('SELECT * FROM predictions WHERE validated_at IS NULL AND kickoff < :now ORDER BY kickoff DESC LIMIT 10'),{'now':(datetime.now(timezone.utc)-timedelta(hours=2)).isoformat()}).mappings().all()
    checked=0; failed=0
    for row in rows:
        try:
            data=fetch_json(api_url(row['league'],f"summary?event={row['event_id']}"),ttl=0)
            score=actual_from_summary(data)
            if score is None: continue
            hg,ag=score; actual='home' if hg>ag else 'draw' if hg==ag else 'away'
            with engine.begin() as conn:
                result=conn.execute(text('UPDATE predictions SET actual=:actual,actual_home=:hg,actual_away=:ag,validated_at=:now WHERE id=:id AND validated_at IS NULL'),
                  {'actual':actual,'hg':hg,'ag':ag,'now':datetime.now(timezone.utc).isoformat(),'id':row['id']})
                checked+=result.rowcount or 0
        except Exception as exc:
            failed+=1; app.logger.warning('Validation failed for %s: %s',row['event_id'],exc)
    return jsonify(ok=True,validated=checked,failed=failed,remaining=max(0,len(rows)-checked-failed))

@app.get('/api/metrics')
def metrics():
    with engine.connect() as conn:
        rows=conn.execute(text('SELECT probs,actual FROM predictions WHERE actual IS NOT NULL')).all()
    n=len(rows)
    if not n: return jsonify(n=0,accuracy=None,brier=None,log_loss=None,message='Пока нет завершённых прогнозов для проверки.')
    correct=0; brier=0.0; loss=0.0; valid=0; keys=('home','draw','away')
    for raw,actual in rows:
        try:
            probs=json.loads(raw); actual_i=keys.index(actual)
            if not isinstance(probs,dict): continue
            vals=[float(probs.get(k)) for k in keys]
            if any(not math.isfinite(v) or v<0 or v>1 for v in vals) or abs(sum(vals)-1)>.015: continue
        except (ValueError,TypeError,KeyError): continue
        valid+=1
        pred=max(keys,key=lambda key:float(probs.get(key,0)))
        correct+=pred==actual
        brier+=sum((float(probs.get(key,0))-(1 if i==actual_i else 0))**2 for i,key in enumerate(keys))
        loss-=math.log(max(1e-12,min(1.0,float(probs.get(actual,0)))))
    if not valid: return jsonify(n=0,accuracy=None,brier=None,log_loss=None,message='Нет корректных проверенных оценок.')
    return jsonify(n=valid,accuracy=correct/valid,brier=brier/valid,log_loss=loss/valid,
      message='Метрики рассчитаны по проверенным прогнозам. Для устойчивой оценки желательно 100+ матчей; малая выборка нестабильна.')

if __name__=='__main__': app.run(host='0.0.0.0',port=int(os.getenv('PORT','8000')),debug=False)
