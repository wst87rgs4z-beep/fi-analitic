import math
from datetime import datetime
from collections import defaultdict

def dc(h,a,rho=-.07):
    matrix=[]
    for i in range(14):
        row=[]
        for j in range(14):
            correction={(0,0):1-h*a*rho,(0,1):1+h*rho,(1,0):1+a*rho,(1,1):1-rho}.get((i,j),1)
            row.append(correction*h**i*a**j/math.factorial(i)/math.factorial(j))
        matrix.append(row)
    z=sum(map(sum,matrix))
    return [[x/z for x in row] for row in matrix]

def rates(rows):
    elo=defaultdict(lambda:1500.)
    for m in rows:
        h,a=m['home_id'],m['away_id']
        delta=24*((1 if m['hg']>m['ag'] else .5 if m['hg']==m['ag'] else 0)-1/(1+10**((elo[a]-elo[h]-55)/400)))
        elo[h]+=delta
        elo[a]-=delta
    return elo

def features(h,a):
    return {'Исход':0 if h>a else 1 if h==a else 2,
      **{'Голов > '+str(t):int(h+a>t) for t in (1.5,2.5,3.5)},
      'Обе забьют':int(min(h,a)>0),'Хозяева не проиграют':int(h>=a),
      'Гости не проиграют':int(a>=h),'Без ничьей':int(h!=a),
      'Хозяева выиграют в 2+ мяча':int(h-a>=2),'Гости выиграют в 2+ мяча':int(a-h>=2)}

def calculate(rows,h,a,at,rest=(None,None),euro=(False,False),missing=(None,None),rotation=(None,None)):
    rows=sorted((m for m in rows if m['date']<at),key=lambda m:(m['date'],m['id']))
    elo=rates(rows)
    day=datetime.fromisoformat(at)
    w=[2**(-max(0,(day-datetime.fromisoformat(m['date'])).days)/90) for m in rows]
    base=[max(.35,sum(m[k]*v for m,v in zip(rows,w))/sum(w)) for k in ('hg','ag')]
    def team(t,home):
        gf=ga=6.
        count=6.
        points=[]
        for m,v in zip(rows,w):
            ids=(m['home_id'],m['away_id'])
            if t not in ids: continue
            i=ids.index(t)
            g,b=(m['hg'],m['ag'])[::1 if not i else -1]
            adj=10**(max(-300,min(300,elo[ids[1-i]]-1500))/1600)
            v*=1 if (i==0)==home else .65
            gf+=v*g*adj/base[i]
            ga+=v*b/adj/base[1-i]
            count+=v
            points.append(1 if g>b else 1/3 if g==b else 0)
        return gf/count,ga/count,sum(points[-10:])/max(1,len(points[-10:]))
    x,y=team(h,True),team(a,False)
    def factor(i):
        return (1-.025*max(0,4-rest[i]) if rest[i]!=None else 1)*(.97 if euro[i] else 1)*(1-.015*min(5,missing[i] or 0))*(1-.01*max(0,(rotation[i] or 0)-3))
    lh,la=[min(4,max(.2,z)) for z in (base[0]*x[0]*y[1]*factor(0),base[1]*y[0]*x[1]*factor(1))]
    mat=dc(lh,la)
    p=[0.]*3
    extra=defaultdict(float)
    for i,row in enumerate(mat):
        for j,q in enumerate(row):
            f=features(i,j)
            p[f.pop('Исход')]+=q
            for k,v in f.items(): extra[k]+=q*v
    d=max(.17,min(.34,sum(m['hg']==m['ag'] for m in rows)/len(rows)))
    def dist(z): return [(1-d)*z,d,(1-d)*(1-z)]
    e=dist(1/(1+10**((elo[a]-elo[h]-55)/400)))
    form=dist(1/(1+math.exp(2*(y[2]-x[2])-.18)))
    out=[.55*i+.25*j+.20*k for i,j,k in zip(p,e,form)]
    extra.update({'Хозяева не проиграют':1-out[2],'Гости не проиграют':1-out[0],'Без ничьей':1-out[1]})
    return dict(out=out,models=[p,e,form],extra=dict(extra),goals=[lh,la],base=base,elo=[elo[h],elo[a]])
