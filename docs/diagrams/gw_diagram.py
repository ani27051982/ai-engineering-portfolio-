from PIL import Image, ImageDraw, ImageFont
import math, sys
F='/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf'; FB='/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf'
f=lambda s,b=False: ImageFont.truetype(FB if b else F,s)
ink=(31,41,55); quiet=(75,85,99); edge=(120,130,145); blue=(37,99,235)
C={'gray':((140,150,165),'white'),'blue':((37,99,235),(235,242,255)),'red':((220,38,38),(254,242,242)),
   'teal':((13,148,136),(240,253,250)),'amber':((217,119,6),(255,247,237)),'purp':((124,58,237),(245,240,255)),'green':((5,150,105),(236,253,245))}
W,H=1800,1290
img=Image.new('RGB',(W,H),'white'); d=ImageDraw.Draw(img)
d.text((40,26),"Multi-Tenant LLM Gateway: request to response",font=f(38,True),fill=ink)
d.text((40,80),"Java 21 • Spring Boot 3.4 • one POST /v1/chat call, step by step, as ChatService runs it",font=f(23),fill=quiet)
bands=[("Request path",140,320),("Model path",340,560),("Providers, tools, RAG",580,830),("State",850,1010)]
for i,(n,y0,y1) in enumerate(bands):
    d.rounded_rectangle((20,y0,1780,y1),radius=12,fill=(249,250,251) if i%2==0 else (243,244,246))
    d.text((34,y0+8),n,font=f(18,True),fill=quiet)
def box(x0,y0,x1,y1,name,lines,k='gray',w=3,step=None):
    s,fl=C[k]; d.rounded_rectangle((x0,y0,x1,y1),radius=16,outline=s,fill=fl,width=w)
    tx=x0+18
    if step:
        d.ellipse((x0+14,y0+12,x0+46,y0+44),fill=blue); sw=d.textlength(str(step),font=f(19,True))
        d.text((x0+30-sw/2,y0+16),str(step),font=f(19,True),fill='white'); tx=x0+56
    d.text((tx,y0+14),name,font=f(23,True),fill=ink)
    y=y0+52
    for l in lines: d.text((x0+18,y),l,font=f(19),fill=ink if k!='gray' else quiet); y+=26
def arrow(pts,label=None,lp=None,both=False):
    d.line(pts,fill=edge,width=4,joint='curve')
    def head(p0,p1):
        a=math.atan2(p1[1]-p0[1],p1[0]-p0[0]); L=18
        d.polygon([p1,(p1[0]-L*math.cos(a-0.45),p1[1]-L*math.sin(a-0.45)),(p1[0]-L*math.cos(a+0.45),p1[1]-L*math.sin(a+0.45))],fill=edge)
    head(pts[-2],pts[-1])
    if both: head(pts[1],pts[0])
    if label: d.text(lp,label,font=f(18),fill=quiet)
# Row A
Y0,Y1=170,305
box(40,Y0,310,Y1,"Client app",["POST /v1/chat","X-Api-Key header"],'gray')
box(370,Y0,680,Y1,"Audit",["request id, timer,","records rejects too"],'amber',step=1)
box(740,Y0,1050,Y1,"Tenant auth",["API key to tenant,","401 if unknown"],'red',step=2)
box(1110,Y0,1420,Y1,"Tenant policy",["model + tool allow list,","token bucket RPM: 403/429"],'red',step=3)
box(1480,Y0,1760,Y1,"Response cache",["Caffeine, 5 min TTL,","tenant+model+prompt"],'teal',step=4)
for x0,x1 in [(310,368),(680,738),(1050,1108),(1420,1478)]: arrow([(x0,237),(x1,237)])
# Row B (right to left)
Y0,Y1=380,535
box(1480,Y0,1760,Y1,"RAG augmenter",["top chunks from the","caller's partition only"],'purp',step=5)
box(1110,Y0,1420,Y1,"Token budget",["monthly tokens +","this prompt: else 429"],'red',step=6)
box(740,Y0,1050,Y1,"Model router",["logical model: fast/smart","ordered fallback,","timeout per attempt"],'blue',w=4,step=7)
box(370,Y0,680,Y1,"Usage + audit",["token counters,","audit entry, cache fill"],'amber',step=9)
box(40,Y0,310,Y1,"Response",["answer, provider,","attempts, usage,","sources"],'green',w=4)
arrow([(1620,305),(1620,378)],"miss",(1632,322))
for x0,x1 in [(1480,1422),(1110,1052),(740,682),(370,312)]: arrow([(x0,457),(x1,457)])
arrow([(1500,305),(1500,345),(175,345),(175,378)],"cache hit: answer returned at once, no tokens spent",(640,318))
# Row C
Y0,Y1=620,800
box(40,Y0,380,Y1,"Tool loop",["model replies","/tool name args;","calculator, current_time;","bounded rounds"],'amber',step=8)
d.rounded_rectangle((440,Y0,1420,Y1),radius=16,outline=C['blue'][0],fill=(248,250,255),width=3)
d.text((458,Y0+12),"LLM providers (plain RestClient adapters)",font=f(23,True),fill=ink)
for i,(n,l1,l2) in enumerate([("OpenAI","on when","key is set"),("Anthropic","on when","key is set"),("Echo","offline","default"),("Failing","fallback","demo")]):
    x0=460+i*238; box(x0,Y0+56,x0+220,Y1-14,n,[l1,l2],'blue',w=2)
box(1480,Y0,1760,Y1,"Vector store",["one partition","per tenant,","hashed embeddings,","cosine search"],'purp',w=4)
arrow([(895,535),(895,618)],"try in order",(907,556))
arrow([(1620,535),(1620,618)],"tenant id",(1632,556),both=True)
arrow([(760,535),(760,580),(320,580),(320,618)],"run tool, feed result back",(370,552),both=True)
# Row D state
Y0,Y1=880,995
box(40,Y0,450,Y1,"Tenant config",["application.yml: keys, models,","RPM, budgets, tools"],'gray')
box(480,Y0,890,Y1,"Audit log",["memory ring buffer +","JSON lines (AUDIT logger)"],'gray')
box(920,Y0,1330,Y1,"Usage tracker",["tokens per tenant","per month"],'gray')
box(1360,Y0,1760,Y1,"Document ingest",["POST /v1/tenants/{id}/","documents, chunked"],'gray')
d.rounded_rectangle((20,1030,1780,1120),radius=12,fill=(239,246,255))
d.text((40,1044),"1 audit  •  2 tenant auth  •  3 policy  •  4 cache  •  5 RAG  •  6 budget  •  7 route with fallback  •  8 tool loop  •  9 usage + audit",font=f(20),fill=ink)
d.text((40,1078),"Admin: GET /v1/admin/audit with X-Admin-Key  •  Per tenant usage: GET /v1/usage  •  Health: Actuator liveness and readiness",font=f(19),fill=quiet)
d.rounded_rectangle((20,1135,1780,1200),radius=12,fill=C['green'][1],outline=C['green'][0],width=2)
d.text((40,1152),"Policy before spend: allow lists, rate limits and budgets are checked before any provider is called",font=f(22,True),fill=(4,120,87))
d.text((40,1222),"Runs fully offline with the echo provider; OpenAI and Anthropic adapters switch on when their API keys are set. 47 automated tests.",font=f(19),fill=quiet)
img.save(sys.argv[1])
