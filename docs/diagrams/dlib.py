# Shared Pillow drawing helpers for the diagrams: canvas, bands, boxes, arrows,
# footer and save.
#
# Author: Animesh Kumar Dubey

from PIL import Image, ImageDraw, ImageFont
import math
F='/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf'; FB='/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf'
f=lambda s,b=False: ImageFont.truetype(FB if b else F,s)
ink=(31,41,55); quiet=(75,85,99); edge=(120,130,145); blue=(37,99,235)
C={'gray':((140,150,165),'white'),'blue':((37,99,235),(235,242,255)),'red':((220,38,38),(254,242,242)),
   'teal':((13,148,136),(240,253,250)),'amber':((217,119,6),(255,247,237)),'purp':((124,58,237),(245,240,255)),'green':((5,150,105),(236,253,245))}
class D:
    def __init__(s,W,H,title,sub):
        s.img=Image.new('RGB',(W,H),'white'); s.d=ImageDraw.Draw(s.img)
        s.d.text((40,26),title,font=f(38 if len(title)<58 else 34,True),fill=ink)
        s.d.text((40,80),sub,font=f(23),fill=quiet)
    def band(s,n,y0,y1,i):
        s.d.rounded_rectangle((20,y0,1780,y1),radius=12,fill=(249,250,251) if i%2==0 else (243,244,246))
        s.d.text((34,y0+8),n,font=f(18,True),fill=quiet)
    def box(s,x0,y0,x1,y1,name,lines,k='gray',w=3,step=None):
        st,fl=C[k]; s.d.rounded_rectangle((x0,y0,x1,y1),radius=16,outline=st,fill=fl,width=w)
        tx=x0+18
        if step:
            s.d.ellipse((x0+14,y0+12,x0+46,y0+44),fill=blue); sw=s.d.textlength(str(step),font=f(19,True))
            s.d.text((x0+30-sw/2,y0+16),str(step),font=f(19,True),fill='white'); tx=x0+56
        s.d.text((tx,y0+14),name,font=f(23,True),fill=ink)
        y=y0+52
        for l in lines: s.d.text((x0+18,y),l,font=f(19),fill=ink if k!='gray' else quiet); y+=26
    def arrow(s,pts,label=None,lp=None,both=False,dash=False):
        if dash:
            for a,b in zip(pts,pts[1:]):
                L=math.dist(a,b); n=int(L//24)+1
                for k in range(n):
                    t0=k*24/L; t1=min((k*24+14)/L,1)
                    s.d.line([(a[0]+(b[0]-a[0])*t0,a[1]+(b[1]-a[1])*t0),(a[0]+(b[0]-a[0])*t1,a[1]+(b[1]-a[1])*t1)],fill=edge,width=4)
        else: s.d.line(pts,fill=edge,width=4,joint='curve')
        def head(p0,p1):
            a=math.atan2(p1[1]-p0[1],p1[0]-p0[0]); L=18
            s.d.polygon([p1,(p1[0]-L*math.cos(a-0.45),p1[1]-L*math.sin(a-0.45)),(p1[0]-L*math.cos(a+0.45),p1[1]-L*math.sin(a+0.45))],fill=edge)
        head(pts[-2],pts[-1])
        if both: head(pts[1],pts[0])
        if label: s.d.text(lp,label,font=f(18),fill=quiet)
    def foot(s,y,legend,legend2,result,footer):
        s.d.rounded_rectangle((20,y,1780,y+90),radius=12,fill=(239,246,255))
        s.d.text((40,y+14),legend,font=f(20 if len(legend)<140 else 18),fill=ink)
        s.d.text((40,y+48),legend2,font=f(19 if len(legend2)<140 else 17),fill=quiet)
        s.d.rounded_rectangle((20,y+105,1780,y+170),radius=12,fill=C['green'][1],outline=C['green'][0],width=2)
        s.d.text((40,y+122),result,font=f(22 if len(result)<110 else 20,True),fill=(4,120,87))
        s.d.text((40,y+192),footer,font=f(19 if len(footer)<140 else 17),fill=quiet)
    def save(s,p): s.img.save(p)
