#!/usr/bin/env python3
"""render_game_creature.py - pictures of whole creatures from the game files (29 Dec 2026).

Companion to render_game_model.py (one model at a time). Two kinds of creature:
  robots  every part is its own .nif. Parts snap together by BSConnectPoint (a part's C-<slot>
          node onto the P-<slot> point of a part already placed); armour shares bones by name.
          The part list = the NPC_ record's OBTS -> OMOD models.
  bodies  body, head (FaceGenData/<formid>.nif) and clothes posed on the creature's skeleton.
Human gang members can't be done well: their faces are made by the server.

  python src/render_game_creature.py --data "D:\\...\\Fallout 76 Playtest\\Data" --out <folder> [HANDY BRAIN SENTRY LIEUT FEV FEVBOSS ROBOSS]
Needs numpy, pillow, numba."""
import argparse, os, re, struct, sys
import numpy as np
from PIL import Image
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import render_game_model as RG
from render_game_model import BA2Index, Nif, material_textures, render

b = None                       # the archive index, set in main()
SWAP = {}                      # material swaps (MSWP) of the creature being drawn, lower case


def load_texture(ba2, path):   # FaceGen textures are stored with a leading Data\\
    return RG.load_texture(ba2, re.sub(r"(?i)^data[\\/]", "", path or ""))


def cps(nif):
    P=[];C=[]
    for t,p,sz in nif.blocks:
        if t=='BSConnectPoint::Parents':
            q=p+4; n=struct.unpack_from('<I',nif.b,q)[0]; q+=4
            for _ in range(n):
                l=struct.unpack_from('<I',nif.b,q)[0]; par=nif.b[q+4:q+4+l].decode('latin1'); q+=4+l
                l=struct.unpack_from('<I',nif.b,q)[0]; nm=nif.b[q+4:q+4+l].decode('latin1'); q+=4+l
                f=struct.unpack_from('<8f',nif.b,q); q+=32; P.append((par,nm,[round(x,2) for x in f]))
        if t=='BSConnectPoint::Children':
            q=p+4; sk=nif.b[q]; q+=1; n=struct.unpack_from('<I',nif.b,q)[0]; q+=4
            for _ in range(n):
                l=struct.unpack_from('<I',nif.b,q)[0]; C.append(nif.b[q+4:q+4+l].decode('latin1')); q+=4+l
    return P,C


def worlds(nif):
    W={};N={};PR={}
    def go(i,M,par,d=0):
        if d>90 or not nif.blocks[i][0].endswith('Node'): return
        n,_f,T,R,sc,_p=nif.av(i); L=np.eye(4); L[:3,:3]=R*sc; L[:3,3]=T
        W[i]=M@L; N.setdefault(n,i); PR[i]=(par,L)
        for c in nif.children(i): go(c,W[i],i,d+1)
    go(0,np.eye(4),None); return W,N,PR
def quat(f):
    w,x,y,z=f[:4]; M=np.eye(4)
    M[:3,:3]=[[1-2*(y*y+z*z),2*(x*y-z*w),2*(x*z+y*w)],[2*(x*y+z*w),1-2*(x*x+z*z),2*(y*z-x*w)],[2*(x*z-y*w),2*(y*z+x*w),1-2*(x*x+y*y)]]
    M[:3,3]=f[4:7]; return M
def assemble(skel,parts,pose=None):
    sk=Nif(b.read(skel)); W,N,PR=worlds(sk); S={}
    def world(n):
        i=N[n]; M=np.eye(4); ch=[]
        while i is not None: p,L=PR[i]; ch.append((sk.av(i)[0],L)); i=p
        for nm,L in reversed(ch):
            M=M@L
            if pose and nm in pose: M=M@pose[nm]
        return M
    S={n:world(n) for n in N}
    CP={}; out=[]
    P0,_=cps(sk)
    for par,nm,f in P0: CP[nm[2:]]=S[par]@quat(f)
    for path,slot,k in parts:
        raw=b.read(path)
        if not raw: print('missing',path); continue
        nif=Nif(raw); P,C=cps(nif); lw,ln,lp=worlds(nif)
        ren=lambda n:(re.sub(r'\|0$','|%d'%k,n) if k else n)
        at=CP.get(slot)
        if at is None:
            if slot: print('NO SLOT',slot,path)
            at=np.eye(4)
        cn=[i for i in lw if nif.av(i)[0].startswith('C-')]
        root=at@np.linalg.inv(lw[cn[0]]) if cn else at
        names={}
        for i in lw: names[ren(nif.av(i)[0])]=i
        if not cn:                      # shares bones with parts already placed
            sh=[n for n in names if n in S and names[n]!=0]
            if sh: root=S[sh[-1]]@np.linalg.inv(lw[names[sh[-1]]])
        nw={}
        for i in lw:
            n=ren(nif.av(i)[0]); nw[i]=S[n] if (n in S and i!=0 and not cn) else root@lw[i]
        for par,nm,f in P:
            q=names.get(ren(par)) if par else None
            CP[nm[2:] if not k else nm[2:]+'#%d'%k]=(nw[q] if q is not None else S.get(ren(par),root))@quat(f)
        for n,i in names.items():
            if i!=0 and n not in S: S[n]=nw[i]
        shapes=collect_with(nif,nw,root); out+=[(nif,s_) for s_ in shapes]
    return out
def collect_with(nif,nw,root):
    out=[]
    def walk(i,M,d=0):
        t=nif.blocks[i][0]
        if t in RG.SHAPES:
            sh=nif.shape(i)
            if not sh or sh['flags']&1 or 'editormarker' in (sh.get('name') or '').lower(): return
            S=nif.skin_matrices(sh['skin'],nw) if sh['weights'] is not None else None
            if S is not None and int(sh['bones'].max())<len(S):
                ph=np.c_[sh['pos'],np.ones(len(sh['pos']))]; p=np.zeros((len(ph),3)); n=np.zeros((len(ph),3))
                for j in range(4):
                    Mj=np.asarray(S)[sh['bones'][:,j]]; wj=sh['weights'][:,j:j+1]
                    p+=wj*np.einsum('nij,nj->ni',Mj[:,:3,:],ph); n+=wj*np.einsum('nij,nj->ni',Mj[:,:3,:3],sh['nrm'])
            else:
                L=np.eye(4); L[:3,:3]=sh['R']*sh['scale']; L[:3,3]=sh['T']; Q=M@L
                p=sh['pos']@Q[:3,:3].T+Q[:3,3]; n=sh['nrm']@Q[:3,:3].T
            n/=np.maximum(np.linalg.norm(n,axis=1,keepdims=True),1e-6); sh['wpos'],sh['wnrm']=p,n; out.append(sh)
        elif t.endswith('Node'):
            nm,fl,T,R,sc,_=nif.av(i)
            if fl&1 or RG._is_fx(nm): return
            for c in nif.children(i): walk(c,nw.get(i,M),d+1)
    walk(0,root); return out
def finish(out,file,size=900,yaw=30,pitch=8,skip=('warp',),rot=None,gain=1.9,gamma=1.25):
    if rot is not None:
        for _,q in out: q['wpos']=q['wpos']@rot.T; q['wnrm']=q['wnrm']@rot.T
    tex={};parts=[]
    for nif,q in out:
        if (q['name'] or '').lower().startswith(skip) or re.search(r'(?i)beam|^(body|head)cap', q['name'] or ''): continue   # beams = Duchess's marker mod
        mat,kind,ts=nif.material(q['shader'])
        new=SWAP.get(re.sub(r'(?i)^materials[\\/]','',mat or '').replace('/','\\').lower())
        if new: mat='materials\\'+new
        q['kind'],q['material']=kind or 'lit',mat
        d,info=material_textures(b,mat); q['cut']=info.get('cut',.5); q['texture']=d or ts
        if 'basemalehead' in getattr(nif,'src',''): q['texture']='__dark'; tex['__dark']=np.tile(np.float32([.03,.03,.035,1]),(4,4,1))   # faces are server-made: a dark head behind the visor
        if q['texture'] and q['texture'] not in tex: tex[q['texture']]=load_texture(b,q['texture'])
        parts.append(q)
    im=render(parts,tex,size,yaw,pitch,True); a=np.asarray(im.convert('RGBA')).astype(float); a[...,:3]=255*np.clip(a[...,:3]/255*gain,0,1)**(1/gamma); im=Image.fromarray(a.astype('uint8')); im=im.crop(im.getbbox()); im.save(file); print(file,im.size)
R='actors/robot/parts/'; D='actors/dlc01/robot/parts/robobrain/'
SENTRY=('actors/createabot/characterassets/skeleton.nif',[(R+'torsosentrybot.nif','BotCore',0),(R+'legssentrybot.nif','BotLegs',0),(R+'armleftsentrybot.nif','ArmLeft',0),(R+'armrightsentrybot.nif','ArmRight',0),(R+'headsentrytype1.nif','Head',0),(R+'sentryfrontarmor.nif','SentryFrontArmor',0),(R+'sentrytoparmor.nif','SentryTopArmor',0),(R+'sentryleftlegarmor.nif','SentryLeftLegArmor',0),(R+'sentryrearlegarmor.nif','SentryRearLegArmor',0),(R+'sentryrightlegarmor.nif','SentryRightLegArmor',0),(R+'handrightmachinegun.nif','HandRight',0),(R+'handleftmachinegun.nif','HandLeft',0),(R+'armleftsentryarmor.nif','ModArmLeftSentryArmor',0),(R+'armrightsentryarmor.nif','ModArmRightSentryArmor',0),(R+'headsentrytype1armor.nif','HeadArmorSentryBot',0),(R+'sentryfrontdecalddm.nif','SentryFrontDecalSlot',0),(R+'sentryleftshoulderclustergrenadelauncher.nif','SentryLeftShoulderMount',0),(R+'sentryrightshoulderclustergrenadelauncher.nif','SentryRightShoulderMount',0)])
BRAIN=('actors/dlc01/createabot/characterassets/skeletonrobobrain.nif',[(D+'torsorobobrain.nif','BotCore',0),(D+'legsrobobrain.nif','BotLegs',0),(D+'armleftrobobrain.nif','ArmLeft',0),(D+'armrightrobobrain.nif','ArmRight',0),(D+'headrobobrain.nif','Head',0),(D+'torsobackarmorrobobrain.nif','RoboBrainBackTorsoArmor',0),(D+'torsofrontarmorrobobrain.nif','RoboBrainFrontTorsoArmor',0),(D+'waistarmorrobobrain.nif','RoboBrainWaistArmor',0),(D+'handleftrobobrainclaw.nif','HandLeft',0),(R+'handrightprotectronclaw.nif','HandRight',0)])
LIEUT=(BRAIN[0],BRAIN[1][:5]+[(D+'torsobacksatchelarmorrobobrain_10.nif','RoboBrainBackTorsoArmor',0),(D+'torsofrontsatchelarmorrobobrain_10.nif','RoboBrainFrontTorsoArmor',0),(D+'waistarmorrobobrain.nif','RoboBrainWaistArmor',0),('actors/dlc01/robot/parts/robots_handleftlightninggun.nif','HandLeft',0),(D+'handrightrobobrainclaw.nif','HandRight',0)])
HANDY=('actors/robot/characterassets/skeleton.nif',[(R+'torsohandy.nif','BotCore',0),(R+'legshandythruster.nif','BotLegs',0)]+[(R+'armstypea1.nif','ArmsTypeA1|%d'%k,k) for k in(0,1,2)]+[(R+'modtorsofloattype1ar1a.nif','ModSlotA',0)]+[(R+'modtorsohandyeye.nif','ModSlotB|%d'%k,k) for k in (0,1,2)]+[(R+'legshandythrusterar1a.nif','ModLegsSlotA',0),(R+'legshandythrusterar1b.nif','ModLegsSlotB',0),(R+'handyfrontarmor.nif','ArmorSlot1',0),(R+'handyreararmor.nif','ArmorSlot2',0)])

H=(HANDY[0],HANDY[1]+[(R+'sawhand.nif','ModHands#1',0),(R+'sawhand.nif','ModHands#2',0)])
A='actors/dlc01/robot/parts/assaultron/'
# Master Tactical Unit (HIDE_RobotBoss): Sentry Bot torso on Assaultron legs, arms and head (its OBTS list)
ROBOSS=(SENTRY[0],[(R+'torsosentrybot.nif','BotCore',0),(R+'legsassaultron.nif','BotLegs',0),(R+'armleftassaultron.nif','ArmLeft',0),(R+'armrightassaultron.nif','ArmRight',0),(R+'headassaultron.nif','Head',0),(A+'assaultronwastelandheadarmor01.nif','HeadArmorAssaultron',0),(R+'sentrytoparmor.nif','SentryTopArmor',0),(R+'armleftassaultronarmor.nif','ModArmLeftAssaultronArmor',0),(R+'armrightassaultronarmor.nif','ModArmRightAssaultronArmor',0),(R+'handrightassaultronblade.nif','HandRight',0),(R+'handleftmachinegun.nif','HandLeft',0),(A+'legleftarmorassaultronupper.nif','ModLegLeftAssaultronArmorUpper',0),(A+'legrightarmorassaultronupper.nif','ModLegRightAssaultronArmorUpper',0)])
# Part lists below = each NPC_'s OBTS (30 Dec 2026)
BOT=SENTRY[0]
P_=lambda *n: [(R+x+'.nif',None,0) for x in n]      # armour: shares bones, no slot
PROT=[(R+'torsoprotectron.nif','BotCore',0),(R+'legsprotectron.nif','BotLegs',0),(R+'armleftprotectron.nif','ArmLeft',0),(R+'armrightprotectron.nif','ArmRight',0)]
PROTARM=P_('legleftarmorprotectronlow','legleftarmorprotectronupper','legrightarmorprotectronlow','legrightarmorprotectronupper','armleftprotectronarmor','armrightprotectronarmor')
COBE=(BOT,PROT+[(R+'headprotectron.nif','Head',0),(R+'handleftprotectronclaw.nif','HandLeft',0),(R+'handrightprotectronclaw.nif','HandRight',0)]+PROTARM+[('actors/createabot/_rig/burn_cornbot_cobby/burn_cornbot_cobby.nif',None,0)])
D1='actors/dlc01/robot/parts/'
FILTER=(BOT,PROT+[(R+'headprotectronconstruction.nif','Head',0),(D1+'robots_handleftlightninggun.nif','HandLeft',0),(D1+'robots_handrightlightninggun.nif','HandRight',0)]+PROTARM+P_('reararmorprotectron','frontarmorprotectronconstruction'))
ADMIN=(BOT,[(R+'torsoassaultron.nif','BotCore',0),(R+'legsassaultron.nif','BotLegs',0),(R+'armleftassaultron.nif','ArmLeft',0),(R+'armrightassaultron.nif','ArmRight',0),(R+'headassaultron.nif','Head',0),(R+'headarmorassaultron.nif','HeadArmorAssaultron',0),(R+'handleftassaultronblade.nif','HandLeft',0),(R+'handrightassaultronblade.nif','HandRight',0)]+P_('frontarmorassaultron','reararmorassaultron','legleftarmorassaultronlow','legleftarmorassaultronupper','legrightarmorassaultronlow','legrightarmorassaultronupper','armleftassaultronarmor','armrightassaultronarmor'))
ORG=(BOT,[(R+'torsoassaultron.nif','BotCore',0),(R+'legsassaultron.nif','BotLegs',0),(R+'armleftassaultron.nif','ArmLeft',0),(R+'armrightassaultron.nif','ArmRight',0),(R+'headassaultron.nif','Head',0),(A+'assaultronwastelandheadarmor10.nif','HeadArmorAssaultron',0),(D1+'robots_handrightsawmod.nif','HandRight',0),(D1+'robots_handleftdrillmod.nif','HandLeft',0),(A+'assaultronwastelandleftlegarmor_10.nif',None,0),(A+'assaultronwastelandrightlegarmor_10.nif',None,0),(A+'assaultronwastelandarmleftarmor_02.nif','ModArmLeftAssaultronArmor',0),(A+'assaultronwastelandarmrightarmor_02.nif','ModArmRightAssaultronArmor',0)])
MM='clothes/mothmancultistmonarch/'
CH='actors/character/characterassets/'; VL='clothes/vaultarmourlost/'; RK='clothes/rustkingdomraiders/'
S='actors/supermutant/characterassets/'
def body(skel,files):
    sk=Nif(b.read(skel)); W,N,_=worlds(sk); G={n:W[i] for n,i in N.items()}; low={n.lower():m for n,m in G.items()}; out=[]
    for f in files:
        nif=Nif(b.read(f)); nif.src=f; lw,ln,lp=worlds(nif); nw={i:low.get(nif.av(i)[0].lower(),lw[i]) for i in lw}
        miss=[nif.av(i)[0] for i in lw if nif.av(i)[0].lower() not in low]; 
        for q in collect_with(nif,nw,np.eye(4)):
            print('  ',f.split('/')[-1],q['name'],q['wpos'].min(0).round(),q['wpos'].max(0).round())
            if 'meatcap' in (q['name'] or '').lower(): continue
            out.append((nif,q))
        print(f.split('/')[-1],miss[:8])
    return out

_c='actors\\createabot\\protectron'
_v='clothes\\vaultarmourlost\\'
YELLOW={_c+x+'.bgsm':_c+x+'construct.bgsm' for x in('legs','arms','armor','hands')}      # Protectron_Construction
BURNT={_v+'vaultarmourhelmet01.bgsm':_v+'vaultarmourhelmetburnt01.bgsm',_v+'vaultarmourgloves01.bgsm':_v+'vaultarmourglovesburnt01.bgsm',
       _v+'vaultarmour01.bgsm':_v+'vaultarmour01_burnt.bgsm',_v+'76vaultsuitlost01.bgsm':_v+'76vaultsuitlostburnt02.bgsm'}   # Storm_LostArmourBurntSwap
SWAPS={'COBE':YELLOW,'FILTER':YELLOW,'LOSTW':BURNT,'HOUND':{'actors\\fevhound\\fevhound.bgsm':'actors\\fevhound\\fevhoundglowing.bgsm'},
       'RUSTW':{'clothes\\rustkingdomraiders\\rkr_helmet_typea_tex.bgsm':'clothes\\rustkingdomraiders\\deathclawhandlerhelmet01.bgsm'}}
JOBS = {   # key: (file name, how, yaw, gain)
    "HANDY": ("vault-63-miniboss-cranial-expert", lambda: assemble(*H), 200, 1.9),
    "BRAIN": ("vault-63-miniboss-robobrain-bruiser", lambda: assemble(*BRAIN), 205, 1.9),
    "SENTRY": ("vault-63-hidden-miniboss-pacification-unit", lambda: assemble(*SENTRY), 205, 1.9),
    "LIEUT": ("hideout-lieutenant-tactical-unit", lambda: assemble(*LIEUT), 205, 1.9),
    "FEV": ("hideout-super-mutant-lieutenant", lambda: body(S + "skeleton.nif", [S + "supermutantbody.nif",
            "actors/character/facegendata/facegeom/seventysix.esm/008f4ee5.nif", S + "smrags1_lower.nif",
            S + "smrags1_torso.nif", S + "smrags2_arms.nif"]), 200, 1.45),
    "FEVBOSS": ("hideout-super-mutant-conquerer", lambda: body(S + "skeleton.nif", [S + "supermutantbody.nif",
            "actors/character/facegendata/facegeom/seventysix.esm/008f4ec2.nif", S + "smarmor2_arms.nif", S + "hide_fevboss_hat.nif",
            S + "smrags1_legl.nif", S + "smrags1_legr.nif", S + "smarmor2_lower.nif", S + "smarmor1_torso.nif"]), 200, 1.45),
    "COBE": ("hideout-cob-e-prototype", lambda: assemble(*COBE), 205, 1.9),
    "FILTER": ("forever-farm-miniboss-filtration-efficiency-unit", lambda: assemble(*FILTER), 205, 1.9),
    "ADMIN": ("forever-farm-miniboss-facility-administrator", lambda: assemble(*ADMIN), 205, 1.9),
    "HOUND": ("hideout-aberrant-mutant-hound", lambda: body("actors/fevhound/characterassets/skeleton.nif", ["actors/fevhound/characterassets/fevhound.nif"]), 235, 1.6),
    "MOTH": ("hideout-sinister-mothman", lambda: body("actors/mothman/characterassets/skeleton.nif", ["actors/mothman/characterassets/mothman.nif"]), 235, 1.9),
    "FIRE": ("hideout-super-mutant-firestarter", lambda: body(S + "skeleton.nif", [S + "supermutantbody.nif",
            "actors/character/facegendata/facegeom/seventysix.esm/005cb905.nif", S + "smrags1_legl.nif", S + "smrags1_legr.nif",
            S + "smrags2_arms.nif", S + "smrags2_torso.nif"]), 200, 1.45),
    "ORG": ("hideout-organics-disposal-unit", lambda: assemble(*ORG), 205, 1.9),
    "WHISPER": ("hideout-cultist-whisper", lambda: body(CH + "skeleton.nif", [CH + "malehands.nif", MM + "mothoutfit_m.nif", MM + "mothmask_m.nif"]), 200, 1.6),
    "LOSTW": ("hideout-lost-tempest", lambda: body(CH + "skeleton.nif", [CH + "basemalehead.nif", VL + "vaultarmourheavy_m.nif", VL + "vaultarmourgloves_m.nif", VL + "vaultarmourhelmetheavy_m.nif"]), 200, 1.6),
    "RUSTW": ("hideout-rust-raider-reaver", lambda: body(CH + "skeleton.nif", [CH + "malehands.nif"] + [RK + x + ".nif" for x in ("rustraider_c_m",
            "rustkingdomraider_helmet_a_m", "burnraiderarmourllegm_b01", "burnraiderarmourrarmm_a01", "burnraiderarmourchestm_b01", "burnraiderarmourlarmm_a01", "burnraiderarmourrlegm_b01")]), 200, 1.6),
    "ROBOSS": ("hideout-master-tactical-unit", lambda: assemble(*ROBOSS), 205, 1.9),
}


def main():
    global b
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", required=True); ap.add_argument("--out", required=True)
    ap.add_argument("--size", type=int, default=1400); ap.add_argument("who", nargs="*")
    a = ap.parse_args()
    b = BA2Index(a.data)
    os.makedirs(a.out, exist_ok=True)
    for k in a.who or JOBS:
        name, how, yaw, gain = JOBS[k]; SWAP.clear(); SWAP.update(SWAPS.get(k, {}))
        parts = [(n, q) for n, q in how() if "Decal" not in (q["name"] or "")]
        finish(parts, os.path.join(a.out, name + ".png"), a.size, yaw=yaw, pitch=5, gain=gain)


if __name__ == "__main__":
    main()
