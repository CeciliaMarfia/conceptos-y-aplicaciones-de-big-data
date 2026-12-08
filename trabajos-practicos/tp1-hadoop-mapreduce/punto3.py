import os

from MRE import Job

BASE = os.path.dirname(os.path.abspath(__file__))
DATOS = os.path.join(BASE, "datos")
SALIDAS = os.path.join(BASE, "salidas")

X = 5

def fmapPremium(key, value, context):
    idVisitante, apuestasLocal, apuestasVisitante = value.split("\t")

    X = context["X"]
    if(int(apuestasLocal) > X * int(apuestasVisitante)):
        context.write(key, "pr")

def fmapPlatinium(key, value, context):
    idVisitante, apuestasLocal, apuestasVisitante = value.split("\t")

    X = context["X"]
    if(int(apuestasLocal) > X * int(apuestasVisitante)):
        context.write(key, "pl")

def fcomb(key, values, context):
    vistos = set()
    for v in values:
        if v not in vistos:
            vistos.add(v)
            context.write(key, v)

def fred(key, values, context):
    pr = False
    pl = False
    for v in values:
        if(v == 'pr'):
            pr = True
            break
        if(not pl and v == 'pl'):
            pl = True
    if(pl and not pr):
        context.write(key, "")

if __name__ == "__main__":
    os.makedirs(SALIDAS, exist_ok=True)

    job = Job(os.path.join(DATOS, "platinium"), os.path.join(SALIDAS, "punto3"), fmapPlatinium, fred)
    job.addInputPath(os.path.join(DATOS, "premium"), fmapPremium)
    job.setParams({"X": X})
    job.setCombiner(fcomb)

    exito = job.waitForCompletion()
    print(exito)
