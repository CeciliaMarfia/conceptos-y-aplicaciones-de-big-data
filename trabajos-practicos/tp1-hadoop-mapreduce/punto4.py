import os

from MRE import Job

BASE = os.path.dirname(os.path.abspath(__file__))
DATOS = os.path.join(BASE, "datos")
SALIDAS = os.path.join(BASE, "salidas")

def fmapEstandar(key, value, context):
    idVisitante, apuestasLocal, apuestasVisitante = value.split("\t")

    context.write(key, "E")
    context.write(idVisitante, "E")

def fmapPlatinium(key, value, context):
    idVisitante, apuestasLocal, apuestasVisitante = value.split("\t")

    context.write(key, "pl")

def fmapPremium(key, value, context):
    idVisitante, apuestasLocal, apuestasVisitante = value.split("\t")

    context.write(idVisitante, "pr")

def fcomb(key, values, context):
    vistos = set()
    for v in values:
        if v not in vistos:
            vistos.add(v)
            context.write(key, v)

def fred(key, values, context):
    repes = set()
    for v in values:
        repes.add(v)
        if(len(repes) > 1): 
            return
            
    context.write(key, "")

if __name__ == "__main__":
    os.makedirs(SALIDAS, exist_ok=True)

    job = Job(os.path.join(DATOS, "platinium"), os.path.join(SALIDAS, "punto4"), fmapPlatinium, fred)
    job.addInputPath(os.path.join(DATOS, "estandar"), fmapEstandar)
    job.addInputPath(os.path.join(DATOS, "premium"), fmapPremium)
    job.setCombiner(fcomb)

    exito = job.waitForCompletion()
    print(exito)