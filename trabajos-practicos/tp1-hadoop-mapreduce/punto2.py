import os

from MRE import Job

BASE = os.path.dirname(os.path.abspath(__file__))
DATOS = os.path.join(BASE, "datos")
SALIDAS = os.path.join(BASE, "salidas")

def fmapEstandar(key, value, context):
    idVisitante, apuestasLocal, apuestasVisitante = value.split("\t")

    if(int(apuestasVisitante) > int(apuestasLocal)):
        context.write(idVisitante, "E")

def fmapPlatinium(key, value, context):
    idVisitante, apuestasLocal, apuestasVisitante = value.split("\t")

    if(int(apuestasVisitante) > int(apuestasLocal)):
        context.write(idVisitante, "P")

def fcomb(key, values, context):
    vistos = set()
    for v in values:
        if v not in vistos:
            vistos.add(v)
            context.write(key, v)

def fred(key, values, context):
    e = False
    p = False
    for v in values:
        if(v == 'E'):
            e = True
        else:
            p = True
        if(e and p):
            context.write(key, "")
            break

if __name__ == "__main__":
    os.makedirs(SALIDAS, exist_ok=True)

    job = Job(os.path.join(DATOS, "platinium"), os.path.join(SALIDAS, "punto2"), fmapPlatinium, fred)
    job.addInputPath(os.path.join(DATOS, "estandar"), fmapEstandar)
    job.setCombiner(fcomb)

    exito = job.waitForCompletion()
    print(exito)
