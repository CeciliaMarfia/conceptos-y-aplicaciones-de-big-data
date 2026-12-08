import os

from MRE import Job

BASE = os.path.dirname(os.path.abspath(__file__))
DATOS = os.path.join(BASE, "datos")
SALIDAS = os.path.join(BASE, "salidas")

X = 4900

def fmap(key, value, context):
    idVisitante, apuestasLocal, apuestasVisitante = value.split("\t")

    X = context["X"]
    if(int(apuestasLocal) > X):
        context.write(key, 1)
    if(int(apuestasVisitante) > X):
        context.write(idVisitante, 1)

def fred(key, values, context):
    context.write(key, "")

if __name__ == "__main__":
    os.makedirs(SALIDAS, exist_ok=True)

    job = Job(os.path.join(DATOS, "premium"), os.path.join(SALIDAS, "punto1"), fmap, fred)
    job.addInputPath(os.path.join(DATOS, "estandar"), fmap)
    job.setParams({"X": X})
    job.setCombiner(fred)

    exito = job.waitForCompletion()
    print(exito)
