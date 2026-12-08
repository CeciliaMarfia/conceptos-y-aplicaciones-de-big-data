import sys
from pyspark import SparkContext
sc = SparkContext("local", "Punto3")

bc_duracion = sc.broadcast(int(sys.argv[1]))
bc_n = sc.broadcast(int(sys.argv[2]))

geo = sc.textFile("dataset.txt")
geo = geo.map(lambda line: line.split("\t"))
geo = geo.map(lambda t: (int(t[0]), int(t[1]), int(t[2]), int(t[3]), t[4]))

registros = geo.map(lambda t: ((t[3] // bc_duracion.value, t[0]), 1))
registros = registros.reduceByKey(lambda v1, v2: v1 + v2)
registros = registros.filter(lambda t: t[1] >= bc_n.value)

franjas = registros.map(lambda t: (t[0][0], 1))
franjas = franjas.reduceByKey(lambda v1, v2: v1 + v2)
franjas = franjas.map(lambda t: ((t[0] * bc_duracion.value,
                                  (t[0] + 1) * bc_duracion.value), t[1]))

franjas.saveAsTextFile("salidas/punto3")
