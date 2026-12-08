from pyspark import SparkContext
sc = SparkContext("local", "Punto2")

geo = sc.textFile("dataset.txt")
geo = geo.map(lambda line: line.split("\t"))
geo = geo.map(lambda t: (int(t[0]), int(t[1]), int(t[2]), int(t[3]), t[4]))

visitas = geo.filter(lambda t: t[4] != "" and t[4] != "Otro")
visitas = visitas.map(lambda t: (t[4], 1))
visitas = visitas.reduceByKey(lambda v1, v2: v1 + v2)

top3 = visitas.map(lambda t: (t[1], t[0])).top(3)
print(top3)
