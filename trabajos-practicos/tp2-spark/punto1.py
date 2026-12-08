from pyspark import SparkContext
sc = SparkContext("local", "Punto1")

geo = sc.textFile("dataset.txt")
geo = geo.map(lambda line: line.split("\t"))
geo = geo.map(lambda t: (int(t[0]), int(t[1]), int(t[2]), int(t[3]), t[4]))

viajes = geo.filter(lambda t: t[4] != "")
viajes = viajes.map(lambda t: (t[0], 1))
viajes = viajes.reduceByKey(lambda v1, v2: v1 + v2)

viajes.saveAsTextFile("salidas/punto1")
