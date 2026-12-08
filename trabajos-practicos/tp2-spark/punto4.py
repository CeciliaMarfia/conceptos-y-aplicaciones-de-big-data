from pyspark import SparkContext
sc = SparkContext("local", "Punto4")

geo = sc.textFile("dataset.txt")
geo = geo.map(lambda line: line.split("\t"))
geo = geo.map(lambda t: (int(t[0]), int(t[1]), int(t[2]), int(t[3]), t[4]))
geo.persist()

viajes = geo.filter(lambda t: t[4] != "")
viajes = viajes.map(lambda t: (t[0], [t[3]]))
viajes = viajes.reduceByKey(lambda l1, l2: l1 + l2)

geo_kv = geo.map(lambda t: (t[0], (t[3], t[4])))
geo_viajes = geo_kv.join(viajes)


def fmap(t):
    ts = t[1][0][0]
    destino = t[1][0][1]
    id_viaje = str(t[0]) + "_" + str(min([d for d in t[1][1] if d >= ts]))
    return (id_viaje, (t[0], ts, ts, 1 if destino == "" else 0))


por_viaje = geo_viajes.map(fmap)
por_viaje = por_viaje.reduceByKey(lambda v1, v2:
                                  (v1[0],
                                   v1[1] if v1[1] < v2[1] else v2[1],
                                   v1[2] if v1[2] > v2[2] else v2[2],
                                   v1[3] + v2[3]))

por_viaje = por_viaje.map(lambda t: (t[1][0], (t[1][2] - t[1][1], t[1][3] - 1)))
por_viaje = por_viaje.filter(lambda t: t[1][1] > 0)

promedios = por_viaje.map(lambda t: (t[0], (t[1][0] / t[1][1], 1)))
promedios = promedios.reduceByKey(lambda v1, v2: (v1[0] + v2[0], v1[1] + v2[1]))
promedios = promedios.map(lambda t: (t[0], t[1][0] / t[1][1]))

promedios.saveAsTextFile("salidas/punto4")
