from pyspark import SparkConf, SparkContext
from pyspark.streaming import StreamingContext

sc = SparkContext("local[2]", "My program")

ssc = StreamingContext(sc, 15)

ssc.checkpoint("buffer")

stream = ssc.textFileStream("stream")

def fUpdate(newValues, history):
    if(history == None):
        history = 0
    if(newValues == None):
        newValues = 0
    else:
        newValues = sum(newValues)
    return newValues + history

counts = stream.map(lambda line: line.split("\t")) \
               .map(lambda t: ((int(t[3]) // 250 * 250, t[0]), 1)) \
               .reduceByKey(lambda a, b: a + b)

history = counts.updateStateByKey(fUpdate)

vehiculos = history.map(lambda t: (t[0][0], 1)) \
                   .reduceByKey(lambda a, b: a + b)

vehiculos.pprint()

ssc.start()
ssc.awaitTermination()
