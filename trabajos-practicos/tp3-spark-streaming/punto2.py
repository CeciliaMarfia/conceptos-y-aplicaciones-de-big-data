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
               .filter(lambda t: t[4] != "" and t[4] != "Otro") \
               .map(lambda t: (t[4], 1)) \
               .reduceByKey(lambda a, b: a + b)

history = counts.updateStateByKey(fUpdate)

top3 = history.map(lambda t: (t[1], t[0])) \
              .transform(lambda rdd: rdd.sortByKey(False))

top3.pprint(3)

ssc.start()
ssc.awaitTermination()
