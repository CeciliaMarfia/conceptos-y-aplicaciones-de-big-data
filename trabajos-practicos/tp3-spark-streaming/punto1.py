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
               .filter(lambda t: t[4] != "") \
               .map(lambda t: (t[0], 1)) \
               .reduceByKey(lambda a, b: a + b)

history = counts.updateStateByKey(fUpdate)

history.pprint()

ssc.start()
ssc.awaitTermination()
