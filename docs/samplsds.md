
# Import SparkSession
from pyspark.sql import SparkSession

# Create SparkSession 
spark = SparkSession.builder \
      .master("spark://....enter the masterid") \
      .appName("SparkByExamples.com") \
      .getOrCreate() 

# Create RDD from external Data source
rdd2 = spark.sparkContext.textFile("/path/test.txt")


A team of 3-4 students need to team up to implement a big data project to analyze big data and retrieve the results. The data could be read from off-line databases or APIs orJSON, or any source of data. But it must reflect the Vs in Big data.
The criteria for grading the projects include the following:

1-Create a PySpark cluster, that can run the analysis, all members have to participate as either master (1 machine) or connecting to the machine (slave). The cluster must be up and running [60%]

2-Demonstrate using some of the Vs (Velocity, Veracity, Volume, etc..). each V worth of 10%.

3-Overall Creativity, compatibility of the components, novelty, and elegancy will be evaluated throughout the Vs.  [partial marks will be deducted].
