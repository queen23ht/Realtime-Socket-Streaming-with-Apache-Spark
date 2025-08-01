import spark
from pyspark.sql import SparkSession
from pyspark.sql.types import *

def start_streaming(spark):
    try:
        # Đọc stream từ socket
        stream_df = spark.readStream.format("socket")\
                    .option("host", "localhost")\
                    .option("port", 9999)\
                    .load()
        
        # Ghi stream ra console
        query = stream_df.writeStream\
                .outputMode("append")\
                .format("console")\
                .start()
        
        print("Streaming started. Waiting for data...")
        query.awaitTermination()
        
    except Exception as e:
        print(f"Error in streaming: {str(e)}")

if __name__ == "__main__":
    try:
        # Tạo Spark Session
        spark_conn = SparkSession.builder\
                    .appName("SocketStreamConsumer")\
                    .getOrCreate()
        
        # Set log level để giảm warning
        spark_conn.sparkContext.setLogLevel("ERROR")
        
        print("Starting Spark Streaming...")
        start_streaming(spark_conn)
        
    except Exception as e:
        print(f"Error initializing Spark: {str(e)}")