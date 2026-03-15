from pyspark.sql.functions import window, column, current_timestamp

# 1. SOURCE: The 'rate' source generates fake data automatically (great for testing)
# We are generating 10 rows per second with a 'timestamp' and a 'value' column
streaming_df = (spark.readStream
                .format("rate")
                .option("rowsPerSecond", 10)
                .load())

# 2. TRANSFORM: Let's count the values in 1-minute windows
# This simulates a real-time dashboard
transformed_df = (streaming_df
                  .withColumn("ingestion_time", current_timestamp())
                  .groupBy(window("timestamp", "1 minute"))
                  .count())

# 3. SINK: Write the results to a Delta Table
# NOTE: We use a Checkpoint. If your cluster restarts, the stream picks up where it left off.
query = (transformed_df.writeStream
         .foreachBatch(lambda df, epoch_id: df.write.mode("overwrite").saveAsTable("main.default.streaming_counts"))
         .outputMode("complete")
         .option("checkpointLocation", "/tmp/manisingh/checkpoints/stream_test")
         .start())

print("Stream started successfully!")