package tn.spark.cdph.streaming;

import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.StreamingQueryException;
import static org.apache.spark.sql.functions.*;
import java.util.concurrent.TimeoutException;

public class CDPHStream {

    public static void main(String[] args)
            throws StreamingQueryException, TimeoutException {

        SparkSession spark = SparkSession.builder()
                .appName("CDPHStream")
                .getOrCreate();

        spark.sparkContext().setLogLevel("WARN");

        // Écoute sur socket — comme dans le TP3
        Dataset<Row> lines = spark.readStream()
                .format("socket")
                .option("host", "172.18.0.2")   // IP du hadoop-master
                .option("port", 9999)
                .load();

        // Chaque ligne simulée = un type de plainte
        Dataset<Row> words = lines.select(
                explode(split(col("value"), ",")).alias("complaint_type")
        );

        Dataset<Row> counts = words
                .groupBy("complaint_type")
                .count();

        StreamingQuery query = counts.writeStream()
                .outputMode("complete")
                .format("console")
                .start();

        query.awaitTermination();
    }
}
