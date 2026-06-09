package tn.spark.cdph.batch;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaSparkContext;
import scala.Tuple2;

public class ComplaintByResolution {

    public static void main(String[] args) {
        SparkConf conf = new SparkConf()
                .setAppName("ComplaintByResolution");
        JavaSparkContext sc = new JavaSparkContext(conf);

        JavaRDD<String> lines = sc.textFile(args[0]);
        String header = lines.first();
        JavaRDD<String> data = lines.filter(
                line -> !line.equals(header)
        );

        // RESOLUTION = colonne index 12
        JavaPairRDD<String, Integer> counts = data
                .mapToPair(line -> {
                    String[] cols = line.split(
                            ",(?=(?:[^\"]*\"[^\"]*\")*[^\"]*$)"
                    );
                    String resolution = cols.length > 12
                            ? cols[12].replace("\"", "").trim()
                            : "Unknown";
                    return new Tuple2<>(resolution, 1);
                })
                .reduceByKey((a, b) -> a + b);

        counts.mapToPair(t -> new Tuple2<>(t._2, t._1))
                .sortByKey(false)
                .mapToPair(t -> new Tuple2<>(t._2, t._1))
                .saveAsTextFile(args[1]);

        sc.close();
    }
}
