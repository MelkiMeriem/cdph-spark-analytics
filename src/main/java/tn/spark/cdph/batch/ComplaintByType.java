package tn.spark.cdph.batch;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaSparkContext;
import scala.Tuple2;

import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;

public class ComplaintByType {

    // Types valides (même liste que ton MapReduce)
    private static final Set<String> VALID_TYPES = new HashSet<>(Arrays.asList(
            "Abandoned Site",
            "Air Pollution Work Order",
            "Asbestos Work Order",
            "Construction and Demolition",
            "Illegal Dumping Work Order",
            "Noise Complaint",
            "Other",
            "Permits Issued by DOE Work Order",
            "Recycling Work Order",
            "Service Stations/Storage Tanks Work Order",
            "Toxics Hazardous Materials Work Order",
            "Vehicle Idling Work Order",
            "Water Pollution"
    ));

    public static void main(String[] args) {

        SparkConf conf = new SparkConf().setAppName("ComplaintByType");
        JavaSparkContext sc = new JavaSparkContext(conf);

        JavaRDD<String> lines = sc.textFile(args[0]);

        // Suppression du header
        String header = lines.first();
        JavaRDD<String> data = lines.filter(line -> !line.equals(header));

        JavaPairRDD<String, Integer> counts = data
                .mapToPair(line -> {
                    String[] cols = line.split(",(?=(?:[^\"]*\"[^\"]*\")*[^\"]*$)", -1);

                    // ✅ cols[1] = COMPLAINT TYPE (pas cols[0])
                    String complaintType = cols.length > 1
                            ? cols[1].replace("\"", "").replace("\u00a0", " ").trim()
                            : "Unknown";

                    // Filtrage : garder uniquement les types valides
                    if (!VALID_TYPES.contains(complaintType)) {
                        complaintType = "Unknown";
                    }

                    return new Tuple2<>(complaintType, 1);
                })
                .filter(t -> !t._1.equals("Unknown"))  // Exclure les invalides
                .reduceByKey((a, b) -> a + b);

        // Tri décroissant par count
        JavaPairRDD<String, Integer> finalResult = counts
                .mapToPair(t -> new Tuple2<>(t._2, t._1))
                .sortByKey(false)
                .mapToPair(t -> new Tuple2<>(t._2, t._1));

        finalResult.saveAsTextFile(args[1]);
        sc.close();
    }
}
