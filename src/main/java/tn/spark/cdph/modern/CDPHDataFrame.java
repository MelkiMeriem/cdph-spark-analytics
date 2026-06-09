package tn.spark.cdph.modern;

import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import static org.apache.spark.sql.functions.*;

public class CDPHDataFrame {

    public static void main(String[] args) {
        SparkSession spark = SparkSession.builder()
                .appName("CDPHAnalysis")
                .getOrCreate();

        spark.sparkContext().setLogLevel("WARN");

        Dataset<Row> df = spark.read()
                .option("header", "true")
                .option("multiLine", "true")
                .option("quote", "\"")
                .option("escape", "\"")
                .csv(args[0]);

        // ─── 2.3.1 Schéma ───────────────────────────────
        System.out.println("\n");
        System.out.println("================================================");
        System.out.println("   SCHEMA DU DATASET CDPH");
        System.out.println("================================================");
        df.printSchema();
        System.out.println("Nombre total de lignes : " + df.count());

        // ─── 2.3.2 Analyse 3 : Tendances temporelles ────
        System.out.println("\n");
        System.out.println("================================================");
        System.out.println("   ANALYSE 3 : EVOLUTION ANNUELLE DES PLAINTES");
        System.out.println("================================================");
        df.withColumn("YEAR",
                        substring(col("COMPLAINT DATE"), 7, 4))
                .filter(col("YEAR").isNotNull()
                        .and(col("YEAR").notEqual("")))
                .groupBy("YEAR")
                .count()
                .orderBy("YEAR")
                .show(50, false);

        // ─── 2.3.3 Analyse 4 : Top zones géographiques ──
        // 2.3.3 Analyse 4 : Top 10 rues les plus touchees
        // ANALYSE 4 : Top 10 rues les plus touchées
        System.out.println("\n");
        System.out.println("================================================");
        System.out.println("   ANALYSE 4 : TOP 10 RUES LES PLUS TOUCHEES");
        System.out.println("================================================");
        df.filter(col("STREET NAME").isNotNull()
                        .and(col("STREET NAME").notEqual(""))
                        .and(col("STREET TYPE").isNotNull())       // ← filtre ajouté
                        .and(col("STREET TYPE").notEqual("")))     // ← filtre ajouté
                .withColumn("RUE_COMPLETE",
                        concat_ws(" ",                             // ← concat_ws au lieu de concat
                                col("STREET NAME"),
                                col("STREET TYPE")))
                .filter(col("RUE_COMPLETE").isNotNull()
                        .and(col("RUE_COMPLETE").notEqual("")))    // ← sécurité supplémentaire
                .groupBy("RUE_COMPLETE")
                .count()
                .orderBy(col("count").desc())
                .show(10, false);

        // ─── 2.3.4 Analyse 5 : Délai moyen résolution ───
        System.out.println("\n");
        System.out.println("================================================");
        System.out.println("   ANALYSE 5 : DELAI MOYEN DE RESOLUTION (jours)");
        System.out.println("================================================");
        df.filter(col("RESOLVED DATE").isNotNull()
                        .and(col("COMPLAINT DATE").isNotNull())
                        .and(col("RESOLVED DATE").notEqual(""))
                        .and(col("COMPLAINT DATE").notEqual("")))
                .withColumn("COMPLAINT_TS",
                        to_date(col("COMPLAINT DATE"), "MM/dd/yyyy"))
                .withColumn("RESOLVED_TS",
                        to_date(col("RESOLVED DATE"), "MM/dd/yyyy"))
                .withColumn("DELAY_DAYS",
                        datediff(col("RESOLVED_TS"), col("COMPLAINT_TS")))
                .filter(col("DELAY_DAYS").geq(0))
                .groupBy("COMPLAINT TYPE")
                .agg(
                        round(avg("DELAY_DAYS"), 1).alias("AVG_DELAY_DAYS"),
                        count("*").alias("NB_PLAINTES")
                )
                .orderBy(col("AVG_DELAY_DAYS").desc())
                .show(15, false);

        // Sauvegarde CSV
        df.withColumn("YEAR",
                        substring(col("COMPLAINT DATE"), 7, 4))
                .groupBy("YEAR")
                .count()
                .orderBy("YEAR")
                .write()
                .option("header", "true")
                .csv(args[1]);

        System.out.println("\n");
        System.out.println("================================================");
        System.out.println("   ANALYSE TERMINEE - Resultats sauvegardes dans HDFS");
        System.out.println("================================================");

        spark.stop();
    }
}
