package com.analytics

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.ml.Pipeline
import org.apache.spark.ml.feature.{VectorAssembler, StandardScaler}
import org.apache.spark.ml.classification.RandomForestClassifier
import org.apache.spark.ml.evaluation.MulticlassClassificationEvaluator
import com.typesafe.config.ConfigFactory
import scala.util.{Try, Success, Failure}

object BigDataApp {
  def main(args: Array[String]): Unit = {
    val config = ConfigFactory.load()

    // Initialize Spark Session
    val spark = SparkSession.builder()
      .appName(config.getString("spark.app.name"))
      .master(config.getString("spark.master"))
      .config("spark.executor.memory", config.getString("spark.executor.memory"))
      .config("spark.driver.memory", config.getString("spark.driver.memory"))
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    println("🚀 Starting Big Data Analytics Application")
    println(s"📊 Spark Version: ${spark.version}")
    println(s"🎯 Master: ${spark.sparkContext.master}")

    Try {
      // Run the complete analytics pipeline
      runAnalyticsPipeline(spark, config)
    } match {
      case Success(_) =>
        println("✅ Analytics pipeline completed successfully!")
      case Failure(exception) =>
        println(s"❌ Error in analytics pipeline: ${exception.getMessage}")
        exception.printStackTrace()
        spark.stop()
        System.exit(1)
    }

    spark.stop()
    println("🏁 Application finished")
  }

  def runAnalyticsPipeline(spark: SparkSession, config: com.typesafe.config.Config): Unit = {
    import spark.implicits._

    // 1. Data Loading Phase
    println("📥 Loading data...")
    val dataLoader = new DataLoader(spark, config)
    val rawData = dataLoader.loadData()

    println(s"📊 Loaded ${rawData.count()} records")

    // 2. Data Processing Phase
    println("🔄 Processing data...")
    val dataProcessor = new DataProcessor(spark, config)
    val processedData = dataProcessor.processData(rawData)

    // 3. Exploratory Data Analysis
    println("📈 Performing exploratory data analysis...")
    val edaResults = dataProcessor.performEDA(processedData)
    edaResults.show()

    // 4. Machine Learning Pipeline
    println("🤖 Running machine learning pipeline...")
    val mlPipeline = new MLPipeline(spark, config)
    val (model, predictions) = mlPipeline.trainAndPredict(processedData)

    // 5. Model Evaluation
    println("📊 Evaluating model performance...")
    val evaluator = new MulticlassClassificationEvaluator()
      .setLabelCol("label")
      .setPredictionCol("prediction")
      .setMetricName("accuracy")

    val accuracy = evaluator.evaluate(predictions)
    println(".2f")

    // 6. Save Results
    println("💾 Saving results...")
    val dataWriter = new DataWriter(spark, config)
    dataWriter.saveResults(predictions, "predictions")
    dataWriter.saveModel(model, "model")

    // 7. Generate Report
    println("📋 Generating analytics report...")
    generateReport(spark, processedData, predictions, accuracy)
  }

  def generateReport(spark: SparkSession, processedData: org.apache.spark.sql.DataFrame,
                    predictions: org.apache.spark.sql.DataFrame, accuracy: Double): Unit = {

    val report =
      s"""
         |📊 Big Data Analytics Report
         |==============================
         |
         |Dataset Summary:
         |- Total Records: ${processedData.count()}
         |- Total Features: ${processedData.columns.length - 1}
         |- Model Accuracy: ${accuracy * 100}%.2f%%
         |
         |Data Quality:
         |- Missing Values: ${processedData.filter(row => row.anyNull).count()}
         |- Duplicate Records: ${processedData.dropDuplicates().count() - processedData.count()}
         |
         |Processing Time: ${java.time.LocalDateTime.now()}
         |
         |Recommendations:
         |- ${if (accuracy > 0.8) "Model performance is excellent!" else "Consider feature engineering or hyperparameter tuning"}
         |- ${if (processedData.filter(row => row.anyNull).count() > 0) "Address missing values in production" else "Data quality is good"}
         |
         |==============================
      """.stripMargin

    // Save report to file
    import java.io.PrintWriter
    val writer = new PrintWriter("analytics_report.txt")
    writer.write(report)
    writer.close()

    println("📄 Report saved to analytics_report.txt")
    println(report)
  }
}

// Supporting classes (simplified implementations)

class DataLoader(spark: SparkSession, config: com.typesafe.config.Config) {
  def loadData(): org.apache.spark.sql.DataFrame = {
    // Simulate loading data from various sources
    import spark.implicits._

    // Create sample data for demonstration
    val sampleData = Seq(
      (1.0, 2.0, 3.0, 4.0, 0.0),
      (2.0, 3.0, 4.0, 5.0, 1.0),
      (3.0, 4.0, 5.0, 6.0, 0.0),
      (4.0, 5.0, 6.0, 7.0, 1.0),
      (5.0, 6.0, 7.0, 8.0, 0.0)
    )

    sampleData.toDF("feature1", "feature2", "feature3", "feature4", "label")
  }
}

class DataProcessor(spark: SparkSession, config: com.typesafe.config.Config) {
  def processData(data: org.apache.spark.sql.DataFrame): org.apache.spark.sql.DataFrame = {
    // Basic data cleaning and preprocessing
    data.na.drop()
       .filter(col("feature1") > 0)
       .withColumn("feature_sum", col("feature1") + col("feature2") + col("feature3") + col("feature4"))
  }

  def performEDA(data: org.apache.spark.sql.DataFrame): org.apache.spark.sql.DataFrame = {
    // Simple exploratory data analysis
    data.describe()
  }
}

class MLPipeline(spark: SparkSession, config: com.typesafe.config.Config) {
  def trainAndPredict(data: org.apache.spark.sql.DataFrame): (org.apache.spark.ml.PipelineModel, org.apache.spark.sql.DataFrame) = {
    // Prepare features
    val featureCols = Array("feature1", "feature2", "feature3", "feature4", "feature_sum")
    val assembler = new VectorAssembler()
      .setInputCols(featureCols)
      .setOutputCol("features")

    // Scale features
    val scaler = new StandardScaler()
      .setInputCol("features")
      .setOutputCol("scaledFeatures")

    // Create classifier
    val classifier = new RandomForestClassifier()
      .setLabelCol("label")
      .setFeaturesCol("scaledFeatures")
      .setNumTrees(10)

    // Create pipeline
    val pipeline = new Pipeline()
      .setStages(Array(assembler, scaler, classifier))

    // Split data
    val Array(trainingData, testData) = data.randomSplit(Array(0.8, 0.2), seed = 42)

    // Train model
    val model = pipeline.fit(trainingData)

    // Make predictions
    val predictions = model.transform(testData)

    (model, predictions)
  }
}

class DataWriter(spark: SparkSession, config: com.typesafe.config.Config) {
  def saveResults(data: org.apache.spark.sql.DataFrame, name: String): Unit = {
    data.write
      .mode("overwrite")
      .parquet(s"output/$name")
    println(s"💾 Results saved to output/$name")
  }

  def saveModel(model: org.apache.spark.ml.PipelineModel, name: String): Unit = {
    model.write.overwrite().save(s"models/$name")
    println(s"💾 Model saved to models/$name")
  }
}