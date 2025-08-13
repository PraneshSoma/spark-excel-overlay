
package com.thd.excel

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

/**
 * Minimal overlay features built on top of com.crealytics:spark-excel:
 *  - Header normalization (snake_case or lowerCamel)
 *  - Empty cell policy (empty as null or default)
 */
object ExcelIngestApp {

  case class Options(
    inputPath: String,
    sheetName: Option[String] = None,
    headerNormalization: Option[String] = Some("snake_case"), // snake_case | lowerCamel | none
    emptyCellPolicy: Option[String] = Some("asNull"),         // asNull | default:<value>
    inferSchema: Boolean = true,
    dataAddress: Option[String] = None,                       // e.g., "'Sheet1'!A1"
    maxRowsInMemory: Option[Int] = None
  )

  def main(args: Array[String]): Unit = {
    if (args.length < 1) {
      System.err.println("Usage: ExcelIngestApp <excel-path> [--sheet Sheet1] [--header snake_case|lowerCamel|none] [--empty asNull|default:<v>]")
      System.exit(1)
    }

    val parsed = parseArgs(args.toList)
    val spark = SparkSession.builder().appName("spark-excel-overlay").getOrCreate()

    val reader = spark.read
      .format("com.crealytics.spark.excel")
      .option("header", "true")
      .option("inferSchema", parsed.inferSchema.toString)

    val withSheet  = parsed.sheetName.map(s => reader.option("sheetName", s)).getOrElse(reader)
    val withAddr   = parsed.dataAddress.map(a => withSheet.option("dataAddress", a)).getOrElse(withSheet)
    val withMemory = parsed.maxRowsInMemory.map(m => withAddr.option("maxRowsInMemory", m)).getOrElse(withAddr)

    val df0 = withMemory.load(parsed.inputPath)

    val df1 = applyHeaderNormalization(df0, parsed.headerNormalization.getOrElse("snake_case"))
    val df2 = applyEmptyCellPolicy(df1, parsed.emptyCellPolicy.getOrElse("asNull"))

    df2.show(20, truncate=false)

    spark.stop()
  }

  private def parseArgs(args: List[String]): Options = {
    def loop(rest: List[String], acc: Options): Options = rest match {
      case Nil => acc
      case "--sheet" :: s :: xs => loop(xs, acc.copy(sheetName = Some(s)))
      case "--header" :: h :: xs => loop(xs, acc.copy(headerNormalization = Some(h)))
      case "--empty" :: e :: xs => loop(xs, acc.copy(emptyCellPolicy = Some(e)))
      case "--addr"  :: a :: xs => loop(xs, acc.copy(dataAddress = Some(a)))
      case "--maxRowsInMemory" :: m :: xs => loop(xs, acc.copy(maxRowsInMemory = Some(m.toInt)))
      case p :: xs if !p.startswith("--") and acc.inputPath.isEmpty => loop(xs, acc.copy(inputPath = p))
      case _ :: xs => loop(xs, acc)
    }
    loop(args, Options(inputPath = ""))
  }

  /** Normalize column names based on strategy. */
  def applyHeaderNormalization(df: DataFrame, strategy: String): DataFrame = {
    val rename: String => String = strategy match {
      case "lowerCamel" =>
        (s: String) => {
          val parts = s.trim.replaceAll("[^A-Za-z0-9]+", " ").split("\s+").toList
          parts match {
            case Nil => s
            case h :: t => h.toLowerCase + t.map(w => w.toLowerCase.capitalize).mkString
          }
        }
      case "none" => (s: String) => s
      case _ /* snake_case */ =>
        (s: String) => s.trim
          .replaceAll("[^A-Za-z0-9]+", "_")
          .replaceAll("_+", "_")
          .stripPrefix("_").stripSuffix("_")
          .toLowerCase
    }

    df.columns.foldLeft(df) { case (acc, c) =>
      acc.withColumnRenamed(c, rename(c))
    }
  }

  /** Apply empty cell policy: empty strings -> null OR default value. */
  def applyEmptyCellPolicy(df: DataFrame, policy: String): DataFrame = {
    val (mode, defaultOpt) = if (policy.startsWith("default:")) ("default", Some(policy.stripPrefix("default:"))) else (policy, None)
    mode match {
      case "asNull" =>
        df.columns.foldLeft(df) { case (acc, c) => acc.withColumn(c, when(trim(col(c)) === lit(""), lit(null)).otherwise(col(c))) }
      case "default" =>
        val defaultVal = defaultOpt.getOrElse("")
        df.columns.foldLeft(df) { case (acc, c) => acc.withColumn(c, when(trim(col(c)) === lit(""), lit(defaultVal)).otherwise(col(c))) }
      case _ => df
    }
  }
}
