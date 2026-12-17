/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

// scalastyle:off println
package org.apache.spark.examples.sql.hive

import java.net.URI
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths, StandardCopyOption}
import java.util.{LinkedHashMap => JLinkedHashMap}

import scala.jdk.CollectionConverters._

import com.fasterxml.jackson.databind.ObjectMapper

// $example on:spark_hive_delta$
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.functions._
// $example off:spark_hive_delta$

/**
 * Delta Lake version of SparkHiveExample for Azure Databricks (pilot).
 *
 * Parameters (placeholders are substituted with simple identifiers):
 *   --input /Volumes/<catalog>/<pilot_schema>/<volume>/kv1.txt
 *   --table <catalog>.<pilot_schema>.pilot_src
 *   --bigints-location <absolute path or URI>   optional, location of the external table
 *                           pilot_bigints, default <spark.sql.warehouse.dir>/pilot_bigints_data
 *   --output-dir <dir>      optional, writes complete outputs as JSON
 *   --volumes-root <dir>    optional, default /Volumes, for local test runs only
 *
 * The input is a full snapshot. Each run replaces pilot_src with exactly the file's rows,
 * repeated rows included. pilot_records, pilot_bigints and pilot_part, in the same schema,
 * take the place of the original's hive_records, hive_bigints and hive_part_tbl, and each run
 * replaces their rows too. Count, filter and join results stay in the session.
 */
object SparkHiveDeltaExample {

  // $example on:spark_hive_delta$
  case class Record(key: Int, value: String)
  // $example off:spark_hive_delta$

  case class Args(
      input: String,
      catalog: String,
      schema: String,
      bigintsLocation: Option[String],
      outputDir: Option[String]) {
    def table(name: String): String = s"$catalog.$schema.$name"
    def quoted(name: String): String = s"`$catalog`.`$schema`.`$name`"
  }

  private val Ident = "[A-Za-z_][A-Za-z0-9_]*"
  private val InputRe = s"/Volumes/($Ident)/($Ident)/($Ident)/kv1\\.txt".r
  private val TableRe = s"($Ident)\\.($Ident)\\.pilot_src".r
  // The location is placed in a SQL string literal, so quotes, backslashes and whitespace
  // are not accepted.
  private val LocationRe = """(?:[A-Za-z][A-Za-z0-9+.-]*:)?/[^'\\\s]*""".r
  private val LocationRule = "--bigints-location must be an absolute path or a URI with an " +
    "absolute path, without quotes, backslashes or whitespace"
  private val Sep = "\u0001"
  // Hive's default text format reads a field of exactly \N as NULL.
  private val HiveNull = "\\N"
  // Java regex: optional minus and ASCII digits to the true end of the text. Spark's cast
  // would also accept whitespace around the digits, which Hive reads as a NULL key.
  private val KeyTextRe = """\A-?[0-9]+\z"""
  private val OutputFile = "spark_hive_delta_output.json"
  private val Usage =
    "usage: SparkHiveDeltaExample --input INPUT --table TABLE [--bigints-location LOCATION] " +
      "[--output-dir OUTPUT_DIR] [--volumes-root VOLUMES_ROOT]"
  private val Options =
    Set("--input", "--table", "--bigints-location", "--output-dir", "--volumes-root")

  private def usageError(message: String): Nothing = {
    System.err.println(Usage)
    System.err.println(s"SparkHiveDeltaExample: error: $message")
    sys.exit(2)
  }

  private def parseArgs(argv: Array[String]): Args = {
    val passed = scala.collection.mutable.Map[String, String]()
    var i = 0
    while (i < argv.length) {
      val name = argv(i)
      if (!Options.contains(name)) usageError(s"unrecognized argument: $name")
      if (i + 1 >= argv.length || argv(i + 1).startsWith("--")) {
        usageError(s"argument $name: expected one argument")
      }
      passed(name) = argv(i + 1)
      i += 2
    }
    def required(name: String): String =
      passed.getOrElse(name, usageError(s"the following argument is required: $name"))
    val input = required("--input")
    val table = required("--table")
    val bigintsLocation = passed.get("--bigints-location")
    val volumesRoot = passed.getOrElse("--volumes-root", "/Volumes")
    val (inCatalog, inSchema, volume) = input match {
      case InputRe(c, s, v) => (c, s, v)
      case _ => usageError("--input must be /Volumes/<catalog>/<pilot_schema>/<volume>/kv1.txt " +
        "with simple identifiers")
    }
    val (catalog, schema) = table match {
      case TableRe(c, s) => (c, s)
      case _ => usageError("--table must be <catalog>.<pilot_schema>.pilot_src " +
        "with simple identifiers")
    }
    if ((inCatalog, inSchema) != ((catalog, schema))) {
      usageError("--input and --table must use the same <catalog>.<pilot_schema>")
    }
    if (!Paths.get(volumesRoot).isAbsolute) usageError("--volumes-root must be an absolute path")
    if (bigintsLocation.exists(loc => !LocationRe.matches(loc))) usageError(LocationRule)
    val readPath = Paths.get(volumesRoot, inCatalog, inSchema, volume, "kv1.txt").toString
    Args(readPath, catalog, schema, bigintsLocation, passed.get("--output-dir"))
  }

  // $example on:spark_hive_delta$
  /** Parses the text file as Hive's text format did: LF lines, 0x01 fields. */
  def loadSnapshot(spark: SparkSession, path: String): (DataFrame, Long) = {
    val lines = spark.read.option("lineSep", "\n").text(path)
    val parts = split(col("value"), Sep, -1)
    val fields = lines.select(
      size(parts).as("n_fields"),
      parts.getItem(0).as("key_text"),
      when(size(parts) === 2, parts.getItem(1)).as("value_text"),
      col("value").as("line"))
    // try_cast gives NULL for an out-of-range key under ANSI mode too, and a key that is
    // not plain digits is NULL here, so the NULL key check below rejects both.
    val key = when(col("key_text").rlike(KeyTextRe), expr("try_cast(key_text AS INT)")).as("key")
    val value = when(col("value_text") =!= lit(HiveNull), col("value_text")).as("value")
    val parsed = fields.select(col("n_fields"), key, value, col("line"))
    val stats = parsed.agg(
      count(lit(1)).as("rows"),
      coalesce(sum(octet_length(col("line"))), lit(0L)).as("line_bytes"),
      sum(when(col("n_fields") =!= 2, 1).otherwise(0)).as("bad_sep"),
      sum(when(col("n_fields") === 2 && col("key").isNull, 1).otherwise(0)).as("null_keys"),
      sum(when(instr(col("line"), "\r") > 0, 1).otherwise(0)).as("cr_rows"),
      // The text reader keeps raw bytes, but split() turns each invalid UTF-8 byte into
      // U+FFFD, while Hive stores the raw bytes. Such files are refused.
      sum(when(!is_valid_utf8(col("line")), 1).otherwise(0)).as("bad_utf8")).head()
    // File size from metadata only; the file content is not read by this query. The
    // binaryFile source lists no row for a file of zero bytes.
    val fileBytes = spark.read.format("binaryFile").load(path).select("length").collect()
      .headOption.map(_.getLong(0)).getOrElse(0L)
    val rows = stats.getAs[Long]("rows")
    if (fileBytes == 0 || rows == 0) throw new IllegalArgumentException("input file is empty")
    // Every row ends with an LF, except that the last row may have none (Hive reads such
    // a final line too). So the file size is line bytes + rows, or one less than that.
    val lineBytes = stats.getAs[Long]("line_bytes")
    val missingFinalLf = lineBytes + rows - fileBytes
    if (missingFinalLf != 0 && missingFinalLf != 1) {
      throw new IllegalArgumentException(s"row count $rows does not match the file's lines: " +
        s"$lineBytes line bytes + $rows LF - $fileBytes file bytes = $missingFinalLf, " +
        "expected 0 or 1 (final LF missing)")
    }
    def failIf(column: String, message: String): Unit = {
      val n = stats.getAs[Long](column)
      if (n != 0) throw new IllegalArgumentException(s"$n row(s) $message")
    }
    failIf("bad_utf8", "contain bytes that are not valid UTF-8")
    failIf("cr_rows", "contain a CR byte, line endings are ambiguous")
    failIf("bad_sep", "without exactly one 0x01 separator")
    failIf("null_keys", "with a NULL or non-integer key")
    val snapshot = parsed.select(
      col("key").cast("int").as("key"),
      col("value").cast("string").as("value"))
    (snapshot, rows)
  }

  /** A Delta overwrite by name accepts a table with extra columns, so check each table. */
  def checkTable(
      spark: SparkSession,
      table: String,
      columns: Seq[(String, String)],
      partitionColumns: Seq[String],
      location: Option[String] = None): Unit = {
    val found = spark.table(table).schema.fields.toSeq.map(f => (f.name, f.dataType.simpleString))
    if (found != columns) {
      throw new IllegalArgumentException(
        s"$table must have exactly ${columns.mkString(", ")}, found ${found.mkString(", ")}")
    }
    val detail = spark.sql(s"DESCRIBE DETAIL $table").head()
    val format = detail.getAs[String]("format")
    if (format != "delta") {
      throw new IllegalArgumentException(s"$table must be a Delta table, found $format")
    }
    val foundParts = detail.getAs[scala.collection.Seq[String]]("partitionColumns").toList
    if (foundParts != partitionColumns) {
      throw new IllegalArgumentException(s"$table must be partitioned by " +
        s"[${partitionColumns.mkString(", ")}], found [${foundParts.mkString(", ")}]")
    }
    location.foreach { wanted =>
      // Delta reports a qualified URI. A location given without a scheme is compared by path.
      val actual = detail.getAs[String]("location")
      val wantedUri = new URI(wanted)
      val actualUri = new URI(actual)
      val same = if (wantedUri.getScheme == null) {
        actualUri.getPath.stripSuffix("/") == wantedUri.getPath.stripSuffix("/")
      } else {
        actual.stripSuffix("/") == wanted.stripSuffix("/")
      }
      if (!same) {
        throw new IllegalArgumentException(s"$table must be at $wanted, found $actual")
      }
    }
  }

  def checkCount(spark: SparkSession, table: String, expected: Long): Long = {
    val saved = spark.sql(s"SELECT COUNT(*) AS n FROM $table").head().getLong(0)
    if (saved != expected) {
      throw new IllegalArgumentException(
        s"$table holds $saved rows after overwrite, expected $expected")
    }
    saved
  }
  // $example off:spark_hive_delta$

  private val mapper = new ObjectMapper()

  private def asLists(rows: Array[Row]): java.util.List[java.util.List[Any]] =
    rows.toSeq.map(_.toSeq.asJava).asJava

  private def history(spark: SparkSession, table: String): java.util.List[AnyRef] =
    spark.sql(s"DESCRIBE HISTORY $table").toJSON.collect().toSeq
      .map(j => mapper.readTree(j): AnyRef).asJava

  private def tableOutputs(
      spark: SparkSession,
      table: String,
      query: String): JLinkedHashMap[String, AnyRef] = {
    val out = new JLinkedHashMap[String, AnyRef]()
    val rows = spark.sql(query).collect()
    out.put("table", table)
    out.put("count", Long.box(rows.length.toLong))
    out.put("rows", asLists(rows))
    out.put("history", history(spark, table))
    out
  }

  private def writeOutputs(outputDir: String, outputs: JLinkedHashMap[String, AnyRef]): Unit = {
    val dir = Paths.get(outputDir)
    Files.createDirectories(dir)
    val path = dir.resolve(OutputFile)
    val tmp = dir.resolve(OutputFile + ".tmp")
    Files.write(tmp, (mapper.writeValueAsString(outputs) + "\n").getBytes(StandardCharsets.UTF_8))
    Files.move(tmp, path, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE)
    println(s"Wrote complete outputs to $path")
  }

  def main(argv: Array[String]): Unit = {
    val args = parseArgs(argv)
    val src = args.quoted("pilot_src")
    val records = args.quoted("pilot_records")
    val bigints = args.quoted("pilot_bigints")
    val part = args.quoted("pilot_part")

    // $example on:spark_hive_delta$
    val spark = SparkSession
      .builder()
      .appName("Spark Hive to Delta Example")
      .getOrCreate()
    // $example off:spark_hive_delta$

    // The original wrote a fixed /tmp/parquet_data. The default here stays under the
    // warehouse folder of this session.
    val bigintsLocation = args.bigintsLocation.getOrElse(
      spark.conf.get("spark.sql.warehouse.dir").stripSuffix("/") + "/pilot_bigints_data")
    if (!LocationRe.matches(bigintsLocation)) {
      throw new IllegalArgumentException(s"$LocationRule, found $bigintsLocation")
    }

    // $example on:spark_hive_delta$

    import spark.implicits._
    import spark.sql

    // The whole file is read and checked before any table changes.
    val (snapshot, expectedRows) = loadSnapshot(spark, args.input)

    sql(s"CREATE TABLE IF NOT EXISTS $src (key INT, value STRING) USING delta")
    sql(s"CREATE TABLE IF NOT EXISTS $records (key INT, value STRING) USING delta")
    sql(s"CREATE TABLE IF NOT EXISTS $bigints (id BIGINT) USING delta " +
      s"LOCATION '$bigintsLocation'")
    sql(s"CREATE TABLE IF NOT EXISTS $part (value STRING, key INT) USING delta " +
      "PARTITIONED BY (key)")
    val keyValue = Seq("key" -> "int", "value" -> "string")
    checkTable(spark, src, keyValue, Nil)
    checkTable(spark, records, keyValue, Nil)
    checkTable(spark, bigints, Seq("id" -> "bigint"), Nil, Some(bigintsLocation))
    checkTable(spark, part, Seq("value" -> "string", "key" -> "int"), Seq("key"))

    // Data-only overwrite: replaces every row atomically and keeps the table definition.
    // No append and no key-based upsert.
    snapshot.writeTo(src).overwrite(lit(true))
    val saved = checkCount(spark, src, expectedRows)

    sql(s"SELECT * FROM $src").show()

    sql(s"SELECT COUNT(*) FROM $src").show()

    val sqlDF = sql(s"SELECT key, value FROM $src WHERE key < 10 ORDER BY key")
    // getString gives null for a NULL value.
    val stringsDS = sqlDF.map(row => s"Key: ${row.getInt(0)}, Value: ${row.getString(1)}")
    stringsDS.show()

    val recordsDF = spark.createDataFrame((1 to 100).map(i => Record(i, s"val_$i")))
    recordsDF.createOrReplaceTempView("records")

    val joinDF = sql(s"SELECT * FROM records r JOIN $src s ON r.key = s.key")
    joinDF.show()

    // A managed Delta table takes the place of the Hive managed Parquet table.
    val df = spark.table(src)
    df.writeTo(records).overwrite(lit(true))
    checkCount(spark, records, expectedRows)
    sql(s"SELECT * FROM $records").show()

    // An external Delta table at --bigints-location takes the place of the Hive external
    // Parquet table.
    spark.range(10).writeTo(bigints).overwrite(lit(true))
    checkCount(spark, bigints, 10)
    sql(s"SELECT * FROM $bigints").show()

    // A Delta table partitioned by key takes the place of the Hive partitioned table.
    // The partition column key stays last, as in the Hive table.
    df.select("value", "key").writeTo(part).overwrite(lit(true))
    checkCount(spark, part, expectedRows)
    sql(s"SELECT * FROM $part").show()
    // $example off:spark_hive_delta$

    args.outputDir.foreach { dir =>
      val filtered = sqlDF.collect()
      val outputs = new JLinkedHashMap[String, AnyRef]()
      outputs.put("table", args.table("pilot_src"))
      outputs.put("rows", asLists(sql(s"SELECT key, value FROM $src").collect()))
      outputs.put("count", Long.box(saved))
      outputs.put("frequencies",
        asLists(sql(s"SELECT key, COUNT(*) AS n FROM $src GROUP BY key ORDER BY key").collect()))
      outputs.put("filtered", asLists(filtered))
      outputs.put("printed", filtered.toSeq
        .map(row => s"Key: ${row.getInt(0)}, Value: ${row.getString(1)}").asJava)
      outputs.put("joined", asLists(joinDF.collect()))
      outputs.put("history", history(spark, src))
      val extra = new JLinkedHashMap[String, AnyRef]()
      extra.put("pilot_records",
        tableOutputs(spark, records, s"SELECT key, value FROM $records"))
      val bigintsOut = tableOutputs(spark, bigints, s"SELECT id FROM $bigints ORDER BY id")
      bigintsOut.put("location",
        sql(s"DESCRIBE DETAIL $bigints").head().getAs[String]("location"))
      extra.put("pilot_bigints", bigintsOut)
      val partOut = tableOutputs(spark, part, s"SELECT value, key FROM $part")
      val partDetail = sql(s"DESCRIBE DETAIL $part").head()
      partOut.put("partition_columns",
        partDetail.getAs[scala.collection.Seq[String]]("partitionColumns").toList.asJava)
      extra.put("pilot_part", partOut)
      outputs.put("extra_tables", extra)
      writeOutputs(dir, outputs)
    }

    spark.stop()
  }
}
// scalastyle:on println
