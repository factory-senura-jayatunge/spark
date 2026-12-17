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
package org.apache.spark.examples.sql.hive;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

// $example on:spark_hive_delta$
import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;

import org.apache.spark.api.java.function.MapFunction;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.StructField;
import static org.apache.spark.sql.functions.*;
// $example off:spark_hive_delta$

/**
 * Delta Lake version of JavaSparkHiveExample for Azure Databricks (pilot).
 *
 * Parameters (placeholders are substituted with simple identifiers):
 *   --input /Volumes/&lt;catalog&gt;/&lt;pilot_schema&gt;/&lt;volume&gt;/kv1.txt
 *   --table &lt;catalog&gt;.&lt;pilot_schema&gt;.pilot_src
 *   --output-dir &lt;dir&gt;      optional, writes complete outputs as JSON
 *   --volumes-root &lt;dir&gt;    optional, default /Volumes, for local test runs only
 *
 * The input is a full snapshot. Each run replaces pilot_src with exactly the file's rows,
 * repeated rows included. Count, filter and join results stay in the session.
 */
public class JavaSparkHiveDeltaExample {

  // $example on:spark_hive_delta$
  public static class Record implements Serializable {
    private int key;
    private String value;

    public int getKey() {
      return key;
    }

    public void setKey(int key) {
      this.key = key;
    }

    public String getValue() {
      return value;
    }

    public void setValue(String value) {
      this.value = value;
    }
  }
  // $example off:spark_hive_delta$

  private static final String IDENT = "[A-Za-z_][A-Za-z0-9_]*";
  private static final Pattern INPUT_RE =
    Pattern.compile("/Volumes/(" + IDENT + ")/(" + IDENT + ")/(" + IDENT + ")/kv1\\.txt");
  private static final Pattern TABLE_RE =
    Pattern.compile("(" + IDENT + ")\\.(" + IDENT + ")\\.pilot_src");
  private static final String SEP = "\u0001";
  // Hive's default text format reads a field of exactly \N as NULL.
  private static final String HIVE_NULL = "\\N";
  // Java regex: optional minus and ASCII digits to the true end of the text. Spark's cast
  // would also accept whitespace around the digits, which Hive reads as a NULL key.
  private static final String KEY_TEXT_RE = "\\A-?[0-9]+\\z";
  private static final String OUTPUT_FILE = "java_spark_hive_delta_output.json";
  private static final String USAGE = "usage: JavaSparkHiveDeltaExample --input INPUT " +
    "--table TABLE [--output-dir OUTPUT_DIR] [--volumes-root VOLUMES_ROOT]";
  private static final Set<String> OPTIONS =
    Set.of("--input", "--table", "--output-dir", "--volumes-root");

  private static final class Args {
    final String input;
    final String table;
    final String outputDir;

    Args(String input, String table, String outputDir) {
      this.input = input;
      this.table = table;
      this.outputDir = outputDir;
    }
  }

  private static void usageError(String message) {
    System.err.println(USAGE);
    System.err.println("JavaSparkHiveDeltaExample: error: " + message);
    System.exit(2);
  }

  private static String required(Map<String, String> passed, String name) {
    String value = passed.get(name);
    if (value == null) {
      usageError("the following argument is required: " + name);
    }
    return value;
  }

  private static Args parseArgs(String[] argv) {
    Map<String, String> passed = new HashMap<>();
    for (int i = 0; i < argv.length; i += 2) {
      String name = argv[i];
      if (!OPTIONS.contains(name)) {
        usageError("unrecognized argument: " + name);
      }
      if (i + 1 >= argv.length || argv[i + 1].startsWith("--")) {
        usageError("argument " + name + ": expected one argument");
      }
      passed.put(name, argv[i + 1]);
    }
    String input = required(passed, "--input");
    String table = required(passed, "--table");
    String volumesRoot = passed.getOrDefault("--volumes-root", "/Volumes");
    Matcher in = INPUT_RE.matcher(input);
    if (!in.matches()) {
      usageError("--input must be /Volumes/<catalog>/<pilot_schema>/<volume>/kv1.txt " +
        "with simple identifiers");
    }
    Matcher tb = TABLE_RE.matcher(table);
    if (!tb.matches()) {
      usageError("--table must be <catalog>.<pilot_schema>.pilot_src with simple identifiers");
    }
    if (!in.group(1).equals(tb.group(1)) || !in.group(2).equals(tb.group(2))) {
      usageError("--input and --table must use the same <catalog>.<pilot_schema>");
    }
    if (!Paths.get(volumesRoot).isAbsolute()) {
      usageError("--volumes-root must be an absolute path");
    }
    String readPath =
      Paths.get(volumesRoot, in.group(1), in.group(2), in.group(3), "kv1.txt").toString();
    String src = "`" + tb.group(1) + "`.`" + tb.group(2) + "`.`pilot_src`";
    return new Args(readPath, src, passed.get("--output-dir"));
  }

  // $example on:spark_hive_delta$
  /** A checked snapshot of the input file and its row count. */
  public static final class Snapshot {
    public final Dataset<Row> rows;
    public final long count;

    Snapshot(Dataset<Row> rows, long count) {
      this.rows = rows;
      this.count = count;
    }
  }

  /** Parses the text file as Hive's text format did: LF lines, 0x01 fields. */
  public static Snapshot loadSnapshot(SparkSession spark, String path) {
    Dataset<Row> lines = spark.read().option("lineSep", "\n").text(path);
    Column parts = split(col("value"), SEP, -1);
    Dataset<Row> fields = lines.select(
      size(parts).as("n_fields"),
      parts.getItem(0).as("key_text"),
      when(size(parts).equalTo(2), parts.getItem(1)).as("value_text"),
      col("value").as("line"));
    // try_cast gives NULL for an out-of-range key under ANSI mode too, and a key that is
    // not plain digits is NULL here, so the NULL key check below rejects both.
    Column key = when(col("key_text").rlike(KEY_TEXT_RE), expr("try_cast(key_text AS INT)"))
      .as("key");
    Column value = when(col("value_text").notEqual(lit(HIVE_NULL)), col("value_text"))
      .as("value");
    Dataset<Row> parsed = fields.select(col("n_fields"), key, value, col("line"));
    Row stats = parsed.agg(
      count(lit(1)).as("rows"),
      coalesce(sum(octet_length(col("line"))), lit(0L)).as("line_bytes"),
      sum(when(col("n_fields").notEqual(2), 1).otherwise(0)).as("bad_sep"),
      sum(when(col("n_fields").equalTo(2).and(col("key").isNull()), 1).otherwise(0))
        .as("null_keys"),
      sum(when(instr(col("line"), "\r").gt(0), 1).otherwise(0)).as("cr_rows"),
      // The text reader keeps raw bytes, but split() turns each invalid UTF-8 byte into
      // U+FFFD, while Hive stores the raw bytes. Such files are refused.
      sum(when(not(is_valid_utf8(col("line"))), 1).otherwise(0)).as("bad_utf8")).head();
    // File size from metadata only; the file content is not read by this query. The
    // binaryFile source lists no row for a file of zero bytes.
    List<Row> sizes =
      spark.read().format("binaryFile").load(path).select("length").collectAsList();
    long fileBytes = sizes.isEmpty() ? 0L : sizes.get(0).getLong(0);
    long rows = stats.<Long>getAs("rows");
    if (fileBytes == 0 || rows == 0) {
      throw new IllegalArgumentException("input file is empty");
    }
    // Every row ends with an LF, except that the last row may have none (Hive reads such
    // a final line too). So the file size is line bytes + rows, or one less than that.
    long lineBytes = stats.<Long>getAs("line_bytes");
    long missingFinalLf = lineBytes + rows - fileBytes;
    if (missingFinalLf != 0 && missingFinalLf != 1) {
      throw new IllegalArgumentException("row count " + rows + " does not match the file's " +
        "lines: " + lineBytes + " line bytes + " + rows + " LF - " + fileBytes +
        " file bytes = " + missingFinalLf + ", expected 0 or 1 (final LF missing)");
    }
    failIf(stats, "bad_utf8", "contain bytes that are not valid UTF-8");
    failIf(stats, "cr_rows", "contain a CR byte, line endings are ambiguous");
    failIf(stats, "bad_sep", "without exactly one 0x01 separator");
    failIf(stats, "null_keys", "with a NULL or non-integer key");
    Dataset<Row> snapshot = parsed.select(
      col("key").cast("int").as("key"),
      col("value").cast("string").as("value"));
    return new Snapshot(snapshot, rows);
  }

  private static void failIf(Row stats, String column, String message) {
    long n = stats.<Long>getAs(column);
    if (n != 0) {
      throw new IllegalArgumentException(n + " row(s) " + message);
    }
  }

  /** A Delta overwrite by name accepts a table with extra columns, so check the table. */
  public static void checkTable(SparkSession spark, String table) {
    List<String> found = new ArrayList<>();
    for (StructField f : spark.table(table).schema().fields()) {
      found.add(f.name() + " " + f.dataType().simpleString());
    }
    if (!found.equals(Arrays.asList("key int", "value string"))) {
      throw new IllegalArgumentException(
        table + " must have exactly (key INT, value STRING), found " + found);
    }
    Row detail = spark.sql("DESCRIBE DETAIL " + table).head();
    String format = detail.<String>getAs("format");
    if (!"delta".equals(format)) {
      throw new IllegalArgumentException(table + " must be a Delta table, found " + format);
    }
  }
  // $example off:spark_hive_delta$

  private static final ObjectMapper MAPPER = new ObjectMapper();

  private static List<List<Object>> asLists(List<Row> rows) {
    List<List<Object>> out = new ArrayList<>();
    for (Row row : rows) {
      List<Object> values = new ArrayList<>();
      for (int i = 0; i < row.size(); i++) {
        values.add(row.get(i));
      }
      out.add(values);
    }
    return out;
  }

  private static void writeOutputs(String outputDir, Map<String, Object> outputs)
      throws IOException {
    Path dir = Paths.get(outputDir);
    Files.createDirectories(dir);
    Path path = dir.resolve(OUTPUT_FILE);
    Path tmp = dir.resolve(OUTPUT_FILE + ".tmp");
    Files.write(tmp, (MAPPER.writeValueAsString(outputs) + "\n")
      .getBytes(StandardCharsets.UTF_8));
    Files.move(tmp, path, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
    System.out.println("Wrote complete outputs to " + path);
  }

  public static void main(String[] argv) throws Exception {
    Args args = parseArgs(argv);
    String src = args.table;

    // $example on:spark_hive_delta$
    SparkSession spark = SparkSession
      .builder()
      .appName("Java Spark Hive to Delta Example")
      .getOrCreate();

    // The whole file is read and checked before the table changes.
    Snapshot snapshot = loadSnapshot(spark, args.input);

    spark.sql("CREATE TABLE IF NOT EXISTS " + src + " (key INT, value STRING) USING delta");
    checkTable(spark, src);
    // Data-only overwrite: replaces every row atomically and keeps the table definition.
    // No append and no key-based upsert.
    snapshot.rows.writeTo(src).overwrite(lit(true));

    long saved = spark.sql("SELECT COUNT(*) AS n FROM " + src).head().getLong(0);
    if (saved != snapshot.count) {
      throw new IllegalArgumentException(
        src + " holds " + saved + " rows after overwrite, expected " + snapshot.count);
    }

    spark.sql("SELECT * FROM " + src).show();

    spark.sql("SELECT COUNT(*) FROM " + src).show();

    Dataset<Row> sqlDF =
      spark.sql("SELECT key, value FROM " + src + " WHERE key < 10 ORDER BY key");

    Dataset<String> stringsDS = sqlDF.map(
        (MapFunction<Row, String>) row -> "Key: " + row.get(0) + ", Value: " + row.get(1),
        Encoders.STRING());
    stringsDS.show();

    List<Record> records = new ArrayList<>();
    for (int key = 1; key < 100; key++) {
      Record record = new Record();
      record.setKey(key);
      record.setValue("val_" + key);
      records.add(record);
    }
    Dataset<Row> recordsDF = spark.createDataFrame(records, Record.class);
    recordsDF.createOrReplaceTempView("records");

    Dataset<Row> joinDF =
      spark.sql("SELECT * FROM records r JOIN " + src + " s ON r.key = s.key");
    joinDF.show();
    // $example off:spark_hive_delta$

    if (args.outputDir != null) {
      List<Row> filtered = sqlDF.collectAsList();
      List<String> printed = new ArrayList<>();
      for (Row row : filtered) {
        printed.add("Key: " + row.get(0) + ", Value: " + row.get(1));
      }
      List<JsonNode> history = new ArrayList<>();
      for (String json : spark.sql("DESCRIBE HISTORY " + src).toJSON().collectAsList()) {
        history.add(MAPPER.readTree(json));
      }
      Map<String, Object> outputs = new LinkedHashMap<>();
      outputs.put("table", src.replace("`", ""));
      outputs.put("rows", asLists(spark.sql("SELECT key, value FROM " + src).collectAsList()));
      outputs.put("count", saved);
      outputs.put("frequencies", asLists(spark.sql(
        "SELECT key, COUNT(*) AS n FROM " + src + " GROUP BY key ORDER BY key").collectAsList()));
      outputs.put("filtered", asLists(filtered));
      outputs.put("printed", printed);
      outputs.put("joined", asLists(joinDF.collectAsList()));
      outputs.put("history", history);
      writeOutputs(args.outputDir, outputs);
    }

    spark.stop();
  }
}
