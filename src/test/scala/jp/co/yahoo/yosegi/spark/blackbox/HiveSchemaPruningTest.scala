/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 * <p/>
 * http://www.apache.org/licenses/LICENSE-2.0
 * <p/>
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package jp.co.yahoo.yosegi.spark.blackbox

import jp.co.yahoo.yosegi.spark.{YosegiFileFormat, YosegiSparkSessionExtensions}

import java.io.File
import java.nio.file.Files
import java.util.concurrent.{ConcurrentHashMap, ConcurrentLinkedQueue, CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicLong
import scala.collection.JavaConverters._
import org.apache.spark.scheduler.{SparkListener, SparkListenerEvent, SparkListenerJobEnd, SparkListenerTaskEnd}
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.catalyst.analysis.NamedRelation
import org.apache.spark.sql.catalyst.catalog.HiveTableRelation
import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.catalyst.plans.logical.{AppendData, CreateTableAsSelect, LeafNode, LogicalPlan, ReplaceTableAsSelect, TableSpec, UnaryCommand}
import org.apache.spark.sql.execution.FileSourceScanExec
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.execution.ui.{SparkListenerSQLExecutionEnd, SparkListenerSQLExecutionStart}
import org.apache.spark.sql.hive.execution.InsertIntoHiveTable
import org.apache.spark.sql.types._
import org.apache.spark.sql.yosegi.{ConvertYosegiHiveTables, SparkListenerBusTestHelper}
import org.junit.jupiter.api._
import org.junit.jupiter.api.Assertions._

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class HiveSchemaPruningTest {
  private var spark: SparkSession = _
  private var root: File = _
  private val format = "jp.co.yahoo.yosegi.spark.YosegiFileFormat"
  private val schema = StructType(Seq(
    StructField("record_id", LongType),
    StructField("req", StructType(Seq(StructField("unused", StringType), StructField("id", LongType)))),
    StructField("usr", StructType(Seq(StructField("gender", StringType), StructField("age", IntegerType)))),
    StructField("arr", ArrayType(StructType(Seq(StructField("x", IntegerType), StructField("y", StringType))))),
    StructField("mapping", MapType(StringType, StructType(Seq(StructField("x", IntegerType), StructField("y", StringType))))),
    StructField("unused", StringType)))

  @BeforeAll def setup(): Unit = {
    root = Files.createTempDirectory("yosegi-sql-test").toFile
    spark = SparkSession.builder().master("local[2]").appName("Yosegi Hive schema pruning test")
      .config("spark.ui.enabled", "false")
      .config("spark.driver.host", "127.0.0.1")
      .config("spark.sql.shuffle.partitions", "2")
      .config("spark.sql.adaptive.enabled", "false")
      .config("spark.sql.warehouse.dir", new File(root, "warehouse").toURI.toString)
      .config("spark.hadoop.javax.jdo.option.ConnectionURL",
        "jdbc:derby:;databaseName=" + new File(root, "metastore").getPath + ";create=true")
      .config("spark.sql.extensions", classOf[YosegiSparkSessionExtensions].getName)
      .enableHiveSupport().getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    val rows = Seq(
      Row(1L, Row("a", 10L), Row("f", 20), Seq(Row(1, "a")), Map("k" -> Row(2, "b")), "large"),
      Row(2L, Row("b", 11L), Row("m", 30), Seq.empty[Row], Map.empty[String, Row], "large"),
      Row(3L, null, null, null, null, "large"),
      Row(4L, Row("only-unused", null), Row(null, 40), Seq(Row(null, "c")), Map("k" -> Row(null, "d")), "large"))
    val data = spark.createDataFrame(spark.sparkContext.parallelize(rows, 1), schema)
    val path = new File(root, "data").toURI.toString
    data.write.format(format).save(path)
    createHiveTable("events", schema.toDDL, path)
    createHiveTable("partitioned", schema.toDDL, new File(root, "partitions").toURI.toString,
      "PARTITIONED BY (day STRING)")
    // Metastore locations and values, rather than directory names, are authoritative.
    spark.sql(s"ALTER TABLE partitioned ADD PARTITION (day='2026-11-01') LOCATION '$path'")
    val other = new File(root, "outside-table-root").toURI.toString
    data.filter("record_id = 2").write.format(format).save(other)
    spark.sql(s"ALTER TABLE partitioned ADD PARTITION (day='2026-11-02') LOCATION '$other'")
  }

  @AfterAll def stop(): Unit = if (spark != null) {
    spark.stop()
    SparkSession.clearActiveSession()
    SparkSession.clearDefaultSession()
  }

  private def createHiveTable(name: String, ddl: String, path: String, partition: String = ""): Unit =
    spark.sql(s"""CREATE EXTERNAL TABLE $name ($ddl) $partition
      ROW FORMAT SERDE 'jp.co.yahoo.yosegi.hive.YosegiSerde'
      STORED AS INPUTFORMAT 'jp.co.yahoo.yosegi.hive.io.YosegiHiveLineInputFormat'
      OUTPUTFORMAT 'jp.co.yahoo.yosegi.hive.io.YosegiHiveParserOutputFormat'
      LOCATION '$path'""")

  private def query(sql: String, enabled: Boolean = true): DataFrame = {
    spark.conf.set("spark.sql.yosegi.enabled", enabled.toString)
    spark.sql(sql)
  }
  private def scans(df: DataFrame): Seq[FileSourceScanExec] =
    df.queryExecution.executedPlan.collect { case s: FileSourceScanExec => s }
  private def capturePhysicalPlans(block: => Unit): String = {
    val plans = new ConcurrentLinkedQueue[String]()
    val inFlight = ConcurrentHashMap.newKeySet[Long]()
    val listener = new SparkListener {
      override def onOtherEvent(event: SparkListenerEvent): Unit = event match {
        case start: SparkListenerSQLExecutionStart =>
          inFlight.add(start.executionId)
          plans.add(start.physicalPlanDescription)
        case end: SparkListenerSQLExecutionEnd =>
          inFlight.remove(end.executionId)
        case _ =>
      }
    }
    SparkListenerBusTestHelper.waitUntilEmpty(spark)
    spark.sparkContext.addSparkListener(listener)
    try {
      block
      SparkListenerBusTestHelper.waitUntilEmpty(spark)
      assertTrue(inFlight.isEmpty, s"Unfinished SQL executions: $inFlight")
      plans.asScala.mkString("\n")
    } finally spark.sparkContext.removeSparkListener(listener)
  }
  private def sameAsHive(sql: String): DataFrame = {
    val expected = query(sql, false).collect().toSeq
    val df = query(sql)
    assertEquals(expected, df.collect().toSeq, sql)
    df
  }

  @Test def existingHiveSqlPrunesStructFields(): Unit = {
    val df = sameAsHive("SELECT req.id FROM events ORDER BY record_id")
    assertEquals(Seq(Row(10L), Row(11L), Row(null), Row(null)), df.collect().toSeq)
    assertEquals(1, scans(df).size)
    assertEquals("struct<record_id:bigint,req:struct<id:bigint>>", scans(df).head.requiredSchema.catalogString)
  }

  @Test def filterOnlyFieldsAreRead(): Unit = {
    val df = sameAsHive("SELECT req.id FROM events WHERE usr.age >= 30 ORDER BY record_id")
    val read = scans(df).head.requiredSchema.catalogString
    assertTrue(read.contains("usr:struct<age:int>"), read)
    assertFalse(read.contains("gender"), read)
    assertFalse(read.contains("unused"), read)
  }
  @Test def wholeStructSelectionPreservesAllChildren(): Unit = {
    val df = sameAsHive("SELECT req, req.id AS value FROM events ORDER BY record_id")
    assertTrue(scans(df).head.requiredSchema.catalogString.contains("req:struct<unused:string,id:bigint>"))
  }
  @Test def structNullnessAndNullChildrenMatchHive(): Unit = {
    sameAsHive("SELECT record_id, req.id, req IS NULL AS n FROM events ORDER BY record_id")
    sameAsHive("SELECT record_id, req.id FROM events WHERE req IS NOT NULL ORDER BY record_id")
    sameAsHive("SELECT record_id FROM events WHERE req.id IS NULL ORDER BY record_id")
  }
  @Test def arrayElementFieldsArePruned(): Unit = {
    val df = sameAsHive("SELECT arr[0].x FROM events ORDER BY record_id")
    val read = scans(df).head.requiredSchema.catalogString
    assertTrue(read.contains("array<struct<x:int>>"), read)
  }
  @Test def partitionedArrayProjectionKeepsMetastoreValues(): Unit = {
    val df = sameAsHive("SELECT day, item.x FROM partitioned LATERAL VIEW explode(arr) e AS item " +
      "WHERE day='2026-11-01' ORDER BY day, item.x")
    assertEquals(Seq(Row("2026-11-01", null), Row("2026-11-01", 1)), df.collect().toSeq)
    assertTrue(scans(df).head.requiredSchema.catalogString.contains("array<struct<x:int>>"))
    assertTrue(scans(df).head.partitionFilters.nonEmpty)
  }
  @Test def unsupportedMapValuesKeepHivePath(): Unit = {
    val df = sameAsHive("SELECT mapping['k'].x FROM events ORDER BY record_id")
    assertTrue(scans(df).isEmpty)
  }
  @Test def partitionSerdeOverridesKeepHivePath(): Unit = {
    createHiveTable("partition_options", schema.toDDL, new File(root, "partition-options").toURI.toString,
      "PARTITIONED BY (day STRING)")
    val path = new File(root, "data").toURI.toString
    spark.sql(s"ALTER TABLE partition_options ADD PARTITION (day='one') LOCATION '$path'")
    spark.sql("ALTER TABLE partition_options PARTITION (day='one') SET SERDEPROPERTIES ('custom.option'='true')")
    val df = sameAsHive("SELECT req.id FROM partition_options ORDER BY record_id")
    assertTrue(scans(df).isEmpty)
  }
  @Test def unselectedPartitionOverridesDoNotDisableOptimization(): Unit = {
    createHiveTable("mixed_partition_options", schema.toDDL,
      new File(root, "mixed-partition-options").toURI.toString, "PARTITIONED BY (day STRING)")
    val path = new File(root, "data").toURI.toString
    spark.sql(s"ALTER TABLE mixed_partition_options ADD PARTITION (day='one') LOCATION '$path'")
    spark.sql(s"ALTER TABLE mixed_partition_options ADD PARTITION (day='two') LOCATION '$path'")
    spark.sql("ALTER TABLE mixed_partition_options PARTITION (day='two') SET SERDEPROPERTIES ('custom.option'='true')")
    val df = sameAsHive("SELECT req.id FROM mixed_partition_options WHERE day='one' ORDER BY record_id")
    assertEquals(1, scans(df).size)
  }
  @Test def pruningDisabledDoesNotReadUnsupportedSibling(): Unit = {
    val path = new File(root, "mixed-struct").toURI.toString
    val data = spark.sql("SELECT named_struct('id', record_id, 'mapping', mapping) AS payload FROM events")
    data.write.format(format).save(path)
    createHiveTable("mixed_struct", data.schema.toDDL, path)
    assertEquals(1, scans(sameAsHive("SELECT payload.id FROM mixed_struct")).size)
    spark.conf.set("spark.sql.optimizer.nestedSchemaPruning.enabled", "false")
    try {
      val df = sameAsHive("SELECT payload.id FROM mixed_struct")
      assertTrue(scans(df).isEmpty)
    } finally spark.conf.set("spark.sql.optimizer.nestedSchemaPruning.enabled", "true")
  }
  @Test def datePartitionsKeepTheirValues(): Unit = {
    createHiveTable("date_partitions", schema.toDDL, new File(root, "date-partitions").toURI.toString,
      "PARTITIONED BY (day DATE)")
    val path = new File(root, "data").toURI.toString
    spark.sql(s"ALTER TABLE date_partitions ADD PARTITION (day='2026-11-01') LOCATION '$path'")
    val df = sameAsHive("SELECT day, req.id FROM date_partitions WHERE day=DATE '2026-11-01' ORDER BY record_id")
    assertEquals(1, scans(df).size)
  }
  @Test def caseInsensitiveFieldReferencesAndCteWork(): Unit = {
    sameAsHive("WITH chosen AS (SELECT REQ.ID AS v, RECORD_ID FROM events) SELECT v FROM chosen ORDER BY RECORD_ID")
  }
  @Test def emptyPartitionSelectionReadsNoOtherPartition(): Unit = {
    val df = sameAsHive("SELECT req.id FROM partitioned WHERE day='no-such-partition'")
    assertTrue(df.collect().isEmpty)
    assertTrue(scans(df).forall(_.selectedPartitions.isEmpty))
  }
  @Test def sharedPartitionLocationsRetainBothPartitionValues(): Unit = {
    createHiveTable("shared_locations", schema.toDDL,
      new File(root, "shared-location-root").toURI.toString, "PARTITIONED BY (day STRING)")
    val path = new File(root, "data").toURI.toString
    spark.sql(s"ALTER TABLE shared_locations ADD PARTITION (day='one') LOCATION '$path'")
    spark.sql(s"ALTER TABLE shared_locations ADD PARTITION (day='two') LOCATION '$path'")
    val df = sameAsHive("SELECT day, count(*) FROM shared_locations GROUP BY day ORDER BY day")
    assertEquals(Seq(Row("one", 4L), Row("two", 4L)), df.collect().toSeq)
  }
  @Test def adaptiveExecutionKeepsResults(): Unit = {
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    try sameAsHive("""SELECT a.req.id, b.usr.age FROM events a JOIN events b
      ON a.record_id=b.record_id WHERE b.usr.age > 20 ORDER BY a.record_id""")
    finally spark.conf.set("spark.sql.adaptive.enabled", "false")
  }
  @Test def aliasesAndSelfJoinKeepExpressionBindings(): Unit = {
    val df = sameAsHive("""SELECT a.req.id AS first, b.usr.gender AS second
      FROM events a JOIN events b ON a.record_id = b.record_id ORDER BY a.record_id""")
    assertEquals(2, scans(df).size)
    assertEquals(Seq("first", "second"), df.columns.toSeq)
    assertFalse(scans(df).exists(_.requiredSchema.catalogString.contains("unused")))
  }
  @Test def partitionsUseMetastoreLocationsAndValues(): Unit = {
    val df = sameAsHive("""SELECT req.id, day FROM partitioned
      WHERE day = '2026-11-02' ORDER BY record_id""")
    assertEquals(Seq(Row(11L, "2026-11-02")), df.collect().toSeq)
    assertEquals(1, scans(df).head.selectedPartitions.size)
    sameAsHive("SELECT day, count(*) FROM partitioned GROUP BY day ORDER BY day")
  }
  @Test def countAndEmptyProjectionWork(): Unit = {
    sameAsHive("SELECT count(*) FROM events")
    sameAsHive("SELECT 1 FROM events")
  }
  @Test def disableFlagKeepsHivePath(): Unit = {
    val df = query("SELECT req.id FROM events", false)
    assertTrue(scans(df).isEmpty)
    assertTrue(df.queryExecution.analyzed.exists(_.isInstanceOf[HiveTableRelation]))
  }
  @Test def otherProvidersAreNotConverted(): Unit = {
    spark.range(3).write.mode("overwrite").saveAsTable("parquet_events")
    val df = query("SELECT * FROM parquet_events")
    assertFalse(scans(df).exists(_.relation.fileFormat.getClass.getName == format))
  }
  @Test def customSerdeOptionsKeepHivePath(): Unit = {
    createHiveTable("custom_options", schema.toDDL, new File(root, "data").toURI.toString)
    spark.sql("ALTER TABLE custom_options SET SERDEPROPERTIES ('custom.option'='true')")
    val df = query("SELECT req.id FROM custom_options")
    assertTrue(df.queryExecution.analyzed.exists(_.isInstanceOf[HiveTableRelation]))
    assertTrue(scans(df).isEmpty)
  }
  @Test def hiveFlattenPropertyKeepsHiveSemantics(): Unit = {
    createHiveTable("flattened", "req_id BIGINT", new File(root, "data").toURI.toString)
    spark.sql("""ALTER TABLE flattened SET TBLPROPERTIES
      ('yosegi.flatten'='[{"link_name":"req_id","nodes":["req","id"]}]')""")
    val df = sameAsHive("SELECT req_id FROM flattened ORDER BY req_id NULLS FIRST")
    assertEquals(Seq(Row(null), Row(null), Row(10L), Row(11L)), df.collect().toSeq)
    assertTrue(scans(df).isEmpty)
  }
  @Test def hiveExpandPropertyKeepsHivePath(): Unit = {
    createHiveTable("expanded", schema.toDDL, new File(root, "data").toURI.toString)
    spark.sql("""ALTER TABLE expanded SET TBLPROPERTIES
      ('yosegi.expand'='{"base":{"node":"arr","link_name":"expanded"}}')""")
    val df = query("SELECT req.id FROM expanded")
    assertTrue(scans(df).isEmpty)
  }
  @Test def suffixedHiveFlattenPropertyKeepsHiveSemantics(): Unit = {
    createHiveTable("flattened_suffix", "req_id BIGINT", new File(root, "data").toURI.toString)
    spark.sql("""ALTER TABLE flattened_suffix SET TBLPROPERTIES
      ('yosegi.flatten.1'='[{"link_name":"req_id","nodes":["req","id"]}]')""")
    val df = sameAsHive("SELECT req_id FROM flattened_suffix ORDER BY req_id NULLS FIRST")
    assertEquals(Seq(Row(null), Row(null), Row(10L), Row(11L)), df.collect().toSeq)
    assertTrue(scans(df).isEmpty)
  }
  @Test def globalHiveTransformSettingsKeepHivePath(): Unit = {
    val conf = spark.sparkContext.hadoopConfiguration
    val keys = Seq("yosegi.expand", "yosegi.flatten.1", "spread.reader.expand.column", "spread.reader.flatten.column.1")
    keys.foreach { key =>
      val before = Option(conf.get(key))
      conf.set(key, "[]")
      try assertTrue(scans(query("SELECT req.id FROM events")).isEmpty, key)
      finally before match { case Some(value) => conf.set(key, value); case None => conf.unset(key) }
    }
  }
  @Test def writeTargetRemainsHive(): Unit = {
    createHiveTable("insert_target", "id BIGINT", new File(root, "insert-target").toURI.toString)
    spark.conf.set("spark.sql.yosegi.enabled", "true")
    val parser = spark.sessionState.sqlParser
    val plan = spark.sessionState.analyzer.execute(
      parser.parsePlan("INSERT INTO insert_target SELECT req.id FROM events"))
    assertTrue(plan.isInstanceOf[InsertIntoHiveTable], plan.treeString)
    val optimized = spark.sessionState.optimizer.execute(plan)
    assertTrue(optimized.isInstanceOf[InsertIntoHiveTable], optimized.treeString)
    val insert = optimized.asInstanceOf[InsertIntoHiveTable]
    assertEquals("insert_target", insert.table.identifier.table)
    assertFalse(insert.query.exists(_.isInstanceOf[HiveTableRelation]), optimized.treeString)
    val relations = insert.query.collect {
      case LogicalRelation(fs: HadoopFsRelation, _, _, _) if fs.fileFormat.isInstanceOf[YosegiFileFormat] => fs
    }
    assertEquals(1, relations.size, optimized.treeString)
    assertEquals("struct<id:bigint>", relations.head.dataSchema("req").dataType.catalogString)
  }
  @Test def dataFrameWriteConvertsAndPrunesHiveRead(): Unit = {
    val baselinePath = new File(root, "write-parquet-baseline").toURI.toString
    val prunedPath = new File(root, "write-parquet-pruned").toURI.toString
    val sql = "SELECT req.id AS id FROM partitioned WHERE day='2026-11-01'"
    try {
      val baselinePlan = capturePhysicalPlans {
        query(sql, false).write.mode("overwrite").parquet(baselinePath)
      }
      assertTrue(baselinePlan.contains("Scan hive"), baselinePlan)
      assertFalse(baselinePlan.contains("Scan yosegi"), baselinePlan)

      val prunedPlan = capturePhysicalPlans {
        query(sql, true).write.mode("overwrite").parquet(prunedPath)
      }
      assertTrue(prunedPlan.contains("Scan yosegi"), prunedPlan)
      assertTrue(prunedPlan.contains("ReadSchema: struct<req:struct<id:bigint>>"), prunedPlan)
      val partitionFiltersLine = prunedPlan.linesIterator.find(_.contains("PartitionFilters:")).getOrElse("")
      assertFalse(partitionFiltersLine.contains("PartitionFilters: []"), prunedPlan)
      assertTrue(partitionFiltersLine.contains("2026-11-01"), prunedPlan)
      assertFalse(prunedPlan.contains("Scan hive"), prunedPlan)

      val expected = spark.read.parquet(baselinePath).orderBy("id").collect().toSeq
      val actual = spark.read.parquet(prunedPath).orderBy("id").collect().toSeq
      assertTrue(actual.nonEmpty)
      assertEquals(expected, actual)
    } finally spark.conf.set("spark.sql.yosegi.enabled", "true")
  }
  @Test def insertIntoAndCtasConvertAndPruneHiveRead(): Unit = {
    spark.sql("CREATE TABLE insert_parquet_target (id BIGINT) USING parquet")
    try {
      val expected = query("SELECT req.id AS id FROM events ORDER BY id", false).collect().toSeq
      val insertPlan = capturePhysicalPlans {
        query("INSERT OVERWRITE TABLE insert_parquet_target SELECT req.id FROM events", true)
      }
      assertTrue(insertPlan.contains("Scan yosegi"), insertPlan)
      assertTrue(insertPlan.contains("ReadSchema: struct<req:struct<id:bigint>>"), insertPlan)
      assertFalse(insertPlan.contains("Scan hive"), insertPlan)
      assertEquals(expected, spark.sql("SELECT id FROM insert_parquet_target ORDER BY id").collect().toSeq)

      val cteExpected = query("WITH chosen AS (SELECT req.id AS id FROM events) " +
        "SELECT id FROM chosen UNION ALL SELECT id FROM chosen ORDER BY id", false).collect().toSeq
      val cteInsertPlan = capturePhysicalPlans {
        query("WITH chosen AS (SELECT req.id AS id FROM events) " +
          "INSERT OVERWRITE TABLE insert_parquet_target SELECT id FROM chosen UNION ALL SELECT id FROM chosen", true)
      }
      assertTrue(cteInsertPlan.contains("Scan yosegi"), cteInsertPlan)
      assertTrue(cteInsertPlan.contains("ReadSchema: struct<req:struct<id:bigint>>"), cteInsertPlan)
      assertFalse(cteInsertPlan.contains("Scan hive"), cteInsertPlan)
      assertEquals(cteExpected, spark.sql("SELECT id FROM insert_parquet_target ORDER BY id").collect().toSeq)

      val ctasPlan = capturePhysicalPlans {
        query("CREATE TABLE ctas_parquet_target USING parquet AS SELECT req.id AS id FROM events", true)
      }
      assertTrue(ctasPlan.contains("Scan yosegi"), ctasPlan)
      assertTrue(ctasPlan.contains("ReadSchema: struct<req:struct<id:bigint>>"), ctasPlan)
      assertFalse(ctasPlan.contains("Scan hive"), ctasPlan)
      assertEquals(expected, spark.sql("SELECT id FROM ctas_parquet_target ORDER BY id").collect().toSeq)
    } finally spark.conf.set("spark.sql.yosegi.enabled", "true")
  }
  @Test def v2WriteCommandConvertsAndPrunesSourceQuery(): Unit = {
    spark.conf.set("spark.sql.yosegi.enabled", "true")
    val analyzed = spark.sessionState.analyzer.execute(
      spark.sessionState.sqlParser.parsePlan("SELECT req.id AS id FROM events"))
    val target = HiveSchemaPruningTest.DummyNamedRelation("v2_target", analyzed.output)
    val append = AppendData.byPosition(target, analyzed, Map.empty)
    val optimized = spark.sessionState.optimizer.execute(append)
    assertTrue(optimized.isInstanceOf[AppendData], optimized.treeString)
    val result = optimized.asInstanceOf[AppendData]
    assertSame(target, result.table)
    assertFalse(result.query.exists(_.isInstanceOf[HiveTableRelation]), optimized.treeString)
    val relations = result.query.collect {
      case LogicalRelation(fs: HadoopFsRelation, _, _, _) if fs.fileFormat.isInstanceOf[YosegiFileFormat] => fs
    }
    assertEquals(1, relations.size, optimized.treeString)
    assertEquals("struct<id:bigint>", relations.head.dataSchema("req").dataType.catalogString)
  }
  @Test def v2CreateAndReplaceTableAsSelectConvertAndPruneSourceQuery(): Unit = {
    spark.conf.set("spark.sql.yosegi.enabled", "true")
    val analyzed = spark.sessionState.analyzer.execute(
      spark.sessionState.sqlParser.parsePlan("SELECT req.id AS id FROM events"))
    val name = HiveSchemaPruningTest.DummyNamedRelation("v2_ctas_target", Seq.empty)
    val spec = TableSpec(Map.empty, None, Map.empty, None, None, None, external = false)

    val ctas = CreateTableAsSelect(name, Seq.empty, analyzed, spec, Map.empty, ignoreIfExists = false)
    val optimizedCtas = spark.sessionState.optimizer.execute(ctas)
    assertTrue(optimizedCtas.isInstanceOf[CreateTableAsSelect], optimizedCtas.treeString)
    val ctasResult = optimizedCtas.asInstanceOf[CreateTableAsSelect]
    assertSame(name, ctasResult.name)
    assertFalse(ctasResult.query.exists(_.isInstanceOf[HiveTableRelation]), optimizedCtas.treeString)
    val ctasRelations = ctasResult.query.collect {
      case LogicalRelation(fs: HadoopFsRelation, _, _, _) if fs.fileFormat.isInstanceOf[YosegiFileFormat] => fs
    }
    assertEquals(1, ctasRelations.size, optimizedCtas.treeString)
    assertEquals("struct<id:bigint>", ctasRelations.head.dataSchema("req").dataType.catalogString)

    val rtas = ReplaceTableAsSelect(name, Seq.empty, analyzed, spec, Map.empty, orCreate = true)
    val optimizedRtas = spark.sessionState.optimizer.execute(rtas)
    assertTrue(optimizedRtas.isInstanceOf[ReplaceTableAsSelect], optimizedRtas.treeString)
    val rtasResult = optimizedRtas.asInstanceOf[ReplaceTableAsSelect]
    assertSame(name, rtasResult.name)
    assertFalse(rtasResult.query.exists(_.isInstanceOf[HiveTableRelation]), optimizedRtas.treeString)
    val rtasRelations = rtasResult.query.collect {
      case LogicalRelation(fs: HadoopFsRelation, _, _, _) if fs.fileFormat.isInstanceOf[YosegiFileFormat] => fs
    }
    assertEquals(1, rtasRelations.size, optimizedRtas.treeString)
    assertEquals("struct<id:bigint>", rtasRelations.head.dataSchema("req").dataType.catalogString)
  }
  @Test def nonWriteCommandIsNotConverted(): Unit = {
    spark.conf.set("spark.sql.yosegi.enabled", "true")
    val analyzed = spark.sessionState.analyzer.execute(
      spark.sessionState.sqlParser.parsePlan("SELECT req.id AS id FROM events"))
    val command = HiveSchemaPruningTest.DummyUnaryCommand(analyzed)
    val converted = new ConvertYosegiHiveTables(spark).apply(command)
    assertSame(command, converted)
    assertTrue(converted.exists(_.isInstanceOf[HiveTableRelation]), converted.treeString)
  }
  @Test def physicallyReadsFewerBytes(): Unit = {
    val random = new java.util.Random(7)
    val wideSchema = StructType(Seq(StructField("req", StructType(Seq(
      StructField("id", LongType), StructField("unused", StringType))))))
    val rows = (0 until 256).map { i =>
      val bytes = new Array[Byte](32768)
      random.nextBytes(bytes)
      Row(Row(i.toLong, java.util.Base64.getEncoder.encodeToString(bytes)))
    }
    val path = new File(root, "wide").toURI.toString
    spark.createDataFrame(spark.sparkContext.parallelize(rows, 1), wideSchema).write.format(format).save(path)
    createHiveTable("wide_events", wideSchema.toDDL, path)
    def measured(enabled: Boolean): (Seq[Row], Long) = {
      val bytes = new AtomicLong()
      val ended = new CountDownLatch(1)
      val listener = new SparkListener {
        override def onTaskEnd(e: SparkListenerTaskEnd): Unit =
          if (e.taskMetrics != null) bytes.addAndGet(e.taskMetrics.inputMetrics.bytesRead)
        override def onJobEnd(e: SparkListenerJobEnd): Unit = ended.countDown()
      }
      spark.conf.set("spark.sql.optimizer.nestedSchemaPruning.enabled", enabled.toString)
      val df = query("SELECT req.id FROM wide_events", true)
      assertEquals(format, scans(df).head.relation.fileFormat.getClass.getName)
      df.queryExecution.executedPlan
      spark.sparkContext.addSparkListener(listener)
      try {
        val result = df.collect().toSeq
        assertTrue(ended.await(30, TimeUnit.SECONDS))
        (result, bytes.get())
      } finally spark.sparkContext.removeSparkListener(listener)
    }
    try {
      val (oldRows, oldBytes) = measured(false)
      val (newRows, newBytes) = measured(true)
      assertEquals(oldRows, newRows)
      assertTrue(oldBytes > 0)
      assertTrue(newBytes < oldBytes / 2, s"nestedOff=$oldBytes, nestedOn=$newBytes")
    } finally {
      spark.conf.set("spark.sql.optimizer.nestedSchemaPruning.enabled", "true")
    }
  }
}

private object HiveSchemaPruningTest {
  case class DummyNamedRelation(name: String, output: Seq[Attribute]) extends LeafNode with NamedRelation {
    override def skipSchemaResolution: Boolean = true
  }

  case class DummyUnaryCommand(child: LogicalPlan) extends UnaryCommand {
    override protected def withNewChildInternal(newChild: LogicalPlan): DummyUnaryCommand = copy(child = newChild)
  }
}
