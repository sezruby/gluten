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
package org.apache.gluten.execution

import org.apache.spark.SparkConf
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.execution.{InputIteratorTransformer, SparkPlan}
import org.apache.spark.sql.types.{LongType, StructType}

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileStatus, FileSystem, FSDataInputStream, FSDataOutputStream, Path}
import org.apache.hadoop.fs.permission.FsPermission
import org.apache.hadoop.util.Progressable

import java.io.FileNotFoundException
import java.net.URI

class VeloxAzureScanStageSuite extends VeloxWholeStageTransformerSuite {
  override protected val resourcePath: String = "/tpch-data-parquet"
  override protected val fileFormat: String = "parquet"

  private val host = "account.dfs.core.windows.net"
  private val keyConf = s"fs.azure.account.key.$host"
  private val scopedKey = s"spark.hadoop.$keyConf"

  override protected def sparkConf: SparkConf = super.sparkConf
    .set("spark.hadoop.fs.abfss.impl", classOf[EmptyAbfsFileSystem].getName)
    .set("spark.hadoop.fs.abfss.impl.disable.cache", "true")
    .set(s"spark.hadoop.fs.azure.account.auth.type.$host", "SharedKey")
    .set(scopedKey, "startup-key")
    .set("spark.sql.adaptive.enabled", "false")
    .set("spark.sql.autoBroadcastJoinThreshold", "-1")

  private def location(table: String): String = s"abfss://container@$host/$table"

  private def read(table: String, options: Map[String, String] = Map.empty): DataFrame =
    spark.read
      .options(options)
      .schema(new StructType().add("id", LongType))
      .parquet(location(table))

  private def stages(df: DataFrame): Seq[WholeStageTransformer] =
    df.queryExecution.executedPlan.collect { case stage: WholeStageTransformer => stage }

  /** Returns the scans that run in `stage`, without those of the stages it reads from. */
  private def scans(stage: WholeStageTransformer): Seq[BasicScanExecTransformer] = {
    def inStage(plan: SparkPlan): Seq[BasicScanExecTransformer] = plan match {
      case scan: BasicScanExecTransformer => Seq(scan)
      case _: InputIteratorTransformer => Seq.empty
      case other => other.children.flatMap(inStage)
    }
    inStage(stage.child)
  }

  /** Creates two bucketed tables, so a join reads both of them in one stage. */
  private def withBucketedTables(keyA: Option[String], keyB: Option[String])(
      body: DataFrame => Unit): Unit = {
    withTable("scoped_a", "scoped_b") {
      Seq("scoped_a" -> keyA, "scoped_b" -> keyB).foreach {
        case (table, key) =>
          val options = key.map(value => s"OPTIONS ('$keyConf' = '$value')").getOrElse("")
          spark.sql(s"""CREATE TABLE $table (id BIGINT) USING parquet $options
                       |CLUSTERED BY (id) INTO 2 BUCKETS
                       |LOCATION '${location(table)}'""".stripMargin)
      }
      body(spark.sql("SELECT a.id FROM scoped_a a JOIN scoped_b b ON a.id = b.id"))
    }
  }

  test("a scan with the executor's startup credentials captures none") {
    val df = read("startup").filter("id > 1").selectExpr("id + 1 AS next")
    val all = stages(df)
    assert(all.size == 1)
    assert(scans(all.head).size == 1)
    assert(scans(all.head).forall(_.nativeScanConfig.isEmpty))
  }

  test("a scan with its own credentials stays in the stage of its parent") {
    val df =
      read("scoped", Map(keyConf -> "operation-key")).filter("id > 1").selectExpr("id + 1 AS next")
    val all = stages(df)
    assert(all.size == 1)
    assert(all.head.child.find(_.isInstanceOf[InputIteratorTransformer]).isEmpty)
    val config = all.head.doWholeStageTransform().nativeScanConfig
    assert(config.values(scopedKey) == "operation-key")
  }

  test("scans with different credentials in one stage are separated") {
    withBucketedTables(Some("key-a"), Some("key-b")) {
      df =>
        val all = stages(df)
        assert(all.size == 3)
        val scanStages = all.filter(stage => scans(stage).nonEmpty)
        assert(scanStages.size == 2)
        assert(scanStages.forall(scans(_).size == 1))
        val keys = scanStages.map(_.doWholeStageTransform().nativeScanConfig.values(scopedKey))
        assert(keys.toSet == Set("key-a", "key-b"))
    }
  }

  test("scans with the same credentials share a stage") {
    withBucketedTables(Some("key-a"), Some("key-a")) {
      df =>
        val all = stages(df)
        assert(all.size == 1)
        assert(scans(all.head).size == 2)
        val config = all.head.doWholeStageTransform().nativeScanConfig
        assert(config.values(scopedKey) == "key-a")
    }
  }

  test("a scan with its own credentials leaves a startup-credential scan in place") {
    withBucketedTables(None, Some("key-b")) {
      df =>
        val all = stages(df)
        assert(all.size == 2)
        val (scoped, joined) = all.partition(scans(_).exists(!_.nativeScanConfig.isEmpty))
        assert(scoped.size == 1)
        assert(scoped.head.doWholeStageTransform().nativeScanConfig.values(scopedKey) == "key-b")
        assert(scans(joined.head).size == 1)
        assert(joined.head.doWholeStageTransform().nativeScanConfig.isEmpty)
    }
  }
}

/** Lists every ABFS directory as empty, so a test can plan ABFS scans without Azure. */
class EmptyAbfsFileSystem extends FileSystem {
  private var uri: URI = _

  override def initialize(name: URI, conf: Configuration): Unit = {
    super.initialize(name, conf)
    uri = URI.create(s"${name.getScheme}://${name.getAuthority}/")
  }

  override def getScheme: String = "abfss"

  override def getUri: URI = uri

  // Spark probes hidden paths such as `_spark_metadata`; report them missing.
  override def getFileStatus(path: Path): FileStatus = {
    if (path.getName.startsWith("_") || path.getName.startsWith(".")) {
      throw new FileNotFoundException(path.toString)
    }
    new FileStatus(0, true, 1, 0, 0, makeQualified(path))
  }

  override def listStatus(path: Path): Array[FileStatus] = Array.empty

  override def mkdirs(path: Path, permission: FsPermission): Boolean = true

  override def open(path: Path, bufferSize: Int): FSDataInputStream =
    throw new UnsupportedOperationException("open")

  override def create(
      path: Path,
      permission: FsPermission,
      overwrite: Boolean,
      bufferSize: Int,
      replication: Short,
      blockSize: Long,
      progress: Progressable): FSDataOutputStream =
    throw new UnsupportedOperationException("create")

  override def append(path: Path, bufferSize: Int, progress: Progressable): FSDataOutputStream =
    throw new UnsupportedOperationException("append")

  override def rename(source: Path, target: Path): Boolean = false

  override def delete(path: Path, recursive: Boolean): Boolean = false

  override def setWorkingDirectory(path: Path): Unit = {}

  override def getWorkingDirectory: Path = new Path(uri)
}
