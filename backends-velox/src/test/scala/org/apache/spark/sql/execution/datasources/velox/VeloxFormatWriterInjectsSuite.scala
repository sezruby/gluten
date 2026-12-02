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
package org.apache.spark.sql.execution.datasources.velox

import org.apache.gluten.backendsapi.velox.AzureStorageConfig
import org.apache.gluten.config.VeloxConfig

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.azurebfs.extensions.SASTokenProvider
import org.scalatest.funsuite.AnyFunSuite

import scala.collection.JavaConverters._

class VeloxFormatWriterInjectsSuite extends AnyFunSuite {

  private val keyConf = "fs.azure.account.key.account.dfs.core.windows.net"

  private def hadoopConf: Configuration = {
    val conf = new Configuration(false)
    conf.set(keyConf, "the-key")
    conf.set("fs.azure.account.auth.type.account.dfs.core.windows.net", "SharedKey")
    conf.set("fs.s3a.access.key", "not-azure")
    conf
  }

  test("an ABFS write gets the write's Azure settings") {
    val nativeConf = Map("spark.sql.parquet.compression.codec" -> "snappy").asJava
    val conf = VeloxFormatWriterInjects
      .withAzureConf(
        "abfss://container@account.dfs.core.windows.net/t/f.parquet",
        nativeConf,
        hadoopConf)
      .asScala
    assert(
      conf == Map(
        "spark.sql.parquet.compression.codec" -> "snappy",
        s"spark.hadoop.$keyConf" -> "the-key",
        "spark.hadoop.fs.azure.account.auth.type.account.dfs.core.windows.net" -> "SharedKey",
        "spark.hadoop.fs.azure.filesystem.cache.enabled" -> "false",
        AzureStorageConfig.snapshotKey -> "true",
        "spark.gluten.sql.columnar.backend.velox.fileHandleCacheEnabled" -> "false"
      ))
    // The write's own settings are not changed.
    assert(nativeConf.asScala == Map("spark.sql.parquet.compression.codec" -> "snappy"))
  }

  test("a setting the write already has is kept") {
    val nativeConf = Map(s"spark.hadoop.$keyConf" -> "write-key").asJava
    val conf = VeloxFormatWriterInjects
      .withAzureConf(
        "abfs://container@account.dfs.core.windows.net/f.parquet",
        nativeConf,
        hadoopConf)
    assert(conf.get(s"spark.hadoop.$keyConf") == "write-key")
  }

  test("a Hadoop SAS provider supplies the native fixed token for this write") {
    val conf = new Configuration(false)
    val account = "account.dfs.core.windows.net"
    conf.set(s"fs.azure.account.auth.type.$account", "SAS")
    conf.set(s"fs.azure.sas.token.provider.type.$account", classOf[FixedSasProviderForTest].getName)
    conf.set(VeloxConfig.AZURE_SAS_PROVIDER_SNAPSHOT_ENABLED.key, "true")
    conf.set("test.sas.token", "operation-token")
    val result = VeloxFormatWriterInjects.withAzureConf(
      s"abfss://container@$account/table/part.parquet",
      Map.empty[String, String].asJava,
      conf)
    assert(result.get(s"spark.hadoop.fs.azure.sas.fixed.token.$account") == "operation-token")
  }

  test("a prepared write keeps its token after the session moves to another scope") {
    val account = "account.dfs.core.windows.net"
    val tokenKey = s"spark.hadoop.fs.azure.sas.fixed.token.$account"
    val prepared = Map(
      tokenKey -> "token-a",
      "spark.hadoop.fs.azure.filesystem.cache.enabled" -> "false",
      AzureStorageConfig.snapshotKey -> "true").asJava
    val conf = new Configuration(false)
    conf.set(s"fs.azure.account.auth.type.$account", "SAS")
    conf.set(s"fs.azure.sas.fixed.token.$account", "token-b")
    val result = VeloxFormatWriterInjects.withAzureConf(
      s"abfss://a@$account/table/part.parquet",
      prepared,
      conf)
    assert(result.get(tokenKey) == "token-a")
    assert(result eq prepared)
  }

  test("explicit native SAS settings do not initialize an unrelated Hadoop provider") {
    val account = "account.dfs.core.windows.net"
    val conf = new Configuration(false)
    conf.set(s"fs.azure.account.auth.type.$account", "SAS")
    conf.set(s"fs.azure.sas.token.provider.type.$account", "unavailable.Provider")
    conf.set(VeloxConfig.AZURE_SAS_PROVIDER_SNAPSHOT_ENABLED.key, "true")
    val tokenKey = s"spark.hadoop.fs.azure.sas.fixed.token.$account"
    val nativeConf = Map(tokenKey -> "native-token").asJava
    val result = VeloxFormatWriterInjects.withAzureConf(
      s"abfss://a@$account/table/part.parquet",
      nativeConf,
      conf)
    assert(result.get(tokenKey) == "native-token")
    assert(result.get(AzureStorageConfig.filesystemCacheKey) == "false")
  }

  test("writes to other file systems are left as they are") {
    val nativeConf = Map("spark.sql.parquet.compression.codec" -> "snappy").asJava
    for (
      path <- Seq("file:/tmp/t/f.parquet", "s3a://bucket/t/f.parquet", "hdfs://nn/t/f.parquet")
    ) {
      assert(VeloxFormatWriterInjects.withAzureConf(path, nativeConf, hadoopConf) eq nativeConf)
    }
  }
}

class FixedSasProviderForTest extends SASTokenProvider {
  private var token: String = _

  override def initialize(conf: Configuration, account: String): Unit = {
    token = conf.get("test.sas.token")
  }

  override def getSASToken(
      account: String,
      fileSystem: String,
      path: String,
      operation: String): String = {
    token
  }
}
