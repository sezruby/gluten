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
package org.apache.gluten.backendsapi.velox

import org.apache.gluten.config.VeloxConfig
import org.apache.gluten.execution.NativeScanConfig

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.azurebfs.extensions.SASTokenProvider
import org.scalatest.funsuite.AnyFunSuite

class AzureStorageConfigSuite extends AnyFunSuite {
  private val host = "account.dfs.core.windows.net"
  private val tokenKey = s"spark.hadoop.fs.azure.sas.fixed.token.$host"
  private def config(token: String): Configuration = {
    val conf = new Configuration(false)
    conf.set(s"fs.azure.account.auth.type.$host", "SAS")
    conf.set(s"fs.azure.sas.token.provider.type.$host", classOf[SnapshotSasProvider].getName)
    conf.set(VeloxConfig.AZURE_SAS_PROVIDER_SNAPSHOT_ENABLED.key, "true")
    conf.set("test.token", token)
    conf
  }

  test("A, B and A again retain independent snapshots on the same account") {
    val conf = config("token-a")
    val a = AzureStorageConfig.forPaths(Seq(s"abfss://a@$host/table"), conf, "read")
    conf.set("test.token", "token-b")
    val b = AzureStorageConfig.forPaths(Seq(s"abfss://b@$host/table"), conf, "read")
    conf.set("test.token", "token-a")
    val again = AzureStorageConfig.forPaths(Seq(s"abfss://a@$host/table"), conf, "read")
    assert(a(tokenKey) == "token-a")
    assert(b(tokenKey) == "token-b")
    assert(again == a)
    assert(!NativeScanConfig(a).toString.contains("token-a"))
  }

  test("provider snapshot is opt-in and an explicit fixed token remains supported") {
    val conf = config("provider-token")
    conf.set(VeloxConfig.AZURE_SAS_PROVIDER_SNAPSHOT_ENABLED.key, "false")
    intercept[UnsupportedOperationException] {
      AzureStorageConfig.forPaths(Seq(s"abfs://a@$host/table"), conf, "read")
    }
    conf.set(s"fs.azure.sas.fixed.token.$host", "fixed-token")
    val result = AzureStorageConfig.forPaths(Seq(s"abfs://a@$host/table"), conf, "read")
    assert(result(tokenKey) == "fixed-token")
  }

  test("enabled provider overrides a stale fixed alias and gets the Hadoop operation") {
    val conf = config("provider-token")
    conf.set(s"fs.azure.sas.fixed.token.$host", "stale-token")
    conf.set("test.operation", SASTokenProvider.CREATE_FILE_OPERATION)
    val result = AzureStorageConfig.forPaths(Seq(s"abfs://a@$host/table"), conf, "create-file")
    assert(result(tokenKey) == "provider-token")
  }

  test("different tokens for two roots on one account reject a combined native scan") {
    val conf = config("unused")
    conf.set("test.use.container", "true")
    intercept[UnsupportedOperationException] {
      AzureStorageConfig.forPaths(
        Seq(s"abfs://a@$host/table", s"abfs://b@$host/table"),
        conf,
        "read")
    }
  }

  test("provider tokens with a leading question mark are normalized for native clients") {
    val result =
      AzureStorageConfig.forPaths(Seq(s"abfs://a@$host/table"), config("?token-a"), "read")
    assert(result(tokenKey) == "token-a")
  }

  test("provider failure does not expose the provider's error text") {
    val conf = config("secret-in-provider-error")
    conf.set("test.fail", "true")
    val error = intercept[UnsupportedOperationException] {
      AzureStorageConfig.forPaths(Seq(s"abfs://a@$host/table"), conf, "read")
    }
    assert(!error.toString.contains("secret-in-provider-error"))
    assert(error.getCause == null)
  }

  test("constructor failures do not expose their error text") {
    val conf = config("unused")
    conf.set(
      s"fs.azure.sas.token.provider.type.$host",
      classOf[FailingConstructorSasProvider].getName)
    val error = intercept[UnsupportedOperationException] {
      AzureStorageConfig.forPaths(Seq(s"abfs://a@$host/table"), conf, "read")
    }
    assert(!error.toString.contains("constructor-secret"))
    assert(error.getCause == null)
  }

  test("credentials equal to the executor's startup settings are not captured") {
    val path = Seq(s"abfss://a@$host/table")
    val authKey = s"spark.hadoop.fs.azure.account.auth.type.$host"
    val accountKey = s"spark.hadoop.fs.azure.account.key.$host"
    val conf = new Configuration(false)
    conf.set(s"fs.azure.account.auth.type.$host", "SharedKey")
    conf.set(s"fs.azure.account.key.$host", "startup-key")
    val startup = Map(authKey -> "SharedKey", accountKey -> "startup-key")
    assert(AzureStorageConfig.forPaths(path, conf, "read", startup).isEmpty)

    conf.set(s"fs.azure.account.key.$host", "operation-key")
    val changed = AzureStorageConfig.forPaths(path, conf, "read", startup)
    assert(changed(accountKey) == "operation-key")
    assert(changed(authKey) == "SharedKey")
    assert(changed(AzureStorageConfig.snapshotKey) == "true")

    // The native client needs the auth type, which Hadoop defaults when the key alone is set.
    conf.unset(s"fs.azure.account.auth.type.$host")
    conf.set(s"fs.azure.account.key.$host", "startup-key")
    val withoutAuthType = Map(accountKey -> "startup-key")
    val filled = AzureStorageConfig.forPaths(path, conf, "read", withoutAuthType)
    assert(filled(authKey) == "SharedKey")
  }

  test("non-Azure paths do not initialize a SAS provider") {
    val conf = config("unused")
    conf.set("test.fail", "true")
    assert(AzureStorageConfig.forPaths(
      Seq(
        "file:/tmp/table",
        "file:/tmp/table with spaces",
        "file:/tmp/table[1]",
        "s3a://bucket/table"),
      conf,
      "read").isEmpty)
  }
}

class SnapshotSasProvider extends SASTokenProvider {
  private var conf: Configuration = _
  override def initialize(config: Configuration, account: String): Unit = { conf = config }
  override def getSASToken(
      account: String,
      container: String,
      path: String,
      operation: String): String = {
    if (conf.getBoolean("test.fail", false)) throw new java.io.IOException(conf.get("test.token"))
    assert(operation == conf.get("test.operation", "read"))
    if (conf.getBoolean("test.use.container", false)) container else conf.get("test.token")
  }
}

class FailingConstructorSasProvider extends SASTokenProvider {
  throw new IllegalStateException("constructor-secret")
  override def initialize(conf: Configuration, account: String): Unit = {}
  override def getSASToken(
      account: String,
      container: String,
      path: String,
      operation: String): String = "unused"
}
