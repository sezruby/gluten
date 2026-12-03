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

import org.apache.gluten.config.{GlutenConfig, VeloxConfig}

import org.apache.spark.SparkEnv

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.hadoop.util.ReflectionUtils

import java.net.URI
import java.util.Locale

import scala.collection.mutable
import scala.util.control.NonFatal

/** Resolves ABFS credentials for one native scan or write, without registering global providers. */
private[apache] object AzureStorageConfig {
  val snapshotKey = "spark.gluten.internal.native.azure.credentials.snapshot"

  private val authTypeKey = "fs.azure.account.auth.type"
  private val fixedSasKey = "fs.azure.sas.fixed.token"
  private val sasProviderKey = "fs.azure.sas.token.provider.type"
  private val credentialKeys = Seq(
    authTypeKey,
    "fs.azure.account.key",
    "fs.azure.account.oauth2.client.id",
    "fs.azure.account.oauth2.client.secret",
    "fs.azure.account.oauth2.client.endpoint"
  )

  private def scoped(conf: Configuration, key: String, account: String): Option[String] = {
    Option(conf.get(s"$key.$account")).orElse(Option(conf.get(key))).filter(_.nonEmpty)
  }

  /** Azure settings the native backend received when the executor started. */
  private def startupConf: Map[String, String] = {
    val prefix = GlutenConfig.HADOOP_PREFIX + GlutenConfig.ABFS_PREFIX
    Option(SparkEnv.get) match {
      case Some(env) => env.conf.getAll.filter(_._1.startsWith(prefix)).toMap
      case None => Map.empty
    }
  }

  /**
   * Snapshots the credentials the Hadoop provider gives this operation. The native SAS client uses
   * a fixed token; providers that refresh tokens during a single operation need a native refresh
   * callback and are not represented by this snapshot.
   *
   * Returns an empty map when every captured setting equals the executor's startup setting. The
   * native backend already has those settings, so the operation keeps the shared caches.
   */
  def forPaths(
      paths: Seq[String],
      conf: Configuration,
      operation: String,
      startup: Map[String, String] = startupConf): Map[String, String] = {
    val result = mutable.Map.empty[String, String]
    paths.foreach {
      path =>
        val uri = new Path(path).toUri
        if (
          Option(uri.getScheme).exists(
            s => s.equalsIgnoreCase("abfs") || s.equalsIgnoreCase("abfss"))
        ) {
          val account = Option(uri.getHost).getOrElse {
            throw new IllegalArgumentException("ABFS path must include a storage account host")
          }.toLowerCase(Locale.ROOT)
          val prefix = GlutenConfig.HADOOP_PREFIX
          credentialKeys.foreach {
            key =>
              scoped(conf, key, account).foreach {
                value => result(s"$prefix$key.$account") = value
              }
          }
          val authType = scoped(conf, authTypeKey, account).getOrElse("SharedKey")
          if (authType.equalsIgnoreCase("SAS")) {
            val token = scoped(conf, sasProviderKey, account) match {
              case Some(providerClass)
                  if conf.getBoolean(VeloxConfig.AZURE_SAS_PROVIDER_SNAPSHOT_ENABLED.key, false) =>
                sasFromProvider(uri, conf, providerClass, operation)
              case Some(_) if scoped(conf, fixedSasKey, account).isEmpty =>
                throw new UnsupportedOperationException(
                  "Native ABFS needs an explicit fixed SAS token, or SAS provider snapshot enabled")
              case Some(_) => scoped(conf, fixedSasKey, account).get
              case None =>
                scoped(conf, fixedSasKey, account).getOrElse {
                  throw new UnsupportedOperationException(
                    "Native ABFS SAS needs a fixed token or a Hadoop SAS provider")
                }
            }
            val key = s"$prefix$fixedSasKey.$account"
            result.get(key).foreach {
              previous =>
                if (previous != token) {
                  throw new UnsupportedOperationException(
                    "A native scan cannot share different SAS scopes for one storage account")
                }
            }
            result(key) = token
            result(s"$prefix$authTypeKey.$account") = "SAS"
          } else if (authType.equalsIgnoreCase("SharedKey")) {
            if (scoped(conf, "fs.azure.account.key", account).nonEmpty) {
              result(s"$prefix$authTypeKey.$account") = "SharedKey"
            }
          }
        }
    }
    if (result.forall { case (key, value) => startup.get(key).contains(value) }) {
      Map.empty
    } else {
      result(snapshotKey) = "true"
      result.toMap
    }
  }

  private def sasFromProvider(
      uri: URI,
      conf: Configuration,
      providerClass: String,
      operation: String): String = {
    try {
      val provider = ReflectionUtils.newInstance(conf.getClassByName(providerClass), conf)
      val providerApi =
        conf.getClassByName("org.apache.hadoop.fs.azurebfs.extensions.SASTokenProvider")
      if (!providerApi.isInstance(provider)) {
        throw new UnsupportedOperationException("Configured class is not a Hadoop SAS provider")
      }
      providerApi.getMethod("initialize", classOf[Configuration], classOf[String])
        .invoke(provider, conf, uri.getHost)
      val token = providerApi.getMethod(
        "getSASToken",
        classOf[String],
        classOf[String],
        classOf[String],
        classOf[String])
        .invoke(provider, uri.getHost, uri.getUserInfo, uri.getPath, operation)
        .asInstanceOf[String]
      if (token == null || token.stripPrefix("?").trim.isEmpty) {
        throw new IllegalArgumentException("Hadoop SAS provider returned an empty token")
      }
      token.stripPrefix("?")
    } catch {
      // Provider exceptions may include credentials. Do not put their messages in plans or logs.
      case NonFatal(_) =>
        throw new UnsupportedOperationException("Unable to resolve the Hadoop SAS provider")
    }
  }
}
