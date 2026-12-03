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
package org.apache.gluten.runtime

import org.apache.spark.task.TaskResources

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.util

import scala.collection.JavaConverters._

object Runtimes {

  def contextInstance(
      backendName: String,
      name: String,
      extraConf: util.Map[String, String]): Runtime = {
    if (!TaskResources.inSparkTask()) {
      throw new IllegalStateException("This method must be called in a Spark task.")
    }
    TaskResources.addResourceIfNotRegistered(
      s"$backendName:$name:${configDigest(extraConf)}",
      () => Runtime(backendName, name, extraConf))
  }

  private[runtime] def configDigest(conf: util.Map[String, String]): String = {
    val digest = MessageDigest.getInstance("SHA-256")
    conf.asScala.toSeq.sortBy(_._1).foreach {
      case (key, value) =>
        Seq(key, value).foreach {
          text =>
            val bytes = text.getBytes(StandardCharsets.UTF_8)
            digest.update(ByteBuffer.allocate(4).putInt(bytes.length).array())
            digest.update(bytes)
        }
    }
    digest.digest().map(b => f"${b & 0xff}%02x").mkString
  }

  /** Get or create the runtime which bound with Spark TaskContext. */
  def contextInstance(backendName: String, name: String): Runtime = {
    contextInstance(backendName, name, new util.HashMap[String, String]())
  }

}
