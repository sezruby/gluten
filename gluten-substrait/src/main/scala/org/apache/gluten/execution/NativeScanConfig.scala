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

/** Carries an immutable native scan configuration without printing credential values. */
final class NativeScanConfig private (val values: Map[String, String]) extends Serializable {
  def isEmpty: Boolean = values.isEmpty

  override def toString: String = s"NativeScanConfig(${values.keys.toSeq.sorted.mkString(", ")})"

  override def equals(other: Any): Boolean = other match {
    case config: NativeScanConfig => values == config.values
    case _ => false
  }

  override def hashCode(): Int = values.hashCode()
}

object NativeScanConfig {
  val empty: NativeScanConfig = new NativeScanConfig(Map.empty)

  def apply(values: Map[String, String]): NativeScanConfig = {
    if (values.isEmpty) empty else new NativeScanConfig(values)
  }
}
