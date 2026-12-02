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

#include <gtest/gtest.h>
#include "utils/ConfigExtractor.h"
#include "velox/connectors/hive/HiveConfig.h"

namespace gluten {

TEST(AzureStorageConfig, RuntimeCredentialsOverrideWithoutChangingBackendDefaults) {
  const std::string tokenKey = "spark.hadoop.fs.azure.sas.fixed.token.account.dfs.core.windows.net";
  const std::string nativeTokenKey = "fs.azure.sas.fixed.token.account.dfs.core.windows.net";
  auto backend = std::make_shared<facebook::velox::config::ConfigBase>(std::unordered_map<std::string, std::string>{
      {"spark.hadoop.fs.azure.account.auth.type.account.dfs.core.windows.net", "SAS"}, {tokenKey, "startup-token"}});
  auto a = createRuntimeHiveConnectorConfig(backend, {{tokenKey, "token-a"}});
  auto b = createRuntimeHiveConnectorConfig(backend, {{tokenKey, "token-b"}});
  auto again = createRuntimeHiveConnectorConfig(backend, {{tokenKey, "token-a"}});
  EXPECT_EQ(a->get<std::string>(nativeTokenKey), "token-a");
  EXPECT_EQ(b->get<std::string>(nativeTokenKey), "token-b");
  EXPECT_EQ(again->get<std::string>(nativeTokenKey), "token-a");
  EXPECT_EQ(backend->get<std::string>(tokenKey), "startup-token");
  EXPECT_FALSE(a->get<bool>("fs.azure.filesystem.cache.enabled", true));
  EXPECT_FALSE(facebook::velox::connector::hive::HiveConfig(a).isFileHandleCacheEnabled());
}

TEST(AzureStorageConfig, NoOverridePreservesStartupConfiguration) {
  auto backend = std::make_shared<facebook::velox::config::ConfigBase>(std::unordered_map<std::string, std::string>{
      {"spark.hadoop.fs.azure.account.auth.type.account.dfs.core.windows.net", "SAS"},
      {"spark.hadoop.fs.azure.sas.fixed.token.account.dfs.core.windows.net", "startup-token"}});
  auto config = createRuntimeHiveConnectorConfig(backend, {});
  EXPECT_EQ(config->get<std::string>("fs.azure.sas.fixed.token.account.dfs.core.windows.net"), "startup-token");
  EXPECT_TRUE(facebook::velox::connector::hive::HiveConfig(config).isFileHandleCacheEnabled());
}

} // namespace gluten
