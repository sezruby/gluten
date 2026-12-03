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
#include "velox/common/file/FileSystems.h"
#include "velox/connectors/hive/HiveConfig.h"
#include "velox/connectors/hive/storage_adapters/abfs/RegisterAbfsFileSystem.h"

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
  // Each runtime has its own connectors, and each connector its own file-handle cache.
  EXPECT_TRUE(facebook::velox::connector::hive::HiveConfig(a).isFileHandleCacheEnabled());
  facebook::velox::filesystems::registerAbfsFileSystem(abfsFileSystemCacheKey);
  const std::string path = "abfss://container@account.dfs.core.windows.net/file";
  auto first = facebook::velox::filesystems::getFileSystem(path, a);
  EXPECT_NE(first, facebook::velox::filesystems::getFileSystem(path, b));
  EXPECT_EQ(first, facebook::velox::filesystems::getFileSystem(path + "-other", again));
  auto key = abfsFileSystemCacheKey(a, path);
  EXPECT_EQ(key.size(), 64);
  EXPECT_EQ(key.find("token-a"), std::string::npos);
  EXPECT_EQ(key, abfsFileSystemCacheKey(again, path));
  EXPECT_NE(key, abfsFileSystemCacheKey(b, path));
}

TEST(AzureStorageConfig, NoOverridePreservesStartupConfiguration) {
  auto backend = std::make_shared<facebook::velox::config::ConfigBase>(std::unordered_map<std::string, std::string>{
      {"spark.hadoop.fs.azure.account.auth.type.account.dfs.core.windows.net", "SAS"},
      {"spark.hadoop.fs.azure.sas.fixed.token.account.dfs.core.windows.net", "startup-token"}});
  auto config = createRuntimeHiveConnectorConfig(backend, {});
  EXPECT_EQ(config->get<std::string>("fs.azure.sas.fixed.token.account.dfs.core.windows.net"), "startup-token");
  EXPECT_TRUE(facebook::velox::connector::hive::HiveConfig(config).isFileHandleCacheEnabled());
}

TEST(AzureStorageConfig, CacheIdentityIncludesOptionsAndIgnoresMapOrder) {
  using Config = facebook::velox::config::ConfigBase;
  auto first = std::make_shared<Config>(
      std::unordered_map<std::string, std::string>{{"endpoint", "host"}, {"credential", "secret"}});
  auto reordered = std::make_shared<Config>(
      std::unordered_map<std::string, std::string>{{"credential", "secret"}, {"endpoint", "host"}});
  auto changed = std::make_shared<Config>(
      std::unordered_map<std::string, std::string>{{"endpoint", "another-host"}, {"credential", "secret"}});
  EXPECT_EQ(abfsFileSystemCacheKey(first, ""), abfsFileSystemCacheKey(reordered, ""));
  EXPECT_NE(abfsFileSystemCacheKey(first, ""), abfsFileSystemCacheKey(changed, ""));
  auto left = std::make_shared<Config>(std::unordered_map<std::string, std::string>{{"a", "bc"}});
  auto right = std::make_shared<Config>(std::unordered_map<std::string, std::string>{{"ab", "c"}});
  EXPECT_NE(abfsFileSystemCacheKey(left, ""), abfsFileSystemCacheKey(right, ""));
}

} // namespace gluten
