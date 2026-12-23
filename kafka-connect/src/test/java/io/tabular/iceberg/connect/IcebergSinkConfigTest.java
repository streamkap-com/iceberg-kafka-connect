/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package io.tabular.iceberg.connect;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.kafka.common.config.ConfigData;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.config.provider.ConfigProvider;
import org.apache.kafka.common.config.provider.FileConfigProvider;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

public class IcebergSinkConfigTest {

  @Test
  public void testGetVersion() {
    String version = IcebergSinkConfig.version();
    assertThat(version).isNotNull();
  }

  @Test
  public void testInvalid() {
    Map<String, String> props =
        ImmutableMap.of(
            "topics", "source-topic",
            "iceberg.catalog.type", "rest",
            "iceberg.tables", "db.landing",
            "iceberg.tables.dynamic-enabled", "true");
    assertThatThrownBy(() -> new IcebergSinkConfig(props))
        .isInstanceOf(ConfigException.class)
        .hasMessage("Cannot specify both static and dynamic table names");
  }

  @Test
  public void testGetDefault() {
    Map<String, String> props =
        ImmutableMap.of(
            "iceberg.catalog.type", "rest",
            "topics", "source-topic",
            "iceberg.tables", "db.landing");
    IcebergSinkConfig config = new IcebergSinkConfig(props);
    assertThat(config.commitIntervalMs()).isEqualTo(300_000);
  }

  @Test
  public void testStringToList() {
    List<String> result = IcebergSinkConfig.stringToList(null, ",");
    assertThat(result).isEmpty();

    result = IcebergSinkConfig.stringToList("", ",");
    assertThat(result).isEmpty();

    result = IcebergSinkConfig.stringToList("one ", ",");
    assertThat(result).contains("one");

    result = IcebergSinkConfig.stringToList("one, two", ",");
    assertThat(result).contains("one", "two");

    result = IcebergSinkConfig.stringToList("bucket(id, 4)", ",");
    assertThat(result).contains("bucket(id", "4)");

    result =
        IcebergSinkConfig.stringToList("bucket(id, 4)", IcebergSinkConfig.COMMA_NO_PARENS_REGEX);
    assertThat(result).contains("bucket(id, 4)");

    result =
        IcebergSinkConfig.stringToList(
            "bucket(id, 4), type", IcebergSinkConfig.COMMA_NO_PARENS_REGEX);
    assertThat(result).contains("bucket(id, 4)", "type");
  }

  @Test
  public void testStringWithParensToList() {}

  @Test
  public void testWorkerPropsResolved(@TempDir Path dir) throws IOException {
    Path secrets = dir.resolve("secrets.properties");
    Files.write(secrets, "password=resolved".getBytes(StandardCharsets.UTF_8));
    Map<String, String> workerProps =
        ImmutableMap.<String, String>builder()
            .put("bootstrap.servers", "localhost:9092")
            .put("sasl.jaas.config", "login password=\"${file:" + secrets + ":password}\";")
            .put("config.providers", "file, other")
            .put("config.providers.file.class", FileConfigProvider.class.getName())
            // not referenced, so it must not be loaded
            .put("config.providers.other.class", "example.MissingProvider")
            .put("config.providers.other.param.key", "value")
            .build();

    assertThat(kafkaProps(dir, workerProps, ImmutableMap.of()))
        .isEqualTo(
            ImmutableMap.of(
                "bootstrap.servers",
                "localhost:9092",
                "sasl.jaas.config",
                "login password=\"resolved\";"));
  }

  @Test
  public void testOverriddenWorkerPropIsNotResolved(@TempDir Path dir) throws IOException {
    Map<String, String> workerProps =
        ImmutableMap.of(
            "bootstrap.servers",
            "localhost:9092",
            "sasl.jaas.config",
            "${file:" + dir.resolve("missing.properties") + ":login}",
            "config.providers",
            "file",
            "config.providers.file.class",
            FileConfigProvider.class.getName());

    assertThat(
            kafkaProps(
                dir, workerProps, ImmutableMap.of("iceberg.kafka.sasl.jaas.config", "override")))
        .isEqualTo(
            ImmutableMap.of("bootstrap.servers", "localhost:9092", "sasl.jaas.config", "override"));
  }

  @Test
  public void testProviderNameIsNotAPattern(@TempDir Path dir) throws IOException {
    Map<String, String> workerProps =
        ImmutableMap.of(
            "bootstrap.servers", "localhost:9092",
            "client.id", "${name[0]:path:key}",
            "config.providers", "name[0]",
            "config.providers.name[0].class", ParamConfigProvider.class.getName(),
            "config.providers.name[0].param.value", "from worker");

    assertThat(kafkaProps(dir, workerProps, ImmutableMap.of()))
        .isEqualTo(
            ImmutableMap.of("bootstrap.servers", "localhost:9092", "client.id", "from worker"));
  }

  @Test
  public void testSinkConfigCannotChangeWorkerProviders(@TempDir Path dir) throws IOException {
    Map<String, String> workerProps =
        ImmutableMap.of(
            "bootstrap.servers", "localhost:9092",
            "client.id", "${worker:path:key}",
            "config.providers", "worker",
            "config.providers.worker.class", ParamConfigProvider.class.getName(),
            "config.providers.worker.param.value", "from worker");
    Map<String, String> sinkProviders =
        ImmutableMap.of(
            "config.providers", "sink",
            "config.providers.sink.class", "example.MissingProvider",
            "config.providers.worker.class", "example.MissingProvider",
            "config.providers.worker.param.value", "from sink");
    Map<String, String> sinkProps = Maps.newHashMap();
    sinkProviders.forEach((key, value) -> sinkProps.put("iceberg.kafka." + key, value));

    // the sink settings still reach the Kafka client, which can then refuse them
    assertThat(kafkaProps(dir, workerProps, sinkProps))
        .isEqualTo(
            ImmutableMap.builder()
                .put("bootstrap.servers", "localhost:9092")
                .put("client.id", "from worker")
                .putAll(sinkProviders)
                .build());
  }

  private static Map<String, String> kafkaProps(
      Path dir, Map<String, String> workerProps, Map<String, String> sinkProps) throws IOException {
    Path workerFile = dir.resolve("worker.properties");
    Properties props = new Properties();
    props.putAll(workerProps);
    try (OutputStream out = Files.newOutputStream(workerFile)) {
      props.store(out, null);
    }

    String javaCommand = System.getProperty("sun.java.command");
    System.setProperty(
        "sun.java.command", "org.apache.kafka.connect.cli.ConnectDistributed " + workerFile);
    try {
      return new IcebergSinkConfig(
              ImmutableMap.<String, String>builder()
                  .put("topics", "source-topic")
                  .put("iceberg.catalog.type", "rest")
                  .put("iceberg.tables", "db.landing")
                  .putAll(sinkProps)
                  .build())
          .kafkaProps();
    } finally {
      if (javaCommand == null) {
        System.clearProperty("sun.java.command");
      } else {
        System.setProperty("sun.java.command", javaCommand);
      }
    }
  }

  /** Returns its parameter "value" for every key. */
  public static class ParamConfigProvider implements ConfigProvider {
    private String value;

    @Override
    public void configure(Map<String, ?> configs) {
      this.value = String.valueOf(configs.get("value"));
    }

    @Override
    public ConfigData get(String path) {
      return new ConfigData(ImmutableMap.of());
    }

    @Override
    public ConfigData get(String path, Set<String> keys) {
      Map<String, String> data = Maps.newHashMap();
      keys.forEach(key -> data.put(key, value));
      return new ConfigData(data);
    }

    @Override
    public void close() {}
  }
}
