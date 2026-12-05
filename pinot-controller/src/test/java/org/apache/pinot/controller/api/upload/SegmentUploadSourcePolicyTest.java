/**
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
package org.apache.pinot.controller.api.upload;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Locale;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.common.utils.URIUtils;
import org.apache.pinot.controller.ControllerConf;
import org.apache.pinot.controller.api.upload.SegmentUploadSourcePolicy.Mode;
import org.apache.pinot.spi.filesystem.PinotFS;
import org.apache.pinot.spi.filesystem.PinotFSFactory;
import org.apache.pinot.spi.plugin.PluginManager;
import org.mockito.MockedStatic;
import org.testng.annotations.Test;

import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.expectThrows;


public class SegmentUploadSourcePolicyTest {
  private static final String RAW_TABLE_NAME = "testTable";
  private static final String SEGMENT_NAME = "testSegment";

  @Test
  public void testLocalSourcesAndTableScopedConfiguration()
      throws Exception {
    Path tempDir = Files.createTempDirectory("upload-source-policy");
    try {
      Path dataDir = Files.createDirectory(tempDir.resolve("deep-store"));
      Path tableDir = Files.createDirectory(dataDir.resolve(RAW_TABLE_NAME));
      Path localStage = Files.createFile(tableDir.resolve(SEGMENT_NAME + ".tmp"));
      Path extraDir = Files.createDirectory(tempDir.resolve("staging,daily"));
      Path externalStage = Files.createFile(extraDir.resolve("segment+part.tar.gz"));
      Path otherDir = Files.createDirectory(tempDir.resolve("staging,daily-other"));
      Path otherStage = Files.createFile(otherDir.resolve("segment.tar.gz"));
      Path link = Files.createSymbolicLink(tableDir.resolve("link.tar.gz"), otherStage);

      ControllerConf conf = new ControllerConf();
      String stagingUri = extraDir.toUri().toString().replace(",", "%2C");
      String tableStagingEntry = RAW_TABLE_NAME + "=" + stagingUri;
      conf.setProperty(ControllerConf.SEGMENT_UPLOAD_ALLOWED_SOURCES, tableStagingEntry);
      List<String> stagingDirs = conf.getSegmentUploadAllowedSources(RAW_TABLE_NAME);
      assertEquals(conf.getSegmentUploadAllowedSources(RAW_TABLE_NAME.toLowerCase(Locale.ROOT)), List.of());

      String shared = "s3://shared/staging=approved/";
      conf.setProperty(ControllerConf.SEGMENT_UPLOAD_ALLOWED_SOURCES, shared + "," + tableStagingEntry);
      assertEquals(conf.getSegmentUploadAllowedSources(null), List.of(shared));
      assertEquals(conf.getSegmentUploadAllowedSources(RAW_TABLE_NAME), List.of(shared, stagingUri));

      URI dataUri = URI.create(dataDir.toUri().toString().replaceFirst("/$", ""));
      SegmentUploadSourcePolicy managed = new SegmentUploadSourcePolicy(dataUri, List.of());
      SegmentUploadSourcePolicy staging = new SegmentUploadSourcePolicy(dataDir.toUri(), stagingDirs);
      String managedUri = URIUtils.getPath(dataUri.toString(), RAW_TABLE_NAME, SEGMENT_NAME + ".tmp");
      assertEquals(managed.validate(localStage.toUri(), RAW_TABLE_NAME, Mode.METADATA_COPY).toString(), managedUri);
      String externalUri = externalStage.toUri().toString().replace("+", "%2B");
      for (Mode mode : List.of(Mode.METADATA_COPY, Mode.METADATA_REFERENCE, Mode.SEGMENT_REFERENCE)) {
        assertEquals(staging.validate(URI.create(externalUri), RAW_TABLE_NAME, mode).toString(),
            externalStage.toRealPath().toUri().toString().replace("+", "%2B"));
        for (Path rejected : List.of(otherStage, link, tableDir, extraDir)) {
          assertThrows(IllegalArgumentException.class, () -> staging.validate(rejected.toUri(), RAW_TABLE_NAME, mode));
        }
      }
      Files.delete(localStage);
      assertEquals(managed.validate(localStage.toUri(), RAW_TABLE_NAME, Mode.METADATA_COPY).toString(), managedUri);
      assertThrows(IllegalArgumentException.class,
          () -> managed.validate(localStage.toUri(), RAW_TABLE_NAME, Mode.SEGMENT_REFERENCE));
    } finally {
      FileUtils.deleteDirectory(tempDir.toFile());
    }
  }

  @Test
  public void testRemoteSourcesRequireContainment() {
    PluginManager pluginManager = mock(PluginManager.class);
    doReturn(PinotFS.class).when(pluginManager).loadClass("org.apache.pinot.plugin.filesystem.GcsPinotFS");
    try (MockedStatic<PluginManager> plugins = mockStatic(PluginManager.class);
        MockedStatic<PinotFSFactory> fileSystems = mockStatic(PinotFSFactory.class)) {
      plugins.when(PluginManager::get).thenReturn(pluginManager);
      fileSystems.when(() -> PinotFSFactory.isSchemeSupported("gs")).thenReturn(true);
      fileSystems.when(() -> PinotFSFactory.isSchemeRegisteredWith("gs", PinotFS.class)).thenReturn(true);

      URI dataDir = URI.create("gs://deep-store/segments/");
      SegmentUploadSourcePolicy policy = new SegmentUploadSourcePolicy(dataDir, List.of("gs://deep-store/jobs/"));
      URI source = URI.create("gs://deep-store/jobs/run/part.tar.gz");
      URI managed = URI.create("gs://deep-store/segments/" + RAW_TABLE_NAME + "/part.tar.gz");
      for (Mode mode : List.of(Mode.METADATA_COPY, Mode.METADATA_REFERENCE)) {
        assertEquals(policy.validate(source, RAW_TABLE_NAME, mode), source);
        assertEquals(policy.validate(managed, RAW_TABLE_NAME, mode), managed);
        for (String rejected : List.of("gs://other-bucket/jobs/run/part.tar.gz",
            "gs://deep-store/jobs-other/run/part.tar.gz", "gs://deep-store/jobs/%2e%2e/part.tar.gz",
            "gs://deep-store/jobs", "gs://deep-store/segments/" + RAW_TABLE_NAME + "/nested/part.tar.gz")) {
          assertThrows(IllegalArgumentException.class, () -> policy.validate(URI.create(rejected), RAW_TABLE_NAME, mode));
        }
      }
    }
  }

  @Test
  public void testHttpUploadRequiresCopyMode() {
    String staging = "https://staging.example/orders/";
    URI source = URI.create(staging + "segment.tar.gz");
    SegmentUploadSourcePolicy policy =
        new SegmentUploadSourcePolicy(URI.create("file:///var/pinot/deep-store"), List.of(staging));
    assertEquals(policy.validate(source, RAW_TABLE_NAME, Mode.URI_COPY), source);
    for (Mode mode : List.of(Mode.URI_REFERENCE, Mode.SEGMENT_REFERENCE, Mode.METADATA_REFERENCE,
        Mode.METADATA_COPY)) {
      assertThrows(IllegalArgumentException.class, () -> policy.validate(source, RAW_TABLE_NAME, mode));
    }
  }

  @Test
  public void testValidateConfiguredUploadSources() {
    ControllerConf conf = new ControllerConf();
    conf.setProperty(ControllerConf.SEGMENT_UPLOAD_ALLOWED_SOURCES,
        List.of("/var/pinot/staging", RAW_TABLE_NAME + "=gs://deep-store"));
    SegmentUploadSourcePolicy.validateConfiguredSources(conf);
    conf.setProperty(ControllerConf.SEGMENT_UPLOAD_ALLOWED_SOURCES,
        List.of("/var/pinot/staging", RAW_TABLE_NAME + "=https://staging.example/invalid prefix"));
    IllegalArgumentException exception =
        expectThrows(IllegalArgumentException.class, () -> SegmentUploadSourcePolicy.validateConfiguredSources(conf));
    assertEquals(exception.getMessage(), "Invalid URI in " + ControllerConf.SEGMENT_UPLOAD_ALLOWED_SOURCES);
  }
}
