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
package org.apache.pinot.controller.helix.core;

import java.lang.reflect.Field;
import java.util.UUID;
import org.apache.pinot.common.metadata.ZKMetadataProvider;
import org.apache.pinot.common.utils.helix.FakePropertyStore;
import org.apache.pinot.controller.ControllerConf;
import org.apache.pinot.controller.helix.core.lineage.LineageManager;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import static org.mockito.Mockito.mock;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


public class PinotHelixResourceManagerConfigValidationTest {
  private PinotHelixResourceManager _resourceManager;

  @BeforeMethod
  public void setUp() {
    _resourceManager = new PinotHelixResourceManager("localhost:2181", "testCluster", null, false, false, 7, false,
        mock(LineageManager.class));
  }

  @Test
  public void testBootstrapPasswordRequiredOnlyForEmptyUserStore()
      throws Exception {
    FakePropertyStore store = new FakePropertyStore();
    setField("_propertyStore", store);
    ControllerConf conf = new ControllerConf();
    expectThrows(IllegalStateException.class, () -> _resourceManager.initUserACLConfig(conf));
    conf.setInitAccessControlPassword("   ");
    expectThrows(IllegalStateException.class, () -> _resourceManager.initUserACLConfig(conf));
    assertTrue(ZKMetadataProvider.getAllUserName(store).isEmpty());

    conf.setInitAccessControlPassword(UUID.randomUUID().toString());
    _resourceManager.initUserACLConfig(conf);
    assertEquals(ZKMetadataProvider.getAllUserName(store).size(), 3);
    _resourceManager.initUserACLConfig(new ControllerConf());
  }

  private void setField(String fieldName, Object value)
      throws Exception {
    Field field = PinotHelixResourceManager.class.getDeclaredField(fieldName);
    field.setAccessible(true);
    field.set(_resourceManager, value);
  }
}
