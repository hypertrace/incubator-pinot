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
package org.apache.pinot.broker.broker;

import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.Multimap;
import java.util.List;
import java.util.Set;
import javax.annotation.Nullable;
import javax.ws.rs.NotAuthorizedException;
import org.apache.helix.AccessOption;
import org.apache.helix.store.zk.ZkHelixPropertyStore;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.apache.pinot.broker.api.AccessControl;
import org.apache.pinot.broker.api.HttpRequesterIdentity;
import org.apache.pinot.common.auth.BasicAuthUtils;
import org.apache.pinot.common.utils.BcryptUtils;
import org.apache.pinot.common.utils.config.AccessControlUserConfigUtils;
import org.apache.pinot.spi.config.user.ComponentType;
import org.apache.pinot.spi.config.user.RoleType;
import org.apache.pinot.spi.config.user.UserConfig;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


public class ZkBasicAuthAccessControlFactoryTest {
  private static final String USER_CONFIG_PARENT_PATH = "/CONFIGS/USER";
  private static final String USER_CONFIG_PATH = USER_CONFIG_PARENT_PATH + "/reader_BROKER";

  private AccessControl _accessControl;

  @BeforeClass
  public void setUp()
      throws Exception {
    UserConfig user = new UserConfig("reader", BcryptUtils.encrypt("readsecret"), ComponentType.BROKER.name(),
        RoleType.USER.name(), List.of("orders"), null);
    @SuppressWarnings("unchecked")
    ZkHelixPropertyStore<ZNRecord> propertyStore = mock(ZkHelixPropertyStore.class);
    when(propertyStore.getChildNames(USER_CONFIG_PARENT_PATH, AccessOption.PERSISTENT))
        .thenReturn(List.of(user.getUsernameWithComponent()));
    when(propertyStore.get(eq(List.of(USER_CONFIG_PATH)), isNull(), eq(AccessOption.PERSISTENT), eq(false)))
        .thenReturn(List.of(AccessControlUserConfigUtils.toZNRecord(user)));

    ZkBasicAuthAccessControlFactory factory = new ZkBasicAuthAccessControlFactory();
    factory.init(new PinotConfiguration(), propertyStore);
    _accessControl = factory.create();
  }

  @Test
  public void testRequestsWithoutATableStillValidateCredentials() {
    assertTrue(_accessControl.authorize(identity("reader", "readsecret")).hasAccess());
    assertTrue(_accessControl.authorize(identity("reader", "readsecret"), Set.of()).hasAccess());
    assertTrue(_accessControl.authorize(identity("reader", "readsecret"), Set.of("orders")).hasAccess());
    assertTrue(_accessControl.authorize(identity("reader", "readsecret"), Set.of("orders_OFFLINE")).hasAccess());
    assertFalse(_accessControl.authorize(identity("reader", "readsecret"), Set.of("other")).hasAccess());
    expectThrows(NotAuthorizedException.class, () -> _accessControl.authorize(identity(null, null)));
    expectThrows(NotAuthorizedException.class, () -> _accessControl.authorize(identity("reader", "wrongsecret")));
    expectThrows(NotAuthorizedException.class, () -> _accessControl.authorize(identity(null, null), Set.of()));
  }

  private static HttpRequesterIdentity identity(@Nullable String username, @Nullable String password) {
    Multimap<String, String> headers = ArrayListMultimap.create();
    if (username != null) {
      headers.put("authorization", BasicAuthUtils.toBasicAuthToken(username, password));
    }
    HttpRequesterIdentity identity = new HttpRequesterIdentity();
    identity.setHttpHeaders(headers);
    return identity;
  }
}
