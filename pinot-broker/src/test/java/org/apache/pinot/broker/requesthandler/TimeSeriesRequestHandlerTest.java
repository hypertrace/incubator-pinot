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
package org.apache.pinot.broker.requesthandler;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import javax.ws.rs.WebApplicationException;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.Response;
import org.apache.pinot.broker.api.AccessControl;
import org.apache.pinot.broker.api.RequesterIdentity;
import org.apache.pinot.broker.broker.AccessControlFactory;
import org.apache.pinot.core.auth.Actions;
import org.apache.pinot.core.auth.TargetType;
import org.apache.pinot.spi.auth.BasicAuthorizationResultImpl;
import org.apache.pinot.spi.auth.TableAuthorizationResult;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.trace.RequestContext;
import org.apache.pinot.tsdb.planner.TimeSeriesQueryEnvironment;
import org.apache.pinot.tsdb.spi.PinotTimeSeriesConfiguration;
import org.apache.pinot.tsdb.spi.TimeSeriesLogicalPlanResult;
import org.apache.pinot.tsdb.spi.plan.LeafTimeSeriesPlanNode;
import org.apache.pinot.tsdb.spi.series.SimpleTimeSeriesBuilderFactory;
import org.mockito.MockedConstruction;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


public class TimeSeriesRequestHandlerTest {
  @Test
  public void testAccessDenialsHappenBeforePlanningAndRouting() {
    PinotConfiguration config = new PinotConfiguration(Map.of(
        PinotTimeSeriesConfiguration.getEnabledLanguagesConfigKey(), "test",
        PinotTimeSeriesConfiguration.getSeriesBuilderFactoryConfigKey("test"),
        SimpleTimeSeriesBuilderFactory.class.getName()));
    AccessControl accessControl = mock(AccessControl.class);
    AccessControlFactory accessControlFactory = mock(AccessControlFactory.class);
    when(accessControlFactory.create()).thenReturn(accessControl);
    RequesterIdentity identity = mock(RequesterIdentity.class);
    HttpHeaders headers = mock(HttpHeaders.class);
    when(accessControl.authorize(identity)).thenReturn(new BasicAuthorizationResultImpl(false, "broker denial"),
        BasicAuthorizationResultImpl.success(), BasicAuthorizationResultImpl.success());
    when(accessControl.authorize(identity, Set.of("metrics_REALTIME"))).thenReturn(
        new TableAuthorizationResult(Set.of("metrics_REALTIME")), TableAuthorizationResult.success());
    when(accessControl.authorize(headers, TargetType.TABLE, "metrics_REALTIME", Actions.Table.QUERY))
        .thenReturn(new BasicAuthorizationResultImpl(false, "table denial"));

    try (MockedConstruction<TimeSeriesQueryEnvironment> environments =
        mockConstruction(TimeSeriesQueryEnvironment.class)) {
      TimeSeriesRequestHandler handler = new TimeSeriesRequestHandler(config, "broker", null, accessControlFactory,
          null, null, null);
      TimeSeriesQueryEnvironment planner = environments.constructed().get(0);
      LeafTimeSeriesPlanNode leaf = mock(LeafTimeSeriesPlanNode.class);
      when(leaf.getTableName()).thenReturn("metrics_REALTIME");
      TimeSeriesLogicalPlanResult logicalPlan = mock(TimeSeriesLogicalPlanResult.class);
      when(logicalPlan.getPlanNode()).thenReturn(leaf);
      when(planner.buildLogicalPlan(any())).thenReturn(logicalPlan);
      when(planner.buildPhysicalPlan(any(), any(), any(), any())).thenAnswer(invocation -> {
        invocation.<Consumer<List<String>>>getArgument(3).accept(List.of("metrics_REALTIME"));
        throw new AssertionError("Routing reached after table denial");
      });

      String query = "query=metric&start=0&end=2";
      for (String reason : List.of("broker denial", "metrics_REALTIME", "table denial")) {
        WebApplicationException error = expectThrows(WebApplicationException.class,
            () -> handler.handleTimeSeriesRequest("test", query, mock(RequestContext.class), identity, headers));
        assertEquals(error.getResponse().getStatus(), Response.Status.FORBIDDEN.getStatusCode());
        assertTrue(error.getMessage().contains(reason), error.getMessage());
      }
      verify(planner, times(2)).buildLogicalPlan(any());
      verify(planner).buildPhysicalPlan(any(), any(), any(), any());
      verify(accessControl, times(3)).authorize(identity);
    }
  }

  @Test
  public void testUnsupportedTableAuthorizationIsDenied() {
    PinotConfiguration config = new PinotConfiguration(Map.of(
        PinotTimeSeriesConfiguration.getEnabledLanguagesConfigKey(), "test",
        PinotTimeSeriesConfiguration.getSeriesBuilderFactoryConfigKey("test"),
        SimpleTimeSeriesBuilderFactory.class.getName()));
    AccessControl accessControl = mock(AccessControl.class);
    AccessControlFactory accessControlFactory = mock(AccessControlFactory.class);
    when(accessControlFactory.create()).thenReturn(accessControl);
    RequesterIdentity identity = mock(RequesterIdentity.class);
    when(accessControl.authorize(identity)).thenReturn(BasicAuthorizationResultImpl.success());
    when(accessControl.authorize(identity, Set.of("metrics_REALTIME")))
        .thenThrow(new UnsupportedOperationException("Not implemented"));

    try (MockedConstruction<TimeSeriesQueryEnvironment> environments =
        mockConstruction(TimeSeriesQueryEnvironment.class)) {
      TimeSeriesRequestHandler handler = new TimeSeriesRequestHandler(config, "broker", null, accessControlFactory,
          null, null, null);
      TimeSeriesQueryEnvironment planner = environments.constructed().get(0);
      LeafTimeSeriesPlanNode leaf = mock(LeafTimeSeriesPlanNode.class);
      when(leaf.getTableName()).thenReturn("metrics_REALTIME");
      TimeSeriesLogicalPlanResult logicalPlan = mock(TimeSeriesLogicalPlanResult.class);
      when(logicalPlan.getPlanNode()).thenReturn(leaf);
      when(planner.buildLogicalPlan(any())).thenReturn(logicalPlan);

      WebApplicationException error = expectThrows(WebApplicationException.class,
          () -> handler.handleTimeSeriesRequest("test", "query=metric&start=0&end=2", mock(RequestContext.class),
              identity, mock(HttpHeaders.class)));
      assertEquals(error.getResponse().getStatus(), Response.Status.FORBIDDEN.getStatusCode());
      verify(planner, never()).buildPhysicalPlan(any(), any(), any(), any());
    }
  }
}
